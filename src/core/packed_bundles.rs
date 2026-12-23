//! Brotli copies of the bundles a costume viewer downloads.
//!
//! A browser unpacks brotli by itself when the file comes with
//! `Content-Encoding: br`, so the copies need nothing from the viewer but
//! another URL: `packed/<bundle>-<crc>-<size>.bundle.br`, with the checksum and
//! the size from the costume catalogue. A bundle without a copy yet is still
//! there under its own name.
//!
//! The file can change under an unchanged row: the CDN rebuilds bundles, and a
//! bundle shared by name follows the other region. So a copy carries the
//! modification time of the file it was made from.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use brotli::enc::BrotliEncoderParams;
use serde::Deserialize;

use crate::core::config::RegionConfig;
use crate::core::download_records::load_record;
use crate::core::errors::AssetExecutionError;
use crate::core::published_files::{raw_bundle_root, replace_file, PublishedCatalog};
use sekai_asset_pipeline::{raw_bundle_output_path, unpack_unity_fs};

/// In a region's catalogue directory, which `current.json` points to.
pub(crate) const PACKED_DIR: &str = "packed/";
const SUFFIX: &str = ".bundle.br";
/// Costume bundles have up to 30 MB of data.
const MAX_UNPACKED_SIZE: usize = 512 << 20;

#[derive(Deserialize)]
struct CostumeCatalog {
    bundles: BTreeMap<String, Row>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    crc: i64,
    file_size: i64,
}

/// A bundle and the copy it should have.
#[derive(Debug, Clone)]
pub(crate) struct Copy {
    source: PathBuf,
    target: PathBuf,
    modified: SystemTime,
    /// Regions share a bundle as links to one file.
    file: Option<FileId>,
}

pub(crate) type FileId = (u64, u64);

/// What tells the names of one file from those of another.
#[cfg(unix)]
pub(crate) fn file_id(metadata: &std::fs::Metadata) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    Some((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
pub(crate) fn file_id(_: &std::fs::Metadata) -> Option<FileId> {
    None
}

/// The copies that are there, by the file they were made from.
#[derive(Default)]
pub(crate) struct Finished(HashMap<FileId, PathBuf>);

impl Finished {
    pub(crate) fn add(&mut self, copy: &Copy) {
        if let Some(file) = copy.file {
            self.0.entry(file).or_insert_with(|| copy.target.clone());
        }
    }
}

/// Looks for bundles whose copy is missing or older than they are, and links the
/// copies that another region has made of the same file. Returns the ones to
/// compress. Copies of bundles that left the catalogue are deleted.
pub(crate) fn plan(
    name: &str,
    region: &RegionConfig,
    catalog_dir: &Path,
    finished: &mut Finished,
) -> Result<Vec<Copy>, AssetExecutionError> {
    let current: PublishedCatalog = load_record(&catalog_dir.join("current.json"))?;
    let Some(catalog) = current.costume_catalog else {
        return Ok(Vec::new());
    };
    let path = catalog_dir.join(catalog);
    let bytes = std::fs::read(&path).map_err(failed_at(&path))?;
    let catalog: CostumeCatalog = rmp_serde::from_slice(&bytes)
        .map_err(|error| AssetExecutionError::AssetInfoDecode(error.to_string()))?;
    let bundles = raw_bundle_root(name, region)?;
    let packed = catalog_dir.join(PACKED_DIR);

    let mut wanted = HashSet::new();
    let mut due = Vec::new();
    for (bundle, row) in &catalog.bundles {
        let source = raw_bundle_output_path(&bundles, bundle).map_err(AssetExecutionError::from)?;
        // The catalogue also names bundles that this region does not export.
        let Ok(metadata) = std::fs::metadata(&source) else {
            continue;
        };
        let target = packed.join(format!("{bundle}-{}-{}{SUFFIX}", row.crc, row.file_size));
        wanted.insert(target.clone());
        let modified = metadata.modified().map_err(failed_at(&source))?;
        let copy = Copy {
            file: file_id(&metadata),
            source,
            target,
            modified,
        };
        if is_copy_of(&copy.target, modified) {
            finished.add(&copy);
        } else {
            due.push(copy);
        }
    }
    delete_others(&packed, &wanted).map_err(failed_at(&packed))?;

    let mut remaining = Vec::new();
    for copy in due {
        let theirs = copy.file.and_then(|file| finished.0.get(&file));
        let is_linked = theirs.is_some_and(|theirs| {
            is_copy_of(theirs, copy.modified)
                && replace_file(&copy.target, |temporary| {
                    std::fs::hard_link(theirs, temporary)
                })
                .is_ok()
        });
        if !is_linked {
            remaining.push(copy);
        }
    }
    Ok(remaining)
}

fn failed_at(path: &Path) -> impl FnOnce(std::io::Error) -> AssetExecutionError + '_ {
    |source| AssetExecutionError::WriteRawBundle {
        path: path.to_path_buf(),
        source,
    }
}

/// A copy has its bundle's modification time.
fn is_copy_of(target: &Path, modified: SystemTime) -> bool {
    std::fs::metadata(target)
        .and_then(|metadata| metadata.modified())
        .is_ok_and(|theirs| theirs == modified)
}

/// Deletes the files below `dir` that are not `wanted`, also those an
/// interrupted run has left.
fn delete_others(dir: &Path, wanted: &HashSet<PathBuf>) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            delete_others(&path, wanted)?;
        } else if !wanted.contains(&path) && entry.file_name().to_string_lossy().contains(SUFFIX) {
            std::fs::remove_file(path)?;
        }
    }
    Ok(())
}

/// Compresses one bundle. Takes seconds.
pub(crate) fn pack(copy: &Copy) -> Result<(), AssetExecutionError> {
    let bundle = std::fs::read(&copy.source).map_err(failed_at(&copy.source))?;
    let bundle = unpack_unity_fs(&bundle, MAX_UNPACKED_SIZE).unwrap_or_else(|error| {
        tracing::debug!(bundle = %copy.source.display(), error = %error, "packed as it is");
        bundle
    });
    replace_file(&copy.target, |temporary| {
        let mut file = std::fs::File::create(temporary)?;
        let parameters = BrotliEncoderParams {
            quality: 11,
            // The largest that every browser accepts: 16 MB.
            lgwin: 24,
            size_hint: bundle.len(),
            ..BrotliEncoderParams::default()
        };
        brotli::BrotliCompress(&mut bundle.as_slice(), &mut file, &parameters)?;
        file.set_modified(copy.modified)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use tempfile::{tempdir, TempDir};

    use crate::core::config::RawBundleExportConfig;
    use crate::core::published_files::{publish_file, update_current};

    struct Tree {
        dir: TempDir,
        region: RegionConfig,
    }

    impl Tree {
        fn new() -> Self {
            let dir = tempdir().unwrap();
            let mut region = RegionConfig::default();
            region.export.raw_bundles = Some(RawBundleExportConfig {
                output_dir: Some(dir.path().join("bundles").to_string_lossy().into_owned()),
                ..Default::default()
            });
            Self { dir, region }
        }

        fn path(&self, path: &str) -> PathBuf {
            self.dir.path().join(path)
        }

        fn catalogue(&self, rows: &[(&str, i64, i64)]) {
            let rows: BTreeMap<_, _> = rows
                .iter()
                .map(|(name, crc, size)| {
                    (*name, BTreeMap::from([("crc", crc), ("fileSize", size)]))
                })
                .collect();
            let bytes = rmp_serde::to_vec_named(&BTreeMap::from([("bundles", rows)])).unwrap();
            publish_file(&self.path("catalogs/1.costume.msgpack"), &bytes).unwrap();
            update_current(self.dir.path(), |current| {
                current.costume_catalog = Some("catalogs/1.costume.msgpack".to_string());
            })
            .unwrap();
        }

        fn bundle(&self, name: &str, content: &[u8]) {
            let path = self.path(&format!("bundles/{name}.bundle"));
            replace_file(&path, |temporary| std::fs::write(temporary, content)).unwrap();
        }

        fn plan(&self, finished: &mut Finished) -> Vec<Copy> {
            plan("jp", &self.region, self.dir.path(), finished).unwrap()
        }

        fn pack_all(&self, finished: &mut Finished) -> usize {
            let due = self.plan(finished);
            for copy in &due {
                pack(copy).unwrap();
                finished.add(copy);
            }
            due.len()
        }

        fn unpacked(&self, name: &str) -> Vec<u8> {
            let bytes = std::fs::read(self.path(&format!("packed/{name}.bundle.br"))).unwrap();
            let mut content = Vec::new();
            brotli::BrotliDecompress(&mut bytes.as_slice(), &mut content).unwrap();
            content
        }
    }

    #[test]
    fn a_copy_is_made_once_for_every_build() {
        let tree = Tree::new();
        let mut finished = Finished::default();
        assert_eq!(tree.pack_all(&mut finished), 0, "nothing is published yet");

        tree.bundle("face/a", b"first build");
        tree.bundle("body/b", b"body");
        tree.catalogue(&[("face/a", 1, 11), ("body/b", 2, 4), ("not/exported", 3, 5)]);
        assert_eq!(tree.pack_all(&mut finished), 2);
        assert_eq!(tree.unpacked("face/a-1-11"), b"first build");
        assert!(tree.plan(&mut finished).is_empty());

        // The CDN built it again under the same row, which leaves the name.
        std::thread::sleep(std::time::Duration::from_millis(20));
        tree.bundle("face/a", b"FIRST build");
        assert_eq!(tree.pack_all(&mut finished), 1);
        assert_eq!(tree.unpacked("face/a-1-11"), b"FIRST build");

        // A new version without one of them, and what a killed run has left.
        std::fs::write(tree.path("packed/face/.x.bundle.br.tmp-1-1"), b"half").unwrap();
        std::fs::write(tree.path("packed/face/README"), b"not ours").unwrap();
        tree.catalogue(&[("face/a", 9, 11)]);
        assert_eq!(tree.pack_all(&mut finished), 1);
        let mut files: Vec<_> = std::fs::read_dir(tree.path("packed/face"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        files.sort();
        assert_eq!(files, ["README", "a-9-11.bundle.br"]);
        assert!(!tree.path("packed/body/b-2-4.bundle.br").exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_bundle_that_regions_share_is_compressed_once() {
        let (jp, en) = (Tree::new(), Tree::new());
        jp.bundle("face/a", b"shared");
        jp.catalogue(&[("face/a", 1, 6)]);
        std::fs::create_dir_all(en.path("bundles/face")).unwrap();
        let (source, link) = (
            jp.path("bundles/face/a.bundle"),
            en.path("bundles/face/a.bundle"),
        );
        std::fs::hard_link(source, link).unwrap();
        // The other region has its own checksum for the same model.
        en.catalogue(&[("face/a", 7, 8)]);

        // On separate runs: the second one finds what the first has made.
        assert_eq!(jp.pack_all(&mut Finished::default()), 1);
        let mut finished = Finished::default();
        assert_eq!(jp.pack_all(&mut finished), 0);
        assert_eq!(en.pack_all(&mut finished), 0);
        let file = |tree: &Tree, name: &str| {
            let path = tree.path(&format!("packed/face/{name}.bundle.br"));
            file_id(&std::fs::metadata(path).unwrap())
        };
        assert_eq!(file(&en, "a-7-8"), file(&jp, "a-1-6"));
    }

    #[test]
    fn a_bundle_is_not_marked_as_copied_when_writing_fails() {
        let tree = Tree::new();
        tree.bundle("face/a", b"content");
        tree.catalogue(&[("face/a", 1, 7)]);
        std::fs::write(tree.path("packed"), b"in the way").unwrap();
        assert!(plan(
            "jp",
            &tree.region,
            tree.dir.path(),
            &mut Finished::default()
        )
        .is_err());
        std::fs::remove_file(tree.path("packed")).unwrap();

        let due = tree.plan(&mut Finished::default());
        std::fs::remove_file(tree.path("bundles/face/a.bundle")).unwrap();
        assert!(pack(&due[0]).is_err());
        assert!(!tree.path("packed/face/a-1-7.bundle.br").exists());
    }
}
