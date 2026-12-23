//! Files of a published raw-bundle tree that clients read whole.
//!
//! Two writers share such a tree: a region's asset job and the costume master
//! sync. Both change `current.json`, so every change to it goes through
//! [`update_current`].

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use flate2::write::GzEncoder;
use flate2::Compression;
use serde::{Deserialize, Serialize};

use crate::core::config::RegionConfig;
use crate::core::download_records::{load_record, save_record};
use crate::core::errors::AssetExecutionError;

/// `current.json`: names the catalogue whose bundles are all on disk, except
/// the `missing` ones, which the CDN does not have.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub(crate) struct PublishedCatalog {
    pub asset_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_hash: Option<String>,
    /// The newest master data version, which can be ahead of the assets.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_version: Option<String>,
    pub catalog: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub costume_catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_catalog: Option<String>,
    /// The directory with the smaller files per character, with a final `/`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compact_master: Option<String>,
    /// The directory with the bundles of the costume catalogue as brotli files,
    /// with a final `/`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub packed_bundles: Option<String>,
    pub in_scope: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<String>,
    pub finished_at: String,
}

/// The directory of a region's raw bundles.
pub(crate) fn raw_bundle_root(
    region_name: &str,
    region: &RegionConfig,
) -> Result<PathBuf, AssetExecutionError> {
    let output_dir = region
        .export
        .raw_bundles
        .as_ref()
        .and_then(|raw_bundles| raw_bundles.output_dir.as_deref());
    match (output_dir, &region.paths.asset_save_dir) {
        (Some(output_dir), _) => Ok(PathBuf::from(output_dir)),
        (None, Some(asset_save_dir)) => Ok(Path::new(asset_save_dir).join("AssetBundles")),
        (None, None) => Err(AssetExecutionError::MissingAssetSaveDir {
            region: region_name.to_string(),
        }),
    }
}

/// Rewrites `<catalog_dir>/current.json` if `change` alters it. Returns what the
/// file said before.
pub(crate) fn update_current(
    catalog_dir: &Path,
    change: impl FnOnce(&mut PublishedCatalog),
) -> Result<PublishedCatalog, AssetExecutionError> {
    static WRITER: Mutex<()> = Mutex::new(());

    let _writer = WRITER.lock().unwrap_or_else(PoisonError::into_inner);
    let path = catalog_dir.join("current.json");
    let previous: PublishedCatalog = load_record(&path)?;
    let mut current = previous.clone();
    change(&mut current);
    if current != previous {
        save_record(&path, &current)?;
    }
    Ok(previous)
}

/// The gzip copy a web server hands to clients that accept one.
pub(crate) fn gzip_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".gz");
    PathBuf::from(name)
}

/// Writes a file and its gzip copy. A file that already has this content stays
/// as it is, so that clients can go on using theirs.
pub(crate) fn publish_file(path: &Path, bytes: &[u8]) -> Result<(), AssetExecutionError> {
    let copy = gzip_path(path);
    // The copy is written first, so one beside an up-to-date file is current too.
    if copy.exists() && std::fs::read(path).is_ok_and(|current| current == bytes) {
        return Ok(());
    }
    replace_file(&copy, |temporary| {
        let mut encoder = GzEncoder::new(std::fs::File::create(temporary)?, Compression::best());
        encoder.write_all(bytes)?;
        encoder.finish().map(|_| ())
    })?;
    replace_file(path, |temporary| std::fs::write(temporary, bytes))
}

/// Puts what `write` creates at a temporary path into place in one step, so a
/// reader never sees half a file and links to the old one keep its content.
pub(crate) fn replace_file(
    path: &Path,
    write: impl FnOnce(&Path) -> std::io::Result<()>,
) -> Result<(), AssetExecutionError> {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|source| AssetExecutionError::CreateRawBundleDir {
        path: parent.to_path_buf(),
        source,
    })?;
    let mut name = std::ffi::OsString::from(".");
    name.push(path.file_name().unwrap_or_default());
    name.push(format!(
        ".tmp-{}-{}",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let temporary = path.with_file_name(name);
    // One left by a run that was killed can be a link to a published file, and
    // must not be written into.
    let _ = std::fs::remove_file(&temporary);
    let result = write(&temporary).and_then(|()| std::fs::rename(&temporary, path));
    // Also after a success: renaming one link onto another of the same file
    // leaves both names in place.
    let _ = std::fs::remove_file(&temporary);
    result.map_err(|source| AssetExecutionError::WriteRawBundle {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io::Read;

    use flate2::read::GzDecoder;
    use tempfile::tempdir;

    fn unzipped(path: &Path) -> Vec<u8> {
        let mut bytes = Vec::new();
        GzDecoder::new(std::fs::File::open(gzip_path(path)).unwrap())
            .read_to_end(&mut bytes)
            .unwrap();
        bytes
    }

    #[test]
    fn an_unchanged_file_is_not_written_again() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("catalogs/1.msgpack");
        let modified = || std::fs::metadata(&path).unwrap().modified().unwrap();

        publish_file(&path, b"first").unwrap();
        assert_eq!(unzipped(&path), b"first");
        let written = modified();
        publish_file(&path, b"first").unwrap();
        assert_eq!(modified(), written);

        // A missing copy is made up for.
        std::fs::remove_file(gzip_path(&path)).unwrap();
        publish_file(&path, b"first").unwrap();
        assert_eq!(unzipped(&path), b"first");

        publish_file(&path, b"second").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"second");
        assert_eq!(unzipped(&path), b"second");
        assert_eq!(
            std::fs::read_dir(dir.path().join("catalogs"))
                .unwrap()
                .count(),
            2
        );
    }

    #[test]
    fn current_keeps_what_the_other_writer_set() {
        let dir = tempdir().unwrap();
        update_current(dir.path(), |current| {
            current.asset_version = "1".to_string();
            current.catalog = "catalogs/1.msgpack".to_string();
        })
        .unwrap();
        let previous = update_current(dir.path(), |current| {
            current.data_version = Some("1.5".to_string());
        })
        .unwrap();
        assert_eq!(previous.data_version, None);
        let current = update_current(dir.path(), |_| {}).unwrap();
        assert_eq!(current.asset_version, "1");
        assert_eq!(current.data_version.as_deref(), Some("1.5"));
    }
}
