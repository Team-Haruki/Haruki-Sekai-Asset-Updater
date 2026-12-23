//! One copy of the exported files that have the same content.
//!
//! Most of what two regions export is the same to the last byte: cards without
//! text, songs, voices, videos. A region also has many files twice, such as a
//! texture that several bundles bring along. Such files become hard links to one
//! of them. A localized one differs, and stays a file of its own.
//!
//! A file that was just exported is only looked for under the same name. A job
//! of its own finds the others: that takes reading most of what there is.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::fs::Metadata;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use sekai_asset_pipeline::{files_are_identical, hash_file, PendingFile};
use tokio::sync::mpsc::UnboundedSender;

use crate::core::config::{AppConfig, RegionConfig};
use crate::core::errors::AssetExecutionError;
use crate::core::models::{ExecutionSummary, JobPhase};
use crate::core::packed_bundles::file_id;
use crate::core::published_files::raw_bundle_root;

use super::model::AssetExecutionContext;
use super::progress::ExecutionProgressUpdate;

/// Directories a file is in for the region's way of delivering it, not for
/// what it is: one region has a song in `startapp/`, another in `ondemand/`.
const DELIVERY_DIRS: [&str; 5] = [
    "startapp",
    "ondemand",
    "additionalvoice",
    "mysekaivoice",
    "tutorial",
];

/// Comparing is reading, and the files are being served meanwhile.
const SHARE_WORKERS: usize = 8;

/// What a region has exported.
#[derive(Debug, Clone)]
pub(super) struct ExportTree {
    pub(super) root: PathBuf,
    /// What is below `root` but not an export: the download record, and the raw
    /// bundles, which are shared by their own rules.
    excluded: Vec<PathBuf>,
}

/// A region's exports and those it can share files with.
#[derive(Debug, Clone)]
pub(super) struct SharedFiles {
    own: ExportTree,
    sources: Vec<Source>,
}

/// Another region to share files with.
#[derive(Debug, Clone)]
struct Source {
    tree: ExportTree,
    /// Whose file to take when several have it, the lowest first. Its place in
    /// `share_with` for a region that never shares with this one, not even
    /// through others: its files stay what they are. The rest are all equal.
    rank: usize,
}

/// The rank of a file that can still become a name of any other.
const ANY_FILE: usize = usize::MAX;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ShareSummary {
    pub(super) files: u64,
    pub(super) linked: u64,
    /// The size of the replaced files that had no other name. One that another
    /// region still has takes its space until that region shares too.
    pub(super) freed_bytes: u64,
    /// Files that were a link before.
    pub(super) already_linked: u64,
    pub(super) failed: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shared {
    Linked { freed_bytes: u64 },
    Already,
    No,
}

impl ShareSummary {
    fn add(&mut self, path: &Path, result: std::io::Result<Shared>) {
        self.files += 1;
        match result {
            Ok(Shared::Linked { freed_bytes }) => {
                self.linked += 1;
                self.freed_bytes += freed_bytes;
            }
            Ok(Shared::Already) => self.already_linked += 1,
            Ok(Shared::No) => {}
            Err(error) => {
                self.failed += 1;
                tracing::warn!(path = %path.display(), error = %error, "file could not be shared");
            }
        }
    }
}

impl ExportTree {
    /// `None` for a region that exports nothing.
    pub(super) fn of(region_name: &str, region: &RegionConfig) -> Option<Self> {
        let raw_bundles = region.export.raw_bundles.as_ref();
        let catalog_dir = raw_bundles.and_then(|raw| raw.catalog_dir.clone());
        let record = region.paths.downloaded_asset_record_file.clone();
        let excluded = catalog_dir.into_iter().chain(record).map(PathBuf::from);
        Some(Self {
            root: region.paths.asset_save_dir.as_ref()?.into(),
            excluded: excluded
                .chain(raw_bundle_root(region_name, region).ok())
                .collect(),
        })
    }

    /// Where an export is below the region's directory. `None` for any other
    /// file: the updater appends to its own files in place.
    pub(super) fn relative<'a>(&self, file: &'a Path) -> Option<&'a Path> {
        let relative = file.strip_prefix(&self.root).ok()?;
        let is_nested = relative.components().nth(1).is_some();
        let is_excluded = self.excluded.iter().any(|path| file.starts_with(path));
        (is_nested && !is_excluded && !is_hidden(relative)).then_some(relative)
    }

    /// The copies for web pages. `None` for a region that makes none.
    fn of_web_images(_: &str, region: &RegionConfig) -> Option<Self> {
        let web = region.export.images.web.as_ref()?;
        Some(Self {
            root: PathBuf::from(&web.dir),
            excluded: Vec::new(),
        })
    }

    /// Finds the exports below `dir`. The region may be exporting meanwhile, so
    /// what is gone again is no error.
    pub(super) fn walk(
        &self,
        dir: &Path,
        stopped: &impl Fn() -> bool,
        found: &mut impl FnMut(PathBuf, &Metadata),
    ) -> std::io::Result<()> {
        for entry in unless_gone(std::fs::read_dir(dir))?.into_iter().flatten() {
            if stopped() {
                return Ok(());
            }
            let entry = entry?;
            let (path, kind) = (entry.path(), entry.file_type()?);
            if kind.is_dir() && !is_hidden(&path) && !self.excluded.contains(&path) {
                self.walk(&path, stopped, found)?;
            } else if kind.is_file() && self.relative(&path).is_some() {
                if let Some(metadata) = unless_gone(entry.metadata())? {
                    found(path, &metadata);
                }
            }
        }
        Ok(())
    }
}

impl SharedFiles {
    /// `None` for a region that exports nothing.
    pub(super) fn of(
        app_config: &AppConfig,
        region_name: &str,
        region: &RegionConfig,
    ) -> Option<Self> {
        Self::of_trees(app_config, region_name, region, ExportTree::of)
    }

    /// The same for the copies of `export.images.web`.
    pub(super) fn of_web_images(
        app_config: &AppConfig,
        region_name: &str,
        region: &RegionConfig,
    ) -> Option<Self> {
        Self::of_trees(app_config, region_name, region, ExportTree::of_web_images)
    }

    fn of_trees(
        app_config: &AppConfig,
        region_name: &str,
        region: &RegionConfig,
        tree_of: fn(&str, &RegionConfig) -> Option<ExportTree>,
    ) -> Option<Self> {
        let sources = region.export.share_with.iter().enumerate();
        let sources = sources.filter_map(|(place, name)| {
            let tree = tree_of(name, app_config.regions.get(name)?)?;
            let is_mutual = leads_to(app_config, name, region_name);
            let rank = if is_mutual { ANY_FILE } else { place };
            Some(Source { tree, rank })
        });
        Some(Self {
            own: tree_of(region_name, region)?,
            sources: sources.collect(),
        })
    }

    /// Whether the region shares files with others.
    pub(super) fn has_sources(&self) -> bool {
        !self.sources.is_empty()
    }

    /// Shares files that were just exported. One that cannot be shared stays as
    /// it is: it is complete, and only takes more space.
    pub(super) fn share_all(&self, files: &[PathBuf]) -> ShareSummary {
        let mut summary = ShareSummary::default();
        for file in files {
            summary.add(file, self.share(file));
        }
        summary
    }

    fn share(&self, file: &Path) -> std::io::Result<Shared> {
        let candidates = self.candidates(file);
        if candidates.is_empty() {
            return Ok(Shared::No);
        }
        let ours = std::fs::symlink_metadata(file)?;
        if !ours.is_file() || ours.len() == 0 {
            return Ok(Shared::No);
        }
        for candidate in candidates {
            let Ok(theirs) = std::fs::symlink_metadata(&candidate) else {
                continue;
            };
            if !theirs.is_file() || theirs.len() != ours.len() {
                continue;
            }
            if are_one_file(&theirs, &ours) {
                return Ok(Shared::Already);
            }
            let result = replace_with_link(file, &candidate)?;
            if result != Shared::No {
                return Ok(result);
            }
        }
        Ok(Shared::No)
    }

    /// Where the other regions would have this file.
    fn candidates(&self, file: &Path) -> Vec<PathBuf> {
        let Some(relative) = self.own.relative(file) else {
            return Vec::new();
        };
        let mut dirs = DELIVERY_DIRS.iter();
        let name = dirs.find_map(|dir| relative.strip_prefix(dir).ok());
        let name = name.unwrap_or(relative);
        let mut places = vec![relative.to_path_buf()];
        let others = DELIVERY_DIRS.iter().map(|dir| Path::new(dir).join(name));
        let others = others.chain([name.to_path_buf()]);
        places.extend(others.filter(|place| place != relative));
        let sources = self.sources.iter();
        sources
            .flat_map(|source| {
                let places = places.iter().map(|place| source.tree.root.join(place));
                places.filter(|place| source.tree.relative(place).is_some())
            })
            .collect()
    }

    /// Shares every file the region has with any that has the same content, its
    /// own ones included.
    pub(super) fn share_tree(
        &self,
        stopped: impl Fn() -> bool + Sync,
        report: impl Fn(&ShareSummary) + Sync,
    ) -> std::io::Result<ShareSummary> {
        const REPORT_INTERVAL: Duration = Duration::from_secs(30);

        let groups = self.files_by_length(&stopped)?.into_values();
        let groups = Mutex::new(groups.filter(|files| files.values().any(StoredFile::is_ours)));
        let progress = Mutex::new((ShareSummary::default(), Instant::now()));
        let add = |file: &Path, result| {
            let mut progress = locked(&progress);
            progress.0.add(file, result);
            if progress.1.elapsed() >= REPORT_INTERVAL {
                progress.1 = Instant::now();
                report(&progress.0);
            }
        };
        let work = || loop {
            let next = locked(&groups).next();
            let Some(files) = next.filter(|_| !stopped()) else {
                return;
            };
            share_same_content(files, &stopped, &add);
        };
        std::thread::scope(|scope| {
            for _ in 0..SHARE_WORKERS {
                scope.spawn(work);
            }
        });
        let summary = locked(&progress).0;
        Ok(summary)
    }

    /// The files of all the regions, those together that could be the same: a
    /// link cannot lead to another device.
    fn files_by_length(
        &self,
        stopped: &(impl Fn() -> bool + Sync),
    ) -> std::io::Result<HashMap<(u64, u64), StoredFiles>> {
        std::fs::metadata(&self.own.root)?;
        let found = Mutex::new(HashMap::<_, StoredFiles>::new());
        let trees = self.sources.iter();
        let trees = trees.map(|source| (&source.tree, Some(source.rank)));
        let walk_found = &found;
        std::thread::scope(|scope| {
            let walks: Vec<_> = trees
                .chain([(&self.own, None)])
                .map(|(tree, rank)| {
                    let mut add = move |path, metadata: &Metadata| {
                        if metadata.len() > 0 {
                            let mut found = locked(walk_found);
                            let id = file_id(metadata);
                            let device = id.map_or(0, |(device, _)| device);
                            let files = found.entry((device, metadata.len())).or_default();
                            // Without an ID every name is a file of its own.
                            let number = id.map_or(files.len() as u64, |(_, number)| number);
                            files.entry(number).or_default().add(path, metadata, rank);
                        }
                    };
                    scope.spawn(move || match tree.walk(&tree.root, stopped, &mut add) {
                        // This region cannot repair another one.
                        Err(error) if rank.is_some() => {
                            let path = tree.root.display();
                            tracing::warn!(%path, %error, "another region skipped");
                            Ok(())
                        }
                        walked => walked,
                    })
                })
                .collect();
            let mut walks = walks.into_iter().map(|walk| walk.join());
            walks.try_for_each(|walked| {
                walked.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
        })?;
        Ok(found.into_inner().unwrap_or_else(PoisonError::into_inner))
    }
}

/// A file on disk, and the names that were found for it.
#[derive(Debug, Default)]
struct StoredFile {
    links: u64,
    /// In the region's own directory. These are the ones to replace.
    ours: Vec<PathBuf>,
    /// The lowest rank of the other regions that have it, and a name it has there.
    theirs: Option<(usize, PathBuf)>,
}

/// Files on one device by their number.
type StoredFiles = HashMap<u64, StoredFile>;

impl StoredFile {
    fn add(&mut self, path: PathBuf, metadata: &Metadata, rank: Option<usize>) {
        self.links = links(metadata);
        let Some(rank) = rank else {
            return self.ours.push(path);
        };
        let known = self.theirs.as_ref();
        if known.is_none_or(|(known, _)| rank < *known) {
            self.theirs = Some((rank, path));
        }
    }

    fn is_ours(&self) -> bool {
        !self.ours.is_empty()
    }

    /// The region's own name first: nobody else replaces the file there.
    fn name(&self) -> Option<&Path> {
        let theirs = self.theirs.as_ref().map(|(_, path)| path);
        self.ours.first().or(theirs).map(PathBuf::as_path)
    }
}

/// Makes one file of those with the same content, as far as they are the
/// region's own, and tells `add` what became of each of its names.
fn share_same_content(
    files: StoredFiles,
    stopped: &impl Fn() -> bool,
    add: &impl Fn(&Path, std::io::Result<Shared>),
) {
    let is_single = files.len() == 1;
    let mut by_content = HashMap::<_, Vec<_>>::new();
    for (number, file) in files {
        if stopped() {
            return;
        }
        let Some(name) = file.name() else { continue };
        let content = if is_single {
            Ok(Some(String::new()))
        } else {
            unless_gone(hash_file(name)).map(|hash| hash.map(|(_, hash)| hash))
        };
        match content {
            Ok(Some(content)) => by_content.entry(content).or_default().push((number, file)),
            Ok(None) => {}
            Err(error) if file.is_ours() => add(name, Err(error)),
            Err(error) => {
                tracing::warn!(path = %name.display(), error = %error, "another region's file skipped");
            }
        }
    }
    for same in by_content.into_values() {
        // Of those that can still change, the one with the most names. It only gets
        // more of them, so the regions come to the same file in the end, in
        // whatever order they share.
        let kept = same.iter().enumerate();
        let kept = kept.min_by_key(|(_, (number, file))| {
            let rank = file.theirs.as_ref().map(|(rank, _)| *rank);
            (rank.unwrap_or(ANY_FILE), Reverse(file.links), *number)
        });
        let Some((kept, target)) = kept.and_then(|(at, (_, file))| Some((at, file.name()?))) else {
            continue;
        };
        for (at, (_, file)) in same.iter().enumerate() {
            for name in &file.ours {
                if stopped() {
                    return;
                }
                add(
                    name,
                    match file.links {
                        _ if at != kept => replace_with_link(name, target),
                        1 => Ok(Shared::No),
                        _ => Ok(Shared::Already),
                    },
                );
            }
        }
    }
}

/// Makes `file` a name of `other`, if they have the same content.
fn replace_with_link(file: &Path, other: &Path) -> std::io::Result<Shared> {
    // Linked before it is compared: another region may replace its file at any
    // time, but nothing ever writes into this one.
    let link = PendingFile::new(file);
    match std::fs::hard_link(other, link.path()) {
        Ok(()) => {}
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::NotFound | ErrorKind::CrossesDevices | ErrorKind::TooManyLinks
            ) =>
        {
            return Ok(Shared::No)
        }
        Err(error) => return Err(error),
    }
    if !files_are_identical(link.path(), file)? {
        return Ok(Shared::No);
    }
    let replaced = std::fs::symlink_metadata(file)?;
    std::fs::rename(link.path(), file)?;
    let freed_bytes = if links(&replaced) == 1 {
        replaced.len()
    } else {
        0
    };
    Ok(Shared::Linked { freed_bytes })
}

/// Whether `from` shares files with `to`, directly or through other regions.
fn leads_to(app_config: &AppConfig, from: &str, to: &str) -> bool {
    let mut reached = vec![from];
    let mut next = 0;
    while let Some(name) = reached.get(next) {
        if *name == to {
            return true;
        }
        next += 1;
        let region = app_config.regions.get(*name).into_iter();
        for source in region.flat_map(|region| &region.export.share_with) {
            if !reached.contains(&source.as_str()) {
                reached.push(source);
            }
        }
    }
    false
}

/// How many names a file has.
#[cfg(unix)]
fn links(metadata: &Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::nlink(metadata)
}

#[cfg(not(unix))]
fn links(_: &Metadata) -> u64 {
    1
}

pub(super) fn unless_gone<T>(result: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match result {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        result => result.map(Some),
    }
}

pub(super) fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Unknown on some systems. The file is then linked once more, which changes
/// nothing.
fn are_one_file(left: &Metadata, right: &Metadata) -> bool {
    file_id(left).is_some_and(|id| file_id(right) == Some(id))
}

fn is_hidden(path: &Path) -> bool {
    let name = path.file_name().map(|name| name.as_encoded_bytes());
    name.is_some_and(|name| name.starts_with(b"."))
}

/// Ends the work on other threads when the job no longer waits for it, because
/// then it no longer holds the region either.
pub(super) struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl StopOnDrop {
    /// The guard, and what tells whether it is gone or the job is cancelled.
    pub(super) fn new(
        cancel_flag: &Option<Arc<AtomicBool>>,
    ) -> (Self, impl Fn() -> bool + Send + Sync + 'static) {
        let guard = Self(Arc::default());
        let flags = [Some(guard.0.clone()), cancel_flag.clone()];
        let stopped = move || {
            let mut flags = flags.iter().flatten();
            flags.any(|flag| flag.load(Ordering::SeqCst))
        };
        (guard, stopped)
    }
}

impl AssetExecutionContext {
    /// Shares all that the region has exported.
    pub async fn share_exported_files(
        self,
        app_config: &AppConfig,
        progress: Option<UnboundedSender<ExecutionProgressUpdate>>,
        cancel_flag: Option<Arc<AtomicBool>>,
    ) -> Result<ExecutionSummary, AssetExecutionError> {
        self.ensure_not_cancelled(&cancel_flag)?;
        let send = move |message: String| {
            let phase = JobPhase::SharingFiles;
            let update = ExecutionProgressUpdate::Phase { phase, message };
            Self::send_progress(&progress, update);
        };
        let Some(shared) = SharedFiles::of(app_config, &self.region_name, &self.region) else {
            send("the region exports no files".to_string());
            return Ok(ExecutionSummary::default());
        };
        let region = self.region_name.clone();
        send("sharing exported files".to_string());
        let (guard, stopped) = StopOnDrop::new(&cancel_flag);
        let summary = tokio::task::spawn_blocking(move || {
            let report = |summary: &ShareSummary| {
                tracing::info!(region = %region, summary = ?summary, "sharing exported files");
                send(describe(summary));
            };
            let summary = shared.share_tree(stopped, report)?;
            report(&summary);
            Ok::<_, std::io::Error>(summary)
        })
        .await
        .map_err(|source| AssetExecutionError::BlockingTask(source.to_string()))?
        .map_err(|source| AssetExecutionError::BlockingTask(source.to_string()))?;
        drop(guard);
        self.ensure_not_cancelled(&cancel_flag)?;
        if summary.failed > 0 {
            return Err(AssetExecutionError::BlockingTask(describe(&summary)));
        }
        Ok(ExecutionSummary::default())
    }
}

fn describe(summary: &ShareSummary) -> String {
    let ShareSummary {
        files,
        linked,
        freed_bytes,
        already_linked,
        failed,
    } = summary;
    format!(
        "{files} files checked: {linked} linked, {freed_bytes} bytes freed, \
         {already_linked} linked before, {failed} failed"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::fs::MetadataExt;

    use tempfile::{tempdir, TempDir};
    use tokio::sync::mpsc::unbounded_channel;

    use super::super::test_support::test_region;
    use crate::core::config::RegionProviderConfig;
    use crate::core::models::{AssetUpdateMode, AssetUpdateRequest};
    use crate::core::pipeline::prepare_asset_run;

    struct Setup {
        dir: TempDir,
        config: AppConfig,
    }

    impl Setup {
        /// `tw` shares with `jp`, then `en`.
        fn new() -> Self {
            let dir = tempdir().unwrap();
            let mut config = AppConfig::default();
            for name in ["jp", "en", "tw"] {
                let path = |rest: &str| {
                    let path = dir.path().join(name).join(rest);
                    Some(path.to_string_lossy().into_owned())
                };
                std::fs::create_dir(dir.path().join(name)).unwrap();
                let mut region = test_region(RegionProviderConfig::default());
                region.paths.asset_save_dir = path("");
                region.paths.downloaded_asset_record_file = path("record.json");
                config.regions.insert(name.to_string(), region);
            }
            let tw = config.regions.get_mut("tw").unwrap();
            tw.export.share_with = ["jp", "en"].map(String::from).into();
            Self { dir, config }
        }

        fn path(&self, path: &str) -> PathBuf {
            self.dir.path().join(path)
        }

        fn write(&self, path: &str, content: &str) -> PathBuf {
            let path = self.path(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, content).unwrap();
            path
        }

        fn shared(&self) -> SharedFiles {
            SharedFiles::of(&self.config, "tw", &self.config.regions["tw"]).unwrap()
        }

        fn is_link(&self, ours: &str, theirs: &str) -> bool {
            let inode = |path| std::fs::metadata(self.path(path)).unwrap().ino();
            inode(ours) == inode(theirs)
        }

        async fn run(
            &self,
            region: &str,
            cancelled: bool,
        ) -> (Result<ExecutionSummary, AssetExecutionError>, Vec<String>) {
            let request = AssetUpdateRequest {
                region: region.to_string(),
                asset_version: None,
                asset_hash: None,
                dry_run: false,
                mode: AssetUpdateMode::ShareFiles,
            };
            let prepared = prepare_asset_run(&self.config, &request).unwrap();
            let context = AssetExecutionContext::new(&self.config, &prepared, &request).unwrap();
            let (sender, mut receiver) = unbounded_channel();
            let flag = Some(Arc::new(AtomicBool::new(cancelled)));
            let result = context
                .share_exported_files(&self.config, Some(sender), flag)
                .await;
            let mut messages = Vec::new();
            while let Some(update) = receiver.recv().await {
                let ExecutionProgressUpdate::Phase { message, .. } = update else {
                    panic!("only phases are reported");
                };
                messages.push(message);
            }
            (result, messages)
        }
    }

    #[test]
    fn only_files_with_the_same_bytes_are_shared() {
        let setup = Setup::new();
        setup.write("jp/startapp/card/a.png", "same card");
        setup.write("jp/startapp/card/b.png", "card text");
        setup.write("en/startapp/card/b.png", "text card");
        setup.write("en/startapp/card/c.png", "from en");
        setup.write("jp/startapp/card/d.png", "longer in jp");
        setup.write("jp/startapp/card/empty.png", "");
        let files = [
            setup.write("tw/startapp/card/a.png", "same card"),
            setup.write("tw/startapp/card/b.png", "card TEXT"),
            setup.write("tw/startapp/card/c.png", "from en"),
            setup.write("tw/startapp/card/d.png", "in tw"),
            setup.write("tw/startapp/card/e.png", "only here"),
            setup.write("tw/startapp/card/empty.png", ""),
        ];
        let shared = setup.shared();
        let expected = ShareSummary {
            files: 6,
            linked: 2,
            freed_bytes: 16,
            already_linked: 0,
            failed: 0,
        };
        assert_eq!(shared.share_all(&files), expected);
        assert!(setup.is_link("tw/startapp/card/a.png", "jp/startapp/card/a.png"));
        assert!(setup.is_link("tw/startapp/card/c.png", "en/startapp/card/c.png"));
        let content = |path: &str| std::fs::read_to_string(setup.path(path)).unwrap();
        assert_eq!(content("tw/startapp/card/b.png"), "card TEXT");
        assert_eq!(content("jp/startapp/card/b.png"), "card text");
        let left = std::fs::read_dir(setup.path("tw/startapp/card")).unwrap();
        assert_eq!(left.count(), files.len(), "no temporary file stays");

        let again = shared.share_all(&files);
        assert_eq!((again.linked, again.already_linked), (0, 2));

        let missing = shared.share_all(&[setup.path("tw/startapp/none.png")]);
        assert_eq!((missing.files, missing.failed), (1, 1));
    }

    #[test]
    fn a_file_is_found_in_another_delivery_directory() {
        let setup = Setup::new();
        setup.write("jp/ondemand/music/1.mp3", "one");
        setup.write("jp/music/2.mp3", "two!");
        setup.write("jp/startapp/music/3.mp3", "three");
        setup.write("jp/ondemand/voice/4.mp3", "four");
        let files = [
            setup.write("tw/mysekaivoice/voice/4.mp3", "four"),
            setup.write("tw/startapp/music/1.mp3", "one"),
            setup.write("tw/startapp/music/2.mp3", "two!"),
            setup.write("tw/music/3.mp3", "three"),
        ];
        assert_eq!(setup.shared().share_all(&files).linked, 4);
        assert!(setup.is_link("tw/startapp/music/1.mp3", "jp/ondemand/music/1.mp3"));
        assert!(setup.is_link("tw/startapp/music/2.mp3", "jp/music/2.mp3"));
        assert!(setup.is_link("tw/music/3.mp3", "jp/startapp/music/3.mp3"));
    }

    #[tokio::test]
    async fn a_job_shares_everything_but_the_files_of_the_updater() {
        let mut setup = Setup::new();
        for region in ["jp", "tw"] {
            setup.write(&format!("{region}/meta/record.json"), "{}");
            setup.write(&format!("{region}/startapp/deep/er/a.png"), "a");
            setup.write(&format!("{region}/ondemand/b.mp3"), "bb");
            setup.write(&format!("{region}/record.json"), "{}");
            setup.write(&format!("{region}/.manifest.jsonl"), "{}");
            setup.write(&format!("{region}/startapp/.tmp-1-1.png"), "half");
            setup.write(&format!("{region}/.cache/c"), "c");
            setup.write(&format!("{region}/AssetBundles/x.bundle"), "raw");
            setup.write(&format!("{region}/catalogs/current.json"), "{}");
        }
        let raw_bundles = crate::core::config::RawBundleExportConfig {
            catalog_dir: Some(setup.path("tw/catalogs").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let tw = setup.config.regions.get_mut("tw").unwrap();
        tw.export.raw_bundles = Some(raw_bundles);
        let record = setup.path("tw/meta/record.json");
        let tw = setup.config.regions.get_mut("tw").unwrap();
        tw.paths.downloaded_asset_record_file = Some(record.to_string_lossy().into_owned());

        let (result, messages) = setup.run("tw", false).await;
        assert_eq!(result.unwrap().queued_downloads, 0);
        let last = messages.last().unwrap();
        assert!(
            last.contains(": 2 linked, 3 bytes freed, 0 linked before, 0 failed"),
            "{last}"
        );
        assert!(setup.is_link("tw/startapp/deep/er/a.png", "jp/startapp/deep/er/a.png"));
        for own in [
            "record.json",
            "meta/record.json",
            ".manifest.jsonl",
            "startapp/.tmp-1-1.png",
            ".cache/c",
            "AssetBundles/x.bundle",
            "catalogs/current.json",
        ] {
            assert!(
                !setup.is_link(&format!("tw/{own}"), &format!("jp/{own}")),
                "{own}"
            );
        }
    }

    #[tokio::test]
    async fn a_job_without_work_or_with_an_error_says_so() {
        let mut setup = Setup::new();
        let (result, messages) = setup.run("jp", false).await;
        result.unwrap();
        assert_eq!(
            messages.last().unwrap(),
            "0 files checked: 0 linked, 0 bytes freed, 0 linked before, 0 failed"
        );

        let (result, _) = setup.run("tw", true).await;
        assert!(matches!(result, Err(AssetExecutionError::Cancelled)));

        std::fs::remove_dir(setup.path("tw")).unwrap();
        let (result, _) = setup.run("tw", false).await;
        assert!(matches!(result, Err(AssetExecutionError::BlockingTask(_))));

        let tw = setup.config.regions.get_mut("tw").unwrap();
        tw.paths.asset_save_dir = None;
        let (result, messages) = setup.run("tw", false).await;
        result.unwrap();
        assert_eq!(messages, ["the region exports no files"]);
    }

    #[test]
    fn a_job_finds_the_same_content_under_any_name() {
        let setup = Setup::new();
        // jp does not share with tw, so its file is the one to keep, even if ours
        // has more names.
        let jp = setup.write("jp/startapp/kept.png", "kept in jp");
        for path in ["tw/startapp/ours.png", "tw/startapp/ours_2.png"] {
            setup.write(path, "kept in jp");
        }
        let elsewhere = setup.path("en/startapp/ours.png");
        std::fs::create_dir_all(elsewhere.parent().unwrap()).unwrap();
        std::fs::hard_link(setup.path("tw/startapp/ours.png"), elsewhere).unwrap();
        for (path, content) in [
            ("tw/ondemand/live/one/house.png", "house"),
            ("tw/ondemand/live/two/house.png", "house"),
            ("tw/ondemand/live/three/house_2.png", "house"),
            ("tw/ondemand/live/four/house.png", "HOUSE"),
            ("tw/ondemand/voice/a.mp3", "a voice"),
            ("jp/additionalvoice/talk/b.mp3", "a voice"),
            ("en/startapp/only/en.png", "same in en"),
            ("en/startapp/only/en_2.png", "same in en"),
            ("tw/startapp/alone.png", "nothing is as long as this"),
            ("tw/startapp/empty.png", ""),
            ("jp/startapp/empty.png", ""),
        ] {
            setup.write(path, content);
        }
        let share = || setup.shared().share_tree(|| false, |_| {}).unwrap();
        let expected = ShareSummary {
            files: 8,
            linked: 5,
            freed_bytes: 27,
            already_linked: 0,
            failed: 0,
        };
        assert_eq!(share(), expected);
        let houses = ["one/house.png", "two/house.png", "three/house_2.png"];
        for house in houses {
            let house = format!("tw/ondemand/live/{house}");
            assert!(setup.is_link(&house, "tw/ondemand/live/one/house.png"));
            assert_eq!(std::fs::read(setup.path(&house)).unwrap(), b"house");
        }
        for path in ["tw/startapp/ours.png", "tw/startapp/ours_2.png"] {
            assert!(setup.is_link(path, "jp/startapp/kept.png"));
        }
        assert_eq!(std::fs::read(jp).unwrap(), b"kept in jp");
        let other = std::fs::read(setup.path("tw/ondemand/live/four/house.png"));
        assert_eq!(other.unwrap(), b"HOUSE");
        assert!(setup.is_link("tw/ondemand/voice/a.mp3", "jp/additionalvoice/talk/b.mp3"));
        assert!(
            !setup.is_link("en/startapp/only/en.png", "en/startapp/only/en_2.png"),
            "only the region's own files change"
        );

        let expected = ShareSummary {
            files: 8,
            already_linked: 6,
            ..Default::default()
        };
        assert_eq!(share(), expected);
    }

    /// Whatever the order of the lists, sharing again and again ends with one file.
    #[test]
    fn regions_do_not_pass_their_copies_around() {
        for lists in [
            [
                ("jp", vec!["en", "tw"]),
                ("en", vec!["tw", "jp"]),
                ("tw", vec!["jp", "en"]),
            ],
            [("jp", vec!["en"]), ("en", vec!["tw"]), ("tw", vec!["jp"])],
            [("tw", vec!["en", "jp"]), ("en", vec!["jp"]), ("jp", vec![])],
        ] {
            let mut setup = Setup::new();
            for (region, list) in &lists {
                let config = setup.config.regions.get_mut(*region).unwrap();
                config.export.share_with = list.iter().map(|name| (*name).to_string()).collect();
                setup.write(&format!("{region}/startapp/a.png"), "picture");
            }
            let sweep = || {
                let linked = lists.iter().map(|(region, _)| {
                    let region_config = &setup.config.regions[*region];
                    let shared = SharedFiles::of(&setup.config, region, region_config).unwrap();
                    shared.share_tree(|| false, |_| {}).unwrap().linked
                });
                linked.sum::<u64>()
            };
            let sweeps = (0..10).take_while(|_| sweep() > 0).count();
            assert!((1..10).contains(&sweeps), "{lists:?}");
            assert!(setup.is_link("jp/startapp/a.png", "en/startapp/a.png"));
            assert!(setup.is_link("jp/startapp/a.png", "tw/startapp/a.png"));
        }
    }

    #[test]
    fn a_region_that_cannot_be_read_is_left_out() {
        let mut setup = Setup::new();
        setup.write("jp/startapp/a.png", "a");
        setup.write("tw/startapp/a.png", "a");
        let file = setup.write("en/not_a_directory", "");
        let en = setup.config.regions.get_mut("en").unwrap();
        en.paths.asset_save_dir = Some(file.to_string_lossy().into_owned());
        let summary = setup.shared().share_tree(|| false, |_| {}).unwrap();
        assert_eq!((summary.linked, summary.failed), (1, 0));

        let tw = setup.config.regions.get_mut("tw").unwrap();
        tw.paths.asset_save_dir = Some(file.to_string_lossy().into_owned());
        assert!(setup.shared().share_tree(|| false, |_| {}).is_err());
    }

    /// Each job changes one region. All of them must choose the same file, or
    /// they would only pass the copies around.
    #[test]
    fn regions_agree_on_the_file_they_keep() {
        let mut setup = Setup::new();
        let regions = ["jp", "en", "tw"];
        for region in regions {
            let others = regions.iter().filter(|other| **other != region);
            let share_with = others.map(|other| (*other).to_string()).collect();
            let config = setup.config.regions.get_mut(region).unwrap();
            config.export.share_with = share_with;
            for copy in ["a", "b"] {
                std::fs::create_dir_all(setup.path(&format!("{region}/ondemand/{copy}"))).unwrap();
            }
        }
        // Two files of three names each, as sharing by name leaves them.
        for copy in ["a", "b"] {
            let first = setup.write(&format!("jp/ondemand/{copy}/1.png"), "picture");
            for region in ["en", "tw"] {
                let link = setup.path(&format!("{region}/ondemand/{copy}/1.png"));
                std::fs::hard_link(&first, link).unwrap();
            }
        }
        let mut freed = Vec::new();
        for region in ["tw", "jp", "en"] {
            let shared = SharedFiles::of(&setup.config, region, &setup.config.regions[region]);
            let summary = shared.unwrap().share_tree(|| false, |_| {}).unwrap();
            assert_eq!((summary.linked, summary.already_linked), (1, 1));
            freed.push(summary.freed_bytes);
        }
        assert_eq!(freed, [0, 0, 7], "only the last name frees the space");
        for region in regions {
            for copy in ["a", "b"] {
                assert!(setup.is_link(
                    &format!("{region}/ondemand/{copy}/1.png"),
                    "jp/ondemand/a/1.png"
                ));
            }
        }
    }

    #[test]
    fn a_file_that_cannot_be_read_or_replaced_stays() {
        let setup = Setup::new();
        let ours = setup.write("tw/startapp/a.png", "ours");
        let theirs = setup.write("jp/startapp/a.png", "them");
        assert_eq!(replace_with_link(&ours, &theirs).unwrap(), Shared::No);
        let gone = setup.path("jp/startapp/gone.png");
        assert_eq!(replace_with_link(&ours, &gone).unwrap(), Shared::No);
        let no_dir = setup.path("tw/none/a.png");
        assert!(replace_with_link(&no_dir, &ours).is_ok_and(|shared| shared == Shared::No));
        assert!(replace_with_link(&ours, &setup.path("jp")).is_err());
        assert_eq!(std::fs::read(&ours).unwrap(), b"ours");

        // Found by the walk, then replaced by a directory.
        let stored = |ours: &[&PathBuf], theirs: Option<&PathBuf>| StoredFile {
            links: 1,
            ours: ours.iter().map(|path| (*path).clone()).collect(),
            theirs: theirs.map(|path| (0, path.clone())),
        };
        let files = StoredFiles::from([
            (1, stored(&[&setup.path("tw/startapp")], None)),
            (2, stored(&[], Some(&gone))),
            (3, stored(&[&ours], None)),
            (4, stored(&[], None)),
            // Not this region's to repair.
            (5, stored(&[], Some(&setup.path("jp/startapp")))),
        ]);
        let summary = Mutex::new(ShareSummary::default());
        let add = |path: &Path, result| locked(&summary).add(path, result);
        share_same_content(files, &|| false, &add);
        let summary = summary.into_inner().unwrap();
        assert_eq!((summary.files, summary.failed), (2, 1));
    }

    #[test]
    fn a_stopped_walk_leaves_the_rest_alone() {
        let setup = Setup::new();
        setup.write("jp/startapp/a.png", "a");
        setup.write("tw/startapp/a.png", "a");
        let summary = setup.shared().share_tree(|| true, |_| {}).unwrap();
        assert_eq!(summary, ShareSummary::default());

        // Stopped at any later point, it leaves whole files behind.
        for calls in 1..12 {
            let left = std::sync::atomic::AtomicI32::new(calls);
            let stopped = || left.fetch_sub(1, Ordering::SeqCst) <= 0;
            setup.shared().share_tree(stopped, |_| {}).unwrap();
            assert_eq!(
                std::fs::read(setup.path("tw/startapp/a.png")).unwrap(),
                b"a"
            );
        }
        assert!(setup.is_link("tw/startapp/a.png", "jp/startapp/a.png"));

        let guard = StopOnDrop(Arc::default());
        let flag = guard.0.clone();
        drop(guard);
        assert!(flag.load(Ordering::SeqCst));
    }
}
