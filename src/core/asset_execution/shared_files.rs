//! Regions keeping one copy of the exported files they have in common.
//!
//! Most of what two regions export is the same to the last byte: cards without
//! text, songs, voices, videos. Such a file becomes a hard link to the other
//! region's. A localized one differs, and stays a file of its own.

use std::fs::Metadata;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sekai_asset_pipeline::{files_are_identical, PendingFile};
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

/// A region's export directory and those it can share files with.
#[derive(Debug, Clone)]
pub(super) struct SharedFiles {
    root: PathBuf,
    /// What is below `root` but not an export: the download record, and the raw
    /// bundles, which are shared by their own rules.
    excluded: Vec<PathBuf>,
    sources: Vec<PathBuf>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ShareSummary {
    pub(super) files: u64,
    pub(super) linked: u64,
    /// The size of the files that were replaced by a link.
    pub(super) linked_bytes: u64,
    /// Files that had a link to another region's before.
    pub(super) already_linked: u64,
    pub(super) failed: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shared {
    Linked(u64),
    Already,
    No,
}

impl ShareSummary {
    fn add(&mut self, path: &Path, result: std::io::Result<Shared>) {
        self.files += 1;
        match result {
            Ok(Shared::Linked(bytes)) => {
                self.linked += 1;
                self.linked_bytes += bytes;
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

impl SharedFiles {
    /// `None` for a region that shares with no other.
    pub(super) fn of(
        app_config: &AppConfig,
        region_name: &str,
        region: &RegionConfig,
    ) -> Option<Self> {
        let dir = |region: &RegionConfig| region.paths.asset_save_dir.as_ref().map(PathBuf::from);
        let regions = region.export.share_with.iter();
        let sources: Vec<_> = regions
            .filter_map(|name| dir(app_config.regions.get(name)?))
            .collect();
        let catalog_dir = region.export.raw_bundles.as_ref();
        let catalog_dir = catalog_dir.and_then(|raw| raw.catalog_dir.clone());
        let record = region.paths.downloaded_asset_record_file.clone();
        let excluded = catalog_dir.into_iter().chain(record).map(PathBuf::from);
        (!sources.is_empty()).then_some(Self {
            root: dir(region)?,
            excluded: excluded
                .chain(raw_bundle_root(region_name, region).ok())
                .collect(),
            sources,
        })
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
            // Linked before it is compared: the other region may replace its
            // file at any time, but nothing ever writes into this one.
            let link = PendingFile::new(file);
            match std::fs::hard_link(&candidate, link.path()) {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::CrossesDevices
                    ) =>
                {
                    continue
                }
                Err(error) => return Err(error),
            }
            if files_are_identical(link.path(), file)? {
                std::fs::rename(link.path(), file)?;
                return Ok(Shared::Linked(ours.len()));
            }
        }
        Ok(Shared::No)
    }

    /// Where the other regions would have this file. Empty for a file that is
    /// not an export: the updater appends to its own files in place.
    fn candidates(&self, file: &Path) -> Vec<PathBuf> {
        let Ok(relative) = file.strip_prefix(&self.root) else {
            return Vec::new();
        };
        let mut parts = relative.components();
        let Some(Component::Normal(first)) = parts.next() else {
            return Vec::new();
        };
        let rest = parts.as_path();
        let is_excluded = self.excluded.iter().any(|path| file.starts_with(path));
        if rest.as_os_str().is_empty() || is_hidden(relative) || is_excluded {
            return Vec::new();
        }
        let mut places = vec![relative.to_path_buf()];
        if DELIVERY_DIRS.iter().any(|dir| first == *dir) {
            let others = DELIVERY_DIRS.iter().filter(|dir| first != **dir);
            places.extend(others.map(|dir| Path::new(dir).join(rest)));
            places.push(rest.to_path_buf());
        } else {
            places.extend(
                DELIVERY_DIRS
                    .iter()
                    .map(|dir| Path::new(dir).join(relative)),
            );
        }
        let sources = self.sources.iter();
        sources
            .flat_map(|source| places.iter().map(move |place| source.join(place)))
            .collect()
    }

    /// Shares every file the region has.
    fn share_tree(
        &self,
        stopped: impl Fn() -> bool + Sync,
        report: impl Fn(&ShareSummary) + Sync,
    ) -> std::io::Result<ShareSummary> {
        const REPORT_INTERVAL: Duration = Duration::from_secs(30);

        // Bounded: a region has millions of files.
        let (sender, receiver) = mpsc::sync_channel::<PathBuf>(1024);
        let receiver = Mutex::new(receiver);
        let progress = Mutex::new((ShareSummary::default(), Instant::now()));
        let locked = || progress.lock().unwrap_or_else(PoisonError::into_inner);
        let work = || loop {
            let next = receiver.lock().unwrap_or_else(PoisonError::into_inner);
            let Ok(file) = next.recv() else { return };
            drop(next);
            // The walk ends too, but not before its queue is empty.
            if stopped() {
                continue;
            }
            let result = self.share(&file);
            let mut progress = locked();
            progress.0.add(&file, result);
            if progress.1.elapsed() >= REPORT_INTERVAL {
                progress.1 = Instant::now();
                report(&progress.0);
            }
        };
        let walked = std::thread::scope(|scope| {
            for _ in 0..SHARE_WORKERS {
                scope.spawn(work);
            }
            let walked = self.walk(&self.root, &stopped, &mut |file| {
                // The workers outlive the walk.
                let _ = sender.send(file);
            });
            drop(sender);
            walked
        });
        walked.map(|()| locked().0)
    }

    fn walk(
        &self,
        dir: &Path,
        stopped: &impl Fn() -> bool,
        found: &mut impl FnMut(PathBuf),
    ) -> std::io::Result<()> {
        // Read to the end first: sharing changes the directory.
        let entries = std::fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
        for entry in entries {
            if stopped() {
                return Ok(());
            }
            let (path, kind) = (entry.path(), entry.file_type()?);
            if kind.is_file() {
                found(path);
            } else if kind.is_dir() && !is_hidden(&path) && !self.excluded.contains(&path) {
                self.walk(&path, stopped, found)?;
            }
        }
        Ok(())
    }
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
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl AssetExecutionContext {
    /// Shares what the region exported before it was told to share.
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
            send("the region shares files with no other".to_string());
            return Ok(ExecutionSummary::default());
        };
        let region = self.region_name.clone();
        send("sharing exported files".to_string());
        let guard = StopOnDrop(Arc::default());
        let flags = [Some(guard.0.clone()), cancel_flag.clone()];
        let stopped = move || {
            let mut flags = flags.iter().flatten();
            flags.any(|flag| flag.load(Ordering::SeqCst))
        };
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
        linked_bytes,
        already_linked,
        failed,
    } = summary;
    format!(
        "{files} files checked: {linked} linked ({linked_bytes} bytes), \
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
            linked_bytes: 16,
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
            setup.write(&format!("{region}/ondemand/b.mp3"), "b");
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
            last.contains(": 2 linked (2 bytes), 0 linked before, 0 failed"),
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
        let setup = Setup::new();
        let (result, messages) = setup.run("jp", false).await;
        result.unwrap();
        assert_eq!(messages, ["the region shares files with no other"]);

        let (result, _) = setup.run("tw", true).await;
        assert!(matches!(result, Err(AssetExecutionError::Cancelled)));

        std::fs::remove_dir(setup.path("tw")).unwrap();
        let (result, _) = setup.run("tw", false).await;
        assert!(matches!(result, Err(AssetExecutionError::BlockingTask(_))));
    }

    #[test]
    fn a_stopped_walk_leaves_the_rest_alone() {
        let setup = Setup::new();
        setup.write("jp/startapp/a.png", "a");
        setup.write("tw/startapp/a.png", "a");
        let summary = setup.shared().share_tree(|| true, |_| {}).unwrap();
        assert_eq!(summary, ShareSummary::default());

        let guard = StopOnDrop(Arc::default());
        let flag = guard.0.clone();
        drop(guard);
        assert!(flag.load(Ordering::SeqCst));
    }
}
