//! Lossy WebP copies of the images a region exports, for web pages.
//!
//! An export makes the copies of its images right away. A job of its own makes
//! those that are missing, which is how images from before the setting get
//! theirs: from the PNG files, without downloading anything.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use regex::Regex;
use sekai_asset_pipeline::{write_web_image, ExportPipelineError};
use tokio::sync::mpsc::UnboundedSender;

use crate::core::config::{compiled, AppConfig, RegionConfig};
use crate::core::errors::AssetExecutionError;
use crate::core::models::{ExecutionSummary, JobPhase};
use crate::core::storage::{upload_to_all_storages, StorageUploadOptions};

use super::model::AssetExecutionContext;
use super::progress::ExecutionProgressUpdate;
use super::shared_files::{locked, unless_gone, ExportTree, SharedFiles, StopOnDrop};

const EXTENSION: &str = "webp";

/// An image and where its copy belongs.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Copy {
    png: PathBuf,
    webp: PathBuf,
}

/// The copies a region makes.
#[derive(Debug, Clone)]
pub(super) struct WebImages {
    exports: ExportTree,
    dir: PathBuf,
    include: Vec<Regex>,
    quality: u8,
    workers: usize,
    cpu_budget: usize,
}

#[derive(Debug, Default)]
struct Encoded {
    done: usize,
    failed: usize,
    first_error: Option<ExportPipelineError>,
}

impl Copy {
    /// A copy has the time of the image it was made from. One that is shared with
    /// another region has the time of the image there. Shared images are one file
    /// as well, with one time; otherwise the copy is made again, to no harm.
    fn is_current(&self, modified: SystemTime) -> bool {
        let copy = std::fs::metadata(&self.webp).and_then(|copy| copy.modified());
        copy.is_ok_and(|copy| copy == modified)
    }
}

impl WebImages {
    /// `None` for a region that makes no copies.
    pub(super) fn of(
        app_config: &AppConfig,
        region_name: &str,
        region: &RegionConfig,
    ) -> Option<Self> {
        let web = region.export.images.web.as_ref()?;
        let default_quality = app_config.backends.image.webp_quality;
        Some(Self {
            exports: ExportTree::of(region_name, region)?,
            dir: PathBuf::from(&web.dir),
            include: web.include.iter().filter_map(|p| compiled(p)).collect(),
            quality: web.quality.unwrap_or(default_quality),
            workers: app_config.effective_concurrency().images.max(1),
            cpu_budget: app_config.effective_cpu_budget(),
        })
    }

    /// `None` for a file that gets no copy.
    fn copy_of(&self, file: &Path) -> Option<Copy> {
        if file.extension()? != "png" {
            return None;
        }
        let relative = self.exports.relative(file)?;
        let path = relative.with_extension("");
        let path = path.to_string_lossy().replace('\\', "/");
        let is_included = self.include.iter().any(|regex| regex.is_match(&path));
        is_included.then(|| Copy {
            png: file.to_path_buf(),
            webp: self.dir.join(relative).with_extension(EXTENSION),
        })
    }

    /// Makes the copies of files that were just exported, and returns where they
    /// all are, also those that were there already.
    pub(super) fn follow(&self, files: &[PathBuf]) -> Result<Vec<PathBuf>, ExportPipelineError> {
        let mut copies: Vec<_> = files.iter().filter_map(|file| self.copy_of(file)).collect();
        // An export can name a file that a later step has taken away again.
        copies.retain(|copy| copy.png.exists());
        let is_due = |copy: &&Copy| {
            let png = std::fs::metadata(&copy.png).and_then(|png| png.modified());
            !png.is_ok_and(|modified| copy.is_current(modified))
        };
        let due = copies.iter().filter(is_due).cloned().collect();
        let encoded = self.encode(due, &|| false, &|_| {});
        match encoded.first_error {
            Some(error) => Err(error),
            None => Ok(copies.into_iter().map(|copy| copy.webp).collect()),
        }
    }

    fn encode(
        &self,
        copies: Vec<Copy>,
        stopped: &(impl Fn() -> bool + Sync),
        report: &(impl Fn(usize) + Sync),
    ) -> Encoded {
        const REPORT_INTERVAL: Duration = Duration::from_secs(30);

        let workers = self.workers.min(copies.len());
        let copies = Mutex::new(copies.into_iter());
        let state = Mutex::new((Encoded::default(), Instant::now()));
        let work = || loop {
            let next = locked(&copies).next();
            let Some(copy) = next.filter(|_| !stopped()) else {
                return;
            };
            let result = write_web_image(&copy.png, &copy.webp, self.quality, self.cpu_budget);
            let mut state = locked(&state);
            match result {
                Ok(()) => state.0.done += 1,
                Err(error) => {
                    tracing::warn!(path = %copy.png.display(), %error, "image without a copy");
                    state.0.failed += 1;
                    state.0.first_error.get_or_insert(error);
                }
            }
            if state.1.elapsed() >= REPORT_INTERVAL {
                state.1 = Instant::now();
                report(state.0.done);
            }
        };
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(work);
            }
        });
        let encoded = std::mem::take(&mut locked(&state).0);
        encoded
    }

    /// Makes the missing and outdated copies, and deletes those whose image is
    /// gone or no longer included.
    fn update(
        &self,
        stopped: &(impl Fn() -> bool + Sync),
        report: &(impl Fn(String) + Sync),
    ) -> std::io::Result<(Encoded, usize)> {
        // Without it every copy would look like one too many.
        std::fs::metadata(&self.exports.root)?;
        let (mut wanted, mut due) = (HashSet::new(), Vec::new());
        let mut unreadable = Ok(());
        self.exports
            .walk(&self.exports.root, stopped, &mut |path, metadata| {
                let Some(copy) = self.copy_of(&path) else {
                    return;
                };
                wanted.insert(copy.webp.clone());
                match metadata.modified() {
                    Ok(modified) if copy.is_current(modified) => {}
                    Ok(_) => due.push(copy),
                    Err(error) => unreadable = Err(error),
                }
            })?;
        unreadable?;
        let (images, missing) = (wanted.len(), due.len());
        report(format!("{images} images, {missing} copies to make"));
        let encoded = self.encode(due, stopped, &|done| {
            report(format!("{done} of {missing} copies made"));
        });
        // A walk that was stopped has not seen every image.
        let deleted = if stopped() {
            0
        } else {
            delete_others(&self.dir, &wanted)?
        };
        Ok((encoded, deleted))
    }
}

/// Deletes the copies below `dir` that are not `wanted`, also those an
/// interrupted run has left half done.
fn delete_others(dir: &Path, wanted: &HashSet<PathBuf>) -> std::io::Result<usize> {
    let mut deleted = 0;
    for entry in unless_gone(std::fs::read_dir(dir))?.into_iter().flatten() {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            deleted += delete_others(&path, wanted)?;
        } else if path.extension().is_some_and(|it| it == EXTENSION) && !wanted.contains(&path) {
            std::fs::remove_file(path)?;
            deleted += 1;
        }
    }
    Ok(deleted)
}

fn task_failed(error: impl ToString) -> AssetExecutionError {
    AssetExecutionError::BlockingTask(error.to_string())
}

impl AssetExecutionContext {
    /// Makes, uploads and shares the copies of the images in `files`, which were
    /// just exported.
    pub(super) async fn follow_with_web_images(
        app_config: &AppConfig,
        region_name: &str,
        region: &RegionConfig,
        progress: &Option<UnboundedSender<ExecutionProgressUpdate>>,
        files: Vec<PathBuf>,
    ) -> Result<(), AssetExecutionError> {
        let Some(images) = WebImages::of(app_config, region_name, region) else {
            return Ok(());
        };
        let dir = images.dir.clone();
        // As long as this runs, the job keeps the region.
        let running = progress.clone();
        let follow = move || {
            let copies = images.follow(&files);
            drop(running);
            copies
        };
        let copies = tokio::task::spawn_blocking(follow)
            .await
            .map_err(task_failed)??;
        let web = region.export.images.web.as_ref();
        let providers = web.map_or(&[][..], |web| &web.upload_providers);
        // No provider means every provider to the upload.
        if !providers.is_empty() {
            let options = StorageUploadOptions {
                selected_providers: providers,
                public_read_include: &region.upload.public_read.include,
                public_read_exclude: &region.upload.public_read.exclude,
                remove_local: region.upload.remove_local_after_upload,
                skip_unchanged: region.upload.skip_unchanged,
                concurrency: app_config.effective_concurrency().upload,
                retry: &app_config.execution.retry,
            };
            let summary =
                upload_to_all_storages(&app_config.storage, region_name, &dir, &copies, options)
                    .await?;
            Self::send_progress(progress, summary.into());
            if region.upload.remove_local_after_upload {
                return Ok(());
            }
        }
        let shared = SharedFiles::of_web_images(app_config, region_name, region);
        if let Some(shared) = shared.filter(SharedFiles::has_sources) {
            let running = progress.clone();
            let share = move || {
                shared.share_all(&copies);
                drop(running);
            };
            tokio::task::spawn_blocking(share)
                .await
                .map_err(task_failed)?;
        }
        Ok(())
    }

    /// Brings all the copies of the region up to date. They are not uploaded.
    pub async fn update_web_images(
        self,
        app_config: &AppConfig,
        progress: Option<UnboundedSender<ExecutionProgressUpdate>>,
        cancel_flag: Option<Arc<AtomicBool>>,
    ) -> Result<ExecutionSummary, AssetExecutionError> {
        self.ensure_not_cancelled(&cancel_flag)?;
        let region_name = self.region_name.clone();
        let send = move |message: String| {
            tracing::info!(region = %region_name, "web images: {message}");
            let phase = JobPhase::EncodingWebImages;
            let update = ExecutionProgressUpdate::Phase { phase, message };
            Self::send_progress(&progress, update);
        };
        let Some(images) = WebImages::of(app_config, &self.region_name, &self.region) else {
            send("the region makes no copies for web pages".to_string());
            return Ok(ExecutionSummary::default());
        };
        if self.region.upload.enabled && self.region.upload.remove_local_after_upload {
            // The images are gone, and their copies must not follow them.
            return Err(task_failed(
                "the region deletes its images after the upload, so there is nothing to copy",
            ));
        }
        let shared = SharedFiles::of_web_images(app_config, &self.region_name, &self.region);
        let (guard, stopped) = StopOnDrop::new(&cancel_flag);
        let encoded = tokio::task::spawn_blocking(move || {
            let (encoded, deleted) = images.update(&stopped, &send)?;
            let (done, failed) = (encoded.done, encoded.failed);
            send(format!(
                "{done} copies made, {failed} failed, {deleted} deleted"
            ));
            if let Some(shared) = shared.filter(|_| images.dir.exists()) {
                let summary = shared.share_tree(&stopped, |_| {})?;
                send(format!("{} copies linked", summary.linked));
            }
            Ok::<_, std::io::Error>(encoded)
        })
        .await
        .map_err(task_failed)?
        .map_err(task_failed)?;
        drop(guard);
        self.ensure_not_cancelled(&cancel_flag)?;
        match encoded.first_error {
            Some(error) => Err(error.into()),
            None => Ok(ExecutionSummary::default()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::fs::MetadataExt;

    use sekai_asset_pipeline::{encode_png, PngCompression, UnityAssetBundlePayloadExport};
    use tempfile::{tempdir, TempDir};
    use tokio::sync::mpsc::unbounded_channel;

    use super::super::model::NativeBundlePostProcessJob;
    use super::super::test_support::test_region;
    use crate::core::config::{RegionProviderConfig, StorageProviderConfig, WebImagesConfig};
    use crate::core::models::{AssetUpdateMode, AssetUpdateRequest, JobSnapshot};
    use crate::core::pipeline::prepare_asset_run;

    const RED: [u8; 4] = [200, 40, 40, 255];
    const BLUE: [u8; 4] = [40, 40, 200, 255];

    struct Setup {
        dir: TempDir,
        config: AppConfig,
    }

    impl Setup {
        /// `tw` shares with `jp`, and both copy their cards.
        fn new() -> Self {
            let dir = tempdir().unwrap();
            let mut config = AppConfig::default();
            for name in ["jp", "tw"] {
                let path = |rest: &str| {
                    let path = dir.path().join(rest).join(name);
                    path.to_string_lossy().into_owned()
                };
                std::fs::create_dir_all(path("assets")).unwrap();
                let mut region = test_region(RegionProviderConfig::default());
                region.paths.asset_save_dir = Some(path("assets"));
                region.paths.downloaded_asset_record_file = Some(path("records"));
                region.export.images.web = Some(WebImagesConfig {
                    dir: path("web"),
                    include: vec!["^startapp/card/[^/]+$".to_string()],
                    ..Default::default()
                });
                config.regions.insert(name.to_string(), region);
            }
            let tw = config.regions.get_mut("tw").unwrap();
            tw.export.share_with = vec!["jp".to_string()];
            Self { dir, config }
        }

        fn path(&self, path: &str) -> PathBuf {
            self.dir.path().join(path)
        }

        fn region(&mut self, name: &str) -> &mut RegionConfig {
            self.config.regions.get_mut(name).unwrap()
        }

        /// `age` is in hours.
        fn write(&self, path: &str, color: [u8; 4], age: u64) -> PathBuf {
            let path = self.path(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let png = encode_png(&color.repeat(64), 8, 8, PngCompression::Fast).unwrap();
            std::fs::write(&path, png).unwrap();
            let file = std::fs::File::options().append(true).open(&path).unwrap();
            let modified = SystemTime::now() - Duration::from_secs(age * 3600);
            file.set_modified(modified).unwrap();
            path
        }

        fn inode(&self, path: &str) -> u64 {
            std::fs::metadata(self.path(path)).unwrap().ino()
        }

        async fn follow(
            &self,
            region: &str,
            files: Vec<PathBuf>,
        ) -> Result<(), AssetExecutionError> {
            let config = &self.config.regions[region];
            AssetExecutionContext::follow_with_web_images(
                &self.config,
                region,
                config,
                &None,
                files,
            )
            .await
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
                mode: AssetUpdateMode::WebImages,
            };
            assert_eq!(JobSnapshot::new(&request).kind, "web_images");
            let prepared = prepare_asset_run(&self.config, &request).unwrap();
            let context = AssetExecutionContext::new(&self.config, &prepared, &request).unwrap();
            let (sender, mut receiver) = unbounded_channel();
            let flag = Some(Arc::new(AtomicBool::new(cancelled)));
            let result = context
                .update_web_images(&self.config, Some(sender), flag)
                .await;
            let mut messages = Vec::new();
            while let Some(update) = receiver.recv().await {
                if let ExecutionProgressUpdate::Phase { phase, message } = update {
                    assert_eq!(phase, JobPhase::EncodingWebImages);
                    messages.push(message);
                }
            }
            (result, messages)
        }
    }

    #[tokio::test]
    async fn an_export_brings_the_copies_of_its_images() {
        let setup = Setup::new();
        let jp = setup.write("assets/jp/startapp/card/a.png", RED, 2);
        setup.follow("jp", vec![jp]).await.unwrap();
        let files = vec![
            setup.write("assets/tw/startapp/card/a.png", RED, 1),
            setup.write("assets/tw/startapp/card/b.png", BLUE, 1),
            setup.write("assets/tw/startapp/card/deep/c.png", BLUE, 1),
            setup.path("assets/tw/startapp/card/a.json"),
            setup.path("assets/tw/startapp/card/gone.png"),
        ];
        setup.follow("tw", files.clone()).await.unwrap();
        let link = |region: &str| setup.inode(&format!("web/{region}/startapp/card/a.webp"));
        assert_eq!(link("tw"), link("jp"), "the same copy is stored once");
        let copies = std::fs::read_dir(setup.path("web/tw/startapp/card")).unwrap();
        assert_eq!(copies.count(), 2, "only what the patterns include");
        assert!(!setup.path("assets/tw/startapp/card/b.webp").exists());

        // The bundle was exported again, and the image is the same file.
        let before = setup.inode("web/tw/startapp/card/b.webp");
        setup.follow("tw", files.clone()).await.unwrap();
        assert_eq!(setup.inode("web/tw/startapp/card/b.webp"), before);

        std::fs::write(&files[1], "no image").unwrap();
        assert!(setup.follow("tw", files).await.is_err());
    }

    #[tokio::test]
    async fn a_bundle_has_its_copies_before_its_images_are_deleted() {
        let mut setup = Setup::new();
        setup.config.storage.providers = vec![StorageProviderConfig {
            name: Some("main".to_string()),
            scheme: "fs".to_string(),
            root: Some(setup.path("main").to_string_lossy().into_owned()),
            ..Default::default()
        }];
        let png = setup.write("assets/jp/startapp/card/a.png", RED, 1);
        let jp = setup.region("jp");
        jp.upload.enabled = true;
        jp.upload.remove_local_after_upload = true;
        let job = NativeBundlePostProcessJob {
            bundle_path: "card/a".to_string(),
            bundle_hash: "hash".to_string(),
            export_started: Instant::now(),
            payload_export: UnityAssetBundlePayloadExport {
                export_path: png.parent().unwrap().to_path_buf(),
                export_root: setup.path("assets/jp"),
                native_scoped_post_process: true,
                native_written_files: vec![png.clone()],
                ..Default::default()
            },
            backlog_wait_ms: 0,
            _backlog_permit: None,
            _memory_permit: None,
        };
        let (config, jp) = (&setup.config, &setup.config.regions["jp"]);
        AssetExecutionContext::finish_native_bundle_post_process(config, "jp", jp, &None, job, 0)
            .await
            .unwrap();
        assert!(!png.exists());
        assert!(setup.path("main/startapp/card/a.png").exists());
        assert!(!setup.path("main/startapp/card/a.webp").exists());
        assert!(setup.path("web/jp/startapp/card/a.webp").exists());
    }

    #[tokio::test]
    async fn copies_go_only_to_the_providers_named_for_them() {
        let mut setup = Setup::new();
        let provider = |name: &str| StorageProviderConfig {
            name: Some(name.to_string()),
            scheme: "fs".to_string(),
            root: Some(setup.path(name).to_string_lossy().into_owned()),
            ..Default::default()
        };
        setup.config.storage.providers = vec![provider("main"), provider("pages")];
        let png = setup.write("assets/jp/startapp/card/a.png", RED, 1);
        setup.follow("jp", vec![png.clone()]).await.unwrap();
        assert!(!setup.path("main").exists() && !setup.path("pages").exists());

        // Also a copy that is there already: its upload may have failed.
        let web = setup.region("jp").export.images.web.as_mut().unwrap();
        web.upload_providers = vec!["pages".to_string()];
        setup.follow("jp", vec![png.clone()]).await.unwrap();
        assert!(setup.path("pages/startapp/card/a.webp").exists());
        assert!(!setup.path("main").exists());
        assert!(setup.path("web/jp/startapp/card/a.webp").exists());

        setup.region("jp").upload.remove_local_after_upload = true;
        setup.follow("jp", vec![png]).await.unwrap();
        assert!(!setup.path("web/jp/startapp/card/a.webp").exists());
    }

    #[tokio::test]
    async fn a_job_makes_what_is_missing_and_deletes_what_is_left() {
        let mut setup = Setup::new();
        let shared = setup.write("assets/jp/startapp/card/a.png", RED, 3);
        setup.write("assets/tw/startapp/card/b.png", BLUE, 3);
        std::fs::hard_link(shared, setup.path("assets/tw/startapp/card/a.png")).unwrap();
        setup.write("assets/tw/startapp/song/c.png", BLUE, 3);
        for left in ["gone.webp", ".tmp-1-1.webp", "notes.txt"] {
            std::fs::create_dir_all(setup.path("web/tw/startapp/card")).unwrap();
            std::fs::write(setup.path("web/tw/startapp/card").join(left), "x").unwrap();
        }
        setup.run("jp", false).await.0.unwrap();
        let (result, messages) = setup.run("tw", false).await;
        result.unwrap();
        assert_eq!(
            messages,
            [
                "2 images, 2 copies to make",
                "2 copies made, 0 failed, 2 deleted",
                "1 copies linked"
            ]
        );
        assert!(setup.path("web/tw/startapp/card/notes.txt").exists());
        assert_eq!(
            setup.inode("web/tw/startapp/card/a.webp"),
            setup.inode("web/jp/startapp/card/a.webp")
        );

        let (_, messages) = setup.run("tw", false).await;
        assert_eq!(messages[0], "2 images, 0 copies to make");

        // An image that changed, and one that is broken.
        let old = std::fs::read(setup.path("web/tw/startapp/card/b.webp")).unwrap();
        setup.write("assets/tw/startapp/card/b.png", RED, 1);
        std::fs::write(setup.path("assets/tw/startapp/card/d.png"), "no image").unwrap();
        let (result, messages) = setup.run("tw", false).await;
        assert!(result.unwrap_err().to_string().contains("d.png"));
        assert_eq!(messages[1], "1 copies made, 1 failed, 0 deleted");
        let new = std::fs::read(setup.path("web/tw/startapp/card/b.webp")).unwrap();
        assert_ne!(new, old);

        let (result, _) = setup.run("tw", true).await;
        assert!(matches!(result, Err(AssetExecutionError::Cancelled)));
        setup.region("tw").export.images.web = None;
        let (result, messages) = setup.run("tw", false).await;
        result.unwrap();
        assert_eq!(messages, ["the region makes no copies for web pages"]);
    }

    #[tokio::test]
    async fn copies_stay_when_their_images_cannot_be_seen() {
        let mut setup = Setup::new();
        let png = setup.write("assets/jp/startapp/card/a.png", RED, 1);
        setup.run("jp", false).await.0.unwrap();
        let images = WebImages::of(&setup.config, "jp", &setup.config.regions["jp"]).unwrap();
        std::fs::remove_file(png).unwrap();
        let stopped = images.update(&|| true, &|_| {}).unwrap();
        assert_eq!((stopped.0.done, stopped.1), (0, 0));

        std::fs::remove_dir_all(setup.path("assets/jp")).unwrap();
        assert!(setup.run("jp", false).await.0.is_err());
        setup.region("jp").upload.enabled = true;
        setup.region("jp").upload.remove_local_after_upload = true;
        let error = setup.run("jp", false).await.0.unwrap_err().to_string();
        assert!(error.contains("nothing to copy"), "{error}");
        assert!(setup.path("web/jp/startapp/card/a.webp").exists());
    }
}
