//! Raw bundle export: which bundles it selects, which are already on disk, and
//! which another region has on disk.
//!
//! The selection is independent of the region's download filters. It has its own
//! ledger, so a bundle that only this export wants never enters the record of
//! the payload export, and the other way round.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, UNIX_EPOCH};

use futures_util::StreamExt;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::model::{AssetExecutionContext, BundleFetch, DownloadTask};
use crate::core::config::{
    AppConfig, GamePlatform, RawBundleExportConfig, RegionConfig, RegionProviderConfig,
};
use crate::core::download_records::{load_record, save_record};
use crate::core::errors::AssetExecutionError;
use crate::core::models::AssetUpdateMode;
use crate::core::published_files::{gzip_path, publish_file, replace_file, update_current};
use crate::core::regions::{compile_patterns, matches_any};
use sekai_asset_client::ClientError;
use sekai_asset_pipeline::{AssetBundleDetail, AssetBundleInfo, ResolvedRelease};

/// The ledger of a full export is several megabytes, so a run saves it by the
/// clock rather than every few bundles.
const LEDGER_SAVE_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RawBundleEntry {
    /// The revision in this region's catalogue that the file stands for.
    revision: String,
    /// [`content_key`] of the catalogue row the file was downloaded under. For a
    /// file shared by name that is the other region's row, not this one's.
    content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    /// The release whose CDN path is known to serve this file.
    release: String,
    file: FileStamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shared_from: Option<String>,
}

/// Tells whether a file is still the one that was recorded, without reading it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct FileStamp {
    size: u64,
    modified_ns: u64,
}

impl FileStamp {
    fn read(path: &Path) -> std::io::Result<Self> {
        let metadata = std::fs::metadata(path)?;
        let modified = metadata.modified()?.duration_since(UNIX_EPOCH);
        Ok(Self {
            size: metadata.len(),
            modified_ns: modified
                .map_or(0, |elapsed| u64::try_from(elapsed.as_nanos()).unwrap_or(0)),
        })
    }

    fn matches(self, path: &Path) -> bool {
        Self::read(path).is_ok_and(|stamp| stamp == self)
    }
}

type RawBundleEntries = BTreeMap<String, RawBundleEntry>;

/// Every raw bundle already written, by bundle path.
#[derive(Debug)]
pub(super) struct RawBundleLedger {
    path: PathBuf,
    entries: Mutex<RawBundleEntries>,
    unsaved: AtomicBool,
    last_saved: Mutex<Instant>,
    /// Bundles in the current selection, and how many of them are still to be
    /// written. The catalogue is published only when none are.
    selected: AtomicUsize,
    outstanding: AtomicUsize,
    /// A few bundles of the catalogue to ask the CDN for, to tell a bundle it
    /// does not have from a client it refuses.
    witnesses: Mutex<Vec<DownloadTask>>,
    /// Selected bundles that are not on disk because the CDN does not have them.
    missing: Mutex<BTreeSet<String>>,
    /// Why nothing was planned, to be reported once the payload export is done.
    failure: Mutex<Option<AssetExecutionError>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every critical section is a single operation, so a poisoned lock still
    // guards a consistent value.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl RawBundleLedger {
    fn load(path: PathBuf) -> Result<Self, AssetExecutionError> {
        Ok(Self {
            entries: Mutex::new(load_record(&path)?),
            path,
            unsaved: AtomicBool::new(false),
            last_saved: Mutex::new(Instant::now()),
            selected: AtomicUsize::new(0),
            // Not zero, so a run that stops before it has planned publishes nothing.
            outstanding: AtomicUsize::new(usize::MAX),
            witnesses: Mutex::default(),
            missing: Mutex::default(),
            failure: Mutex::default(),
        })
    }

    fn record(&self, bundle_path: &str, entry: RawBundleEntry) {
        lock(&self.entries).insert(bundle_path.to_string(), entry);
        self.unsaved.store(true, Ordering::Release);
    }

    fn save(&self) -> Result<(), AssetExecutionError> {
        if self.unsaved.swap(false, Ordering::AcqRel) {
            let entries = lock(&self.entries).clone();
            if let Err(error) = save_record(&self.path, &entries) {
                self.unsaved.store(true, Ordering::Release);
                return Err(error.into());
            }
        }
        *lock(&self.last_saved) = Instant::now();
        Ok(())
    }
}

/// The ledger's file: next to the region's download record and named after it,
/// so regions that keep their records in one directory do not share a ledger.
/// Neither do two platforms, whose files are never interchangeable.
fn ledger_path(download_record_file: &str, platform: GamePlatform) -> PathBuf {
    Path::new(download_record_file).with_extension(match platform {
        GamePlatform::Ios => "raw_bundles.json",
        GamePlatform::Android => "raw_bundles.android.json",
    })
}

/// What two regions' catalogue rows must agree on to be the same content. Their
/// `hash` fields cannot be compared: Nuverse catalogues leave it empty.
fn content_key(detail: &AssetBundleDetail) -> String {
    format!("{}-{}", detail.crc, detail.file_size)
}

fn raw_bundle_root(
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

/// A region this one may link bundles from, as it was when planning started.
struct SharedRegion {
    name: String,
    root: PathBuf,
    entries: RawBundleEntries,
}

/// The selected bundles that are not known to be current.
#[derive(Debug, Default)]
struct PendingBundles {
    /// Missing, or listed under another revision.
    due: HashSet<String>,
    /// On disk under the current revision, but not checked against the CDN of
    /// this asset version.
    unverified: Vec<String>,
}

impl AssetExecutionContext {
    /// Reads the ledger. Call it while holding the region lock: a ledger read
    /// earlier could miss what a concurrent job of the region wrote.
    pub(super) fn load_raw_bundle_ledger(&mut self) -> Result<(), AssetExecutionError> {
        self.raw_bundle_ledger = match &self.region.export.raw_bundles {
            Some(_) => {
                let platform = self.region.raw_bundle_platform();
                let path = ledger_path(&self.download_record_file, platform);
                Some(Arc::new(RawBundleLedger::load(path)?))
            }
            None => None,
        };
        Ok(())
    }

    /// Saves the ledger if the last save is long enough ago.
    pub(super) async fn checkpoint_raw_bundles(&self) -> Result<(), AssetExecutionError> {
        match &self.raw_bundle_ledger {
            Some(ledger) if lock(&ledger.last_saved).elapsed() >= LEDGER_SAVE_INTERVAL => {}
            _ => return Ok(()),
        }
        self.save_raw_bundle_ledger().await
    }

    async fn save_raw_bundle_ledger(&self) -> Result<(), AssetExecutionError> {
        let Some(ledger) = self.raw_bundle_ledger.clone() else {
            return Ok(());
        };
        blocking(move || ledger.save()).await
    }

    /// Saves the ledger and, if every selected bundle is on disk, publishes the
    /// catalogue they belong to.
    pub(super) async fn finish_raw_bundles(&self) -> Result<(), AssetExecutionError> {
        self.save_raw_bundle_ledger().await?;
        let failure = self.raw_bundle_ledger.as_ref();
        if let Some(error) = failure.and_then(|ledger| lock(&ledger.failure).take()) {
            return Err(error);
        }
        let context = self.clone();
        blocking(move || context.publish_raw_catalog()).await
    }

    /// The bundles matching `export.raw_bundles`, plus everything they depend on
    /// (`exclude` and `superseded` do not apply to dependencies: a bundle cannot
    /// load without them).
    fn select_raw_bundles<'a>(&self, info: &'a AssetBundleInfo) -> HashSet<&'a str> {
        let Some(raw_bundles) = self.region.export.raw_bundles.as_ref() else {
            return HashSet::new();
        };
        let include = compile_patterns(&raw_bundles.include);
        let exclude = compile_patterns(&raw_bundles.exclude);
        let superseded: Vec<_> = raw_bundles
            .superseded
            .iter()
            .filter_map(|entry| Some((Regex::new(&entry.pattern).ok()?, entry.by.as_str())))
            .collect();
        let is_superseded = |name: &str| {
            superseded.iter().any(|(pattern, by)| {
                let replacement = pattern.replace(name, *by);
                replacement != name && info.bundles.contains_key(replacement.as_ref())
            })
        };
        let mut selected: HashSet<&str> = info
            .bundles
            .keys()
            .map(String::as_str)
            .filter(|name| {
                (include.is_empty() || matches_any(&include, name))
                    && !matches_any(&exclude, name)
                    && !is_superseded(name)
            })
            .collect();
        add_dependencies(info, &mut selected);
        selected
    }

    /// Adds the raw bundle export to the tasks. Returns the context for the tasks
    /// that only it wants, and for [`Self::finish_raw_bundles`]: this one, unless
    /// the export is of another platform.
    pub(super) async fn plan_raw_bundles(
        &self,
        app_config: &AppConfig,
        mut tasks: Vec<DownloadTask>,
        info: &Arc<AssetBundleInfo>,
        cancel_flag: &Option<Arc<AtomicBool>>,
    ) -> Result<(Arc<Self>, Vec<DownloadTask>), AssetExecutionError> {
        let ledger = self.raw_bundle_ledger.as_ref();
        let platform = self.region.raw_bundle_platform();
        let Some(ledger) = ledger.filter(|_| platform != self.platform) else {
            let tasks = self
                .add_raw_bundle_tasks(app_config, tasks, info, cancel_flag)
                .await?;
            return Ok((Arc::new(self.clone()), tasks));
        };
        match self.for_platform(app_config, platform).await {
            Ok((context, info)) => {
                let raw_tasks = context
                    .add_raw_bundle_tasks(app_config, Vec::new(), &info, cancel_flag)
                    .await?;
                tasks.extend(raw_tasks);
                Ok((Arc::new(context), tasks))
            }
            // The platforms are not updated at the same moment. One that is behind
            // must not hold back the payload export of the other.
            Err(error) => {
                tracing::warn!(
                    region = %self.region_name,
                    platform = platform.as_str(),
                    error = %error,
                    "the catalogue of the raw bundles could not be fetched; skipping them"
                );
                *lock(&ledger.failure) = Some(error);
                Ok((Arc::new(self.clone()), tasks))
            }
        }
    }

    /// This run on another platform's release, with that release's catalogue.
    async fn for_platform(
        &self,
        app_config: &AppConfig,
        platform: GamePlatform,
    ) -> Result<(Self, Arc<AssetBundleInfo>), AssetExecutionError> {
        let mut context = Self {
            client: Self::client_for(app_config, &self.region, platform)?,
            platform,
            ..self.clone()
        };
        context.fetch_runtime_cookies_if_required().await?;
        let info = context.fetch_asset_bundle_info().await?;
        Ok((context, Arc::new(info)))
    }

    /// Links what another region already has, checks the rest against the CDN
    /// when the release is new, then marks the tasks whose raw bundle is
    /// due and appends one for every other due bundle, so a bundle both exports
    /// want is downloaded once.
    async fn add_raw_bundle_tasks(
        &self,
        app_config: &AppConfig,
        mut tasks: Vec<DownloadTask>,
        info: &Arc<AssetBundleInfo>,
        cancel_flag: &Option<Arc<AtomicBool>>,
    ) -> Result<Vec<DownloadTask>, AssetExecutionError> {
        let Some(ledger) = self.raw_bundle_ledger.clone() else {
            return Ok(tasks);
        };
        let PendingBundles {
            mut due,
            unverified,
        } = {
            let context = self.clone();
            let app_config = app_config.clone();
            let info = info.clone();
            blocking(move || context.compare_raw_bundles(&app_config, &info)).await?
        };
        let concurrency = app_config.effective_concurrency().download.max(1);
        due.extend(
            self.find_rebuilt_bundles(info, unverified, concurrency, cancel_flag)
                .await?,
        );
        self.save_raw_bundle_ledger().await?;
        ledger.outstanding.store(due.len(), Ordering::Release);
        *lock(&ledger.witnesses) = {
            let entries = lock(&ledger.entries);
            let names: Vec<_> = entries
                .keys()
                .chain(&due)
                .filter(|name| info.bundles.contains_key(*name))
                .collect();
            let picks = [0, names.len() / 2, names.len().saturating_sub(1)];
            picks
                .iter()
                .filter_map(|&pick| names.get(pick))
                .map(|name| self.raw_bundle_task(name, info))
                .collect()
        };

        for task in &mut tasks {
            if due.remove(&task.bundle_path) {
                task.raw_content = Some(content_key(&info.bundles[&task.bundle_path]));
            }
        }
        let mut raw_only: Vec<_> = due
            .iter()
            .map(|name| self.raw_bundle_task(name, info))
            .collect();
        raw_only.sort_by(|a, b| a.bundle_path.cmp(&b.bundle_path));
        tasks.extend(raw_only);
        Ok(tasks)
    }

    fn raw_bundle_task(&self, name: &str, info: &AssetBundleInfo) -> DownloadTask {
        DownloadTask {
            bundle: self.resolve_bundle(name, &info.bundles[name]),
            priority: usize::MAX,
            export_payloads: false,
            raw_content: Some(content_key(&info.bundles[name])),
        }
    }

    fn compare_raw_bundles(
        &self,
        app_config: &AppConfig,
        info: &AssetBundleInfo,
    ) -> Result<PendingBundles, AssetExecutionError> {
        let (Some(ledger), Some(raw_bundles)) =
            (&self.raw_bundle_ledger, &self.region.export.raw_bundles)
        else {
            return Ok(PendingBundles::default());
        };
        let release = self.release_name()?;
        self.link_shared_dirs(app_config, raw_bundles);
        let shared = self.load_shared_regions(app_config, raw_bundles)?;
        let share_by_name = compile_patterns(&raw_bundles.share_by_name);
        let verify_all = self.request.mode == AssetUpdateMode::PrefetchRawBundles;
        let selected = self.select_raw_bundles(info);
        ledger.selected.store(selected.len(), Ordering::Release);

        let mut pending = PendingBundles::default();
        let (mut linked, mut link_failures) = (0_usize, 0_usize);
        for name in selected {
            let detail = &info.bundles[name];
            let revision = self.resolve_bundle(name, detail).revision;
            let content = content_key(detail);
            let entry = lock(&ledger.entries).get(name).cloned();
            let by_name = matches_any(&share_by_name, name);
            let source = shared.iter().find_map(|region| {
                let entry = region.entries.get(name)?;
                let is_same_model = by_name
                    && raw_bundles.share_with.first() == Some(&region.name)
                    && is_rebuild(detail.file_size, entry.file.size);
                (is_same_model || entry.content == content).then_some((region, entry))
            });
            if let Some((region, theirs)) = source {
                let wanted = RawBundleEntry {
                    revision: revision.clone(),
                    release: release.clone(),
                    shared_from: Some(region.name.clone()),
                    ..theirs.clone()
                };
                match self.link_raw_bundle(name, region, entry.as_ref(), &wanted) {
                    Ok(changed) => {
                        linked += usize::from(changed);
                        if entry.as_ref() != Some(&wanted) {
                            ledger.record(name, wanted);
                        }
                        continue;
                    }
                    Err(error) => {
                        // Fall back to a copy of our own; the next run tries again.
                        link_failures += 1;
                        tracing::debug!(
                            region = %self.region_name,
                            bundle = %name,
                            source = %region.name,
                            error = %error,
                            "raw bundle could not be shared"
                        );
                    }
                }
            }
            let output = self.raw_bundle_output_path(name)?;
            match entry {
                Some(entry)
                    if entry.revision == revision
                        && entry.content == content
                        && entry.file.matches(&output) =>
                {
                    if entry.release != release || verify_all {
                        pending.unverified.push(name.to_string());
                    }
                }
                _ => {
                    pending.due.insert(name.to_string());
                }
            }
        }
        tracing::info!(
            region = %self.region_name,
            selected = ledger.selected.load(Ordering::Acquire),
            linked,
            link_failures,
            due = pending.due.len(),
            unverified = pending.unverified.len(),
            "compared raw bundles with the catalogue"
        );
        Ok(pending)
    }

    fn load_shared_regions(
        &self,
        app_config: &AppConfig,
        raw_bundles: &RawBundleExportConfig,
    ) -> Result<Vec<SharedRegion>, AssetExecutionError> {
        let mut shared = Vec::new();
        for name in &raw_bundles.share_with {
            let Some(region) = app_config.regions.get(name) else {
                continue;
            };
            let Some(record) = &region.paths.downloaded_asset_record_file else {
                continue;
            };
            shared.push(SharedRegion {
                name: name.clone(),
                root: raw_bundle_root(name, region)?,
                entries: load_record(&ledger_path(record, self.platform))?,
            });
        }
        Ok(shared)
    }

    /// Points this region's path at the other region's file. Returns whether it
    /// had to change anything.
    ///
    /// The other region replaces files by renaming, so this link keeps the old
    /// content until the next run compares the catalogues again.
    fn link_raw_bundle(
        &self,
        name: &str,
        region: &SharedRegion,
        current: Option<&RawBundleEntry>,
        wanted: &RawBundleEntry,
    ) -> Result<bool, AssetExecutionError> {
        let output = self.raw_bundle_output_path(name)?;
        let is_linked = current.is_some_and(|entry| {
            entry.shared_from == wanted.shared_from && entry.file == wanted.file
        });
        if is_linked && wanted.file.matches(&output) {
            return Ok(false);
        }
        let source = sekai_asset_pipeline::raw_bundle_output_path(&region.root, name)?;
        replace_file(&output, |temporary| {
            std::fs::hard_link(&source, temporary)?;
            // Their job may have replaced the file since its ledger was read.
            if wanted.file.matches(temporary) {
                Ok(())
            } else {
                Err(std::io::Error::other(
                    "the shared file is not the recorded one",
                ))
            }
        })?;
        Ok(true)
    }

    /// Which of the bundles the CDN serves other bytes for, although their
    /// catalogue rows are unchanged.
    async fn find_rebuilt_bundles(
        &self,
        info: &AssetBundleInfo,
        names: Vec<String>,
        concurrency: usize,
        cancel_flag: &Option<Arc<AtomicBool>>,
    ) -> Result<Vec<String>, AssetExecutionError> {
        let Some(ledger) = self
            .raw_bundle_ledger
            .as_ref()
            .filter(|_| !names.is_empty())
        else {
            return Ok(Vec::new());
        };
        let release = self.release_name()?;
        let total = names.len();
        let mut rebuilt = Vec::new();
        let mut checks = futures_util::stream::iter(names)
            .map(|name| async move {
                let request = self.bundle_request(&self.raw_bundle_task(&name, info))?;
                let etag = self.client.fetch_bundle_etag(&request).await;
                Ok::<_, AssetExecutionError>((name, etag))
            })
            .buffer_unordered(concurrency);
        while let Some(check) = checks.next().await {
            self.ensure_not_cancelled(cancel_flag)?;
            let (name, served) = check?;
            let Some(mut entry) = lock(&ledger.entries).get(&name).cloned() else {
                continue;
            };
            match served {
                // Without an ETag on the CDN's side the catalogue row is all there is.
                Ok(served) if served.is_none() || served == entry.etag => {
                    if entry.release != release {
                        entry.release = release.clone();
                        ledger.record(&name, entry);
                    }
                }
                Ok(_) => rebuilt.push(name),
                // Downloading it settles the question, or reports the failure.
                Err(error) => {
                    tracing::warn!(
                        region = %self.region_name,
                        bundle = %name,
                        error = %error,
                        "raw bundle could not be checked against the CDN"
                    );
                    rebuilt.push(name);
                }
            }
        }
        tracing::info!(
            region = %self.region_name,
            checked = total,
            rebuilt = rebuilt.len(),
            "checked raw bundles against the CDN"
        );
        Ok(rebuilt)
    }

    fn raw_bundle_output_path(&self, bundle_path: &str) -> Result<PathBuf, AssetExecutionError> {
        let root = raw_bundle_root(&self.region_name, &self.region)?;
        Ok(sekai_asset_pipeline::raw_bundle_output_path(
            &root,
            bundle_path,
        )?)
    }

    /// Copies the bundle into the raw-bundle tree if the task asks for it.
    pub(super) async fn export_raw_bundle(
        &self,
        task: &DownloadTask,
        fetch: &BundleFetch,
    ) -> Result<(), AssetExecutionError> {
        let (Some(ledger), Some(content)) = (&self.raw_bundle_ledger, &task.raw_content) else {
            return Ok(());
        };
        let output = self.raw_bundle_output_path(&task.bundle_path)?;
        let source = fetch.path.clone();
        let file = blocking(move || copy_raw_bundle(&source, &output)).await?;
        ledger.record(
            &task.bundle_path,
            RawBundleEntry {
                revision: task.revision.clone(),
                content: content.clone(),
                etag: fetch.etag.clone(),
                release: self.release_name()?,
                file,
                shared_from: None,
            },
        );
        ledger.outstanding.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    /// Settles a failed download. A catalogue can name a bundle that was never
    /// uploaded; waiting for it would hold the catalogue back for good.
    pub(super) async fn settle_failed_raw_bundle(
        &self,
        task: &DownloadTask,
        error: AssetExecutionError,
    ) -> Result<(), AssetExecutionError> {
        let Some(ledger) = &self.raw_bundle_ledger else {
            return Err(error);
        };
        if !self.is_missing_from_cdn(ledger, task, &error).await? {
            return Err(error);
        }
        tracing::warn!(
            region = %self.region_name,
            bundle = %task.bundle_path,
            "the catalogue names a raw bundle that the CDN does not have"
        );
        // The file of an earlier job still is what the catalogue asks for.
        let output = self.raw_bundle_output_path(&task.bundle_path)?;
        let on_disk = lock(&ledger.entries)
            .get(&task.bundle_path)
            .is_some_and(|entry| {
                entry.revision == task.revision
                    && Some(&entry.content) == task.raw_content.as_ref()
                    && entry.file.matches(&output)
            });
        if !on_disk {
            lock(&ledger.missing).insert(task.bundle_path.clone());
        }
        ledger.outstanding.fetch_sub(1, Ordering::AcqRel);
        if task.export_payloads {
            return Err(error);
        }
        Ok(())
    }

    async fn is_missing_from_cdn(
        &self,
        ledger: &RawBundleLedger,
        task: &DownloadTask,
        error: &AssetExecutionError,
    ) -> Result<bool, AssetExecutionError> {
        // Storage that may not be listed answers 403 for a missing object, which
        // is also the answer to expired credentials.
        let refused = |error: &ClientError| {
            matches!(
                error,
                ClientError::HttpStatus {
                    status: 403 | 404,
                    ..
                }
            )
        };
        if task.raw_content.is_none()
            || !matches!(error, AssetExecutionError::AssetClient(error) if refused(error))
        {
            return Ok(false);
        }
        let still_refused = |served: Result<_, ClientError>| served.is_err_and(|e| refused(&e));
        if !still_refused(self.ask_cdn_for(task).await?) {
            return Ok(false);
        }
        // Asked last: a client that is still served was not the reason for the
        // refusal before.
        let witnesses = lock(&ledger.witnesses).clone();
        for witness in witnesses {
            if witness.bundle_path != task.bundle_path && self.ask_cdn_for(&witness).await?.is_ok()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn ask_cdn_for(
        &self,
        task: &DownloadTask,
    ) -> Result<Result<Option<String>, ClientError>, AssetExecutionError> {
        let request = self.bundle_request(task)?;
        Ok(self.client.fetch_bundle_etag(&request).await)
    }

    fn resolved_release(&self) -> Result<&ResolvedRelease, AssetExecutionError> {
        self.resolved_release.as_ref().ok_or_else(|| {
            AssetExecutionError::BlockingTask(
                "asset release must be resolved before exporting raw bundles".to_string(),
            )
        })
    }

    /// Names the release across app versions: a Nuverse revision restarts with
    /// each of them, so it takes both.
    fn release_name(&self) -> Result<String, AssetExecutionError> {
        let asset_version = &self.resolved_release()?.asset_version;
        Ok(match &self.region.provider {
            RegionProviderConfig::Nuverse { app_version, .. } => {
                format!("{app_version}-r{asset_version}")
            }
            RegionProviderConfig::ColorfulPalette { .. } => asset_version.clone(),
        })
    }

    /// Whether the run has to keep the catalogue's bytes for publishing.
    pub(super) fn publishes_raw_catalog(&self) -> bool {
        self.raw_bundle_ledger.is_some()
            && self.platform == self.region.raw_bundle_platform()
            && self
                .region
                .export
                .raw_bundles
                .as_ref()
                .is_some_and(|raw_bundles| raw_bundles.catalog_dir.is_some())
    }

    fn publish_raw_catalog(&self) -> Result<(), AssetExecutionError> {
        let (Some(ledger), Some(bytes)) = (&self.raw_bundle_ledger, &self.raw_catalog) else {
            return Ok(());
        };
        let raw_bundles = self.region.export.raw_bundles.as_ref();
        let Some(root) = raw_bundles.and_then(|raw_bundles| raw_bundles.catalog_dir.as_deref())
        else {
            return Ok(());
        };
        if ledger.outstanding.load(Ordering::Acquire) != 0 {
            tracing::warn!(
                region = %self.region_name,
                "raw bundles are incomplete; keeping the published catalogue"
            );
            return Ok(());
        }
        let root = Path::new(root);
        let release = self.resolved_release()?;
        let asset_version = self.release_name()?;
        let app_version = match &self.region.provider {
            RegionProviderConfig::Nuverse { app_version, .. } => Some(app_version.clone()),
            RegionProviderConfig::ColorfulPalette { .. } => None,
        };
        // The version comes from a request or a CDN response and names a file here.
        let is_file_name = asset_version.starts_with(|c: char| c.is_ascii_alphanumeric())
            && asset_version
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'));
        if !is_file_name {
            return Err(AssetExecutionError::InvalidRawBundlePath {
                bundle: asset_version,
                reason: "the asset version cannot name a catalogue file".to_string(),
            });
        }
        let catalog = format!("catalogs/{asset_version}.msgpack");
        publish_file(&root.join(&catalog), bytes)?;
        let costume_patterns = raw_bundles
            .map(|raw_bundles| raw_bundles.costume_catalog.as_slice())
            .filter(|patterns| !patterns.is_empty());
        let costume_catalog = match costume_patterns {
            Some(patterns) => {
                let costumes = costume_catalog(bytes, patterns)?;
                let name = costume_catalog_name(&catalog, &costumes);
                publish_file(&root.join(&name), &costumes)?;
                Some(name)
            }
            None => None,
        };
        let previous = update_current(root, |current| {
            // One older catalogue stays for clients that read `current.json` just
            // before it changed.
            if current.catalog != catalog {
                let last = std::mem::replace(&mut current.catalog, catalog.clone());
                current.previous_catalog = Some(last).filter(|name| !name.is_empty());
            }
            current.asset_hash = Some(release.asset_hash.clone()).filter(|hash| !hash.is_empty());
            // Of the others, only the costume master sync knows the app version.
            if let Some(app_version) = app_version {
                current.app_version = Some(app_version);
                current.provider_version = Some(release.asset_version.clone());
            }
            current.asset_version = asset_version;
            current.costume_catalog = costume_catalog;
            current.in_scope = ledger.selected.load(Ordering::Acquire);
            current.missing = lock(&ledger.missing).iter().cloned().collect();
            current.finished_at =
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        })?;
        let obsolete = previous.previous_catalog.filter(|name| {
            previous.catalog != catalog && *name != catalog && is_published_catalog(name)
        });
        if let Some(obsolete) = obsolete {
            for path in published_catalog_files(root, &obsolete) {
                let _ = std::fs::remove_file(gzip_path(&path));
                let _ = std::fs::remove_file(path);
            }
        }
        Ok(())
    }

    /// Links the `link_dirs` of the regions this one shares with.
    fn link_shared_dirs(&self, app_config: &AppConfig, raw_bundles: &RawBundleExportConfig) {
        let Some(root) = raw_bundles.catalog_dir.as_deref().map(Path::new) else {
            return;
        };
        for name in &raw_bundles.share_with {
            let Some(source) = app_config
                .regions
                .get(name)
                .and_then(|region| region.export.raw_bundles.as_ref()?.catalog_dir.as_deref())
            else {
                continue;
            };
            for dir in &raw_bundles.link_dirs {
                let shared = Path::new(source).join(dir);
                if !shared.is_dir() {
                    continue;
                }
                if let Err(error) = link_tree(&shared, &root.join(dir)) {
                    tracing::warn!(
                        region = %self.region_name,
                        source = %name,
                        dir = %dir,
                        error = %error,
                        "shared files could not be linked"
                    );
                }
            }
        }
    }
}

const COSTUME_CATALOG_SUFFIX: &str = ".costume.msgpack";

/// The costume catalogue that belongs to a published one. Its name changes with
/// its content, because caches keep a catalogue for long.
fn costume_catalog_name(catalog: &str, content: &[u8]) -> String {
    let name = catalog.strip_suffix(".msgpack").unwrap_or(catalog);
    let digest = hex::encode(Sha256::digest(content));
    format!("{name}-{}{COSTUME_CATALOG_SUFFIX}", &digest[..8])
}

/// A published catalogue and the costume catalogues that belonged to it.
fn published_catalog_files(root: &Path, catalog: &str) -> Vec<PathBuf> {
    let full = root.join(catalog);
    let mut files = Vec::new();
    let version = full.file_stem().and_then(|name| name.to_str());
    let folder = full.parent().map(std::fs::read_dir);
    if let (Some(version), Some(Ok(entries))) = (version, folder) {
        files.extend(entries.flatten().map(|entry| entry.path()).filter(|path| {
            let name = path.file_name().and_then(|name| name.to_str());
            let of_costumes = name.and_then(|name| {
                name.strip_prefix(version)?
                    .strip_suffix(COSTUME_CATALOG_SUFFIX)
            });
            // Up to 7.9 the name had no digest.
            of_costumes.is_some_and(|rest| {
                let digest = rest.strip_prefix('-').unwrap_or_default();
                rest.is_empty()
                    || (digest.len() == 8 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()))
            })
        }));
    }
    files.push(full);
    files
}

/// Only a name this module writes is ever deleted, whatever `current.json` says.
fn is_published_catalog(name: &str) -> bool {
    name.strip_prefix("catalogs/")
        .and_then(|name| name.strip_suffix(".msgpack"))
        .is_some_and(|version| !version.is_empty() && !version.contains(['/', '\\']))
}

fn copy_raw_bundle(source: &Path, output: &Path) -> Result<FileStamp, AssetExecutionError> {
    replace_file(output, |temporary| {
        std::fs::copy(source, temporary).map(|_| ())
    })?;
    FileStamp::read(output).map_err(|source| AssetExecutionError::WriteRawBundle {
        path: output.to_path_buf(),
        source,
    })
}

/// Whether two regions' builds of a bundle differ no more than a rebuild makes
/// them. A region that changed the model or a texture is further off.
fn is_rebuild(ours: i64, theirs: u64) -> bool {
    const MIN_BYTES: u64 = 4096;
    let ours = u64::try_from(ours).unwrap_or(0);
    ours.abs_diff(theirs) <= MIN_BYTES.max(ours / 100)
}

fn add_dependencies<'a>(info: &'a AssetBundleInfo, selected: &mut HashSet<&'a str>) {
    let mut pending: Vec<&str> = selected.iter().copied().collect();
    while let Some(name) = pending.pop() {
        for dependency in &info.bundles[name].dependencies {
            if let Some((dependency, _)) = info.bundles.get_key_value(dependency) {
                if selected.insert(dependency) {
                    pending.push(dependency);
                }
            }
        }
    }
}

/// A catalogue with fewer bundles, and of each only what a viewer needs to
/// load it.
#[derive(Serialize)]
struct CostumeCatalog<'a> {
    version: &'a Option<String>,
    os: &'a Option<String>,
    bundles: BTreeMap<&'a str, CostumeBundle<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CostumeBundle<'a> {
    bundle_name: &'a str,
    hash: &'a str,
    crc: i64,
    file_size: i64,
    dependencies: &'a [String],
}

fn costume_catalog(catalog: &[u8], patterns: &[String]) -> Result<Vec<u8>, AssetExecutionError> {
    let info: AssetBundleInfo = rmp_serde::from_slice(catalog)
        .map_err(|error| AssetExecutionError::AssetInfoDecode(error.to_string()))?;
    let patterns = compile_patterns(patterns);
    let names = info.bundles.keys().map(String::as_str);
    let mut selected = names.filter(|name| matches_any(&patterns, name)).collect();
    add_dependencies(&info, &mut selected);
    let bundles = selected.into_iter().map(|name| {
        let detail = &info.bundles[name];
        let bundle = CostumeBundle {
            bundle_name: &detail.bundle_name,
            // Random digits, a third of the compressed file. A client without
            // it names a bundle's content by checksum and size, as it has to
            // where the game's catalogue has none.
            hash: "",
            crc: detail.crc,
            file_size: detail.file_size,
            dependencies: &detail.dependencies,
        };
        (name, bundle)
    });
    rmp_serde::to_vec_named(&CostumeCatalog {
        version: &info.version,
        os: &info.os,
        bundles: bundles.collect(),
    })
    .map_err(|error| AssetExecutionError::BlockingTask(error.to_string()))
}

/// Hard-links every file below `source` to the same place below `target`.
fn link_tree(source: &Path, target: &Path) -> std::io::Result<()> {
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let (from, to) = (entry.path(), target.join(entry.file_name()));
        if entry.file_type()?.is_dir() {
            link_tree(&from, &to)?;
        } else if !FileStamp::read(&from)?.matches(&to) {
            replace_file(&to, |temporary| std::fs::hard_link(&from, temporary))
                .map_err(std::io::Error::other)?;
        }
    }
    Ok(())
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, AssetExecutionError> + Send + 'static,
) -> Result<T, AssetExecutionError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|source| AssetExecutionError::BlockingTask(source.to_string()))?
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::os::unix::fs::MetadataExt;

    use axum::extract::{Path as UrlPath, State};
    use axum::http::{header, Method, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use tempfile::{tempdir, TempDir};

    use super::super::test_support::{encrypt_asset_info, test_region, text_asset_unity_fs_bundle};
    use crate::core::config::SupersededBundles;
    use crate::core::models::{AssetUpdateRequest, ExecutionSummary};
    use crate::core::pipeline::prepare_asset_run;
    use crate::core::published_files::PublishedCatalog;
    use sekai_asset_pipeline::AssetCategory;

    #[derive(Clone, Default)]
    struct Bundle {
        crc: u64,
        body: Vec<u8>,
        dependencies: Vec<String>,
        /// Listed, but answered with this status.
        status: Option<StatusCode>,
    }

    fn bundle(crc: u64, body: &str) -> Bundle {
        Bundle {
            crc,
            body: body.as_bytes().to_vec(),
            ..Bundle::default()
        }
    }

    fn catalogue(bundles: &HashMap<String, Bundle>) -> AssetBundleInfo {
        AssetBundleInfo {
            version: Some("1".to_string()),
            os: Some("ios".to_string()),
            bundles: bundles
                .iter()
                .map(|(name, bundle)| {
                    let detail = AssetBundleDetail {
                        bundle_name: name.clone(),
                        cache_file_name: String::new(),
                        cache_directory_name: String::new(),
                        hash: format!("hash-{}", bundle.crc),
                        category: AssetCategory::StartApp,
                        crc: bundle.crc.try_into().unwrap(),
                        file_size: bundle.body.len().try_into().unwrap(),
                        dependencies: bundle.dependencies.clone(),
                        paths: Vec::new(),
                        is_builtin: false,
                        is_relocate: None,
                        md5_hash: None,
                        download_path: None,
                    };
                    (name.clone(), detail)
                })
                .collect(),
        }
    }

    #[derive(Default)]
    struct CdnState {
        bundles: HashMap<String, HashMap<String, Bundle>>,
        requests: Vec<String>,
    }

    /// A provider for every region, whose bundles a test can replace, and the
    /// updater's files. A region with a platform is another one, `tw-android`.
    struct Setup {
        cdn: Arc<Mutex<CdnState>>,
        files: TempDir,
        config: AppConfig,
    }

    async fn answer(
        State(cdn): State<Arc<Mutex<CdnState>>>,
        method: Method,
        UrlPath((region, kind, path)): UrlPath<(String, String, String)>,
    ) -> axum::response::Response {
        let mut cdn = lock(&cdn);
        let Some(bundles) = cdn.bundles.get(&region) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        match kind.as_str() {
            "version" if region.ends_with("-android") => "26".into_response(),
            "version" => "28".into_response(),
            "info" => encrypt_asset_info(&catalogue(bundles)).into_response(),
            _ => {
                let bundle = bundles[&path].clone();
                cdn.requests.push(format!("{method} {region} {path}"));
                if let Some(status) = bundle.status {
                    return status.into_response();
                }
                let etag = format!("\"{}\"", bundle.body.escape_ascii());
                ([(header::ETAG, etag)], bundle.body).into_response()
            }
        }
    }

    impl Setup {
        /// `jp` exports everything; `tw` shares with it.
        async fn new() -> Self {
            let cdn = Arc::new(Mutex::new(CdnState::default()));
            let app = axum::Router::new()
                .route("/{region}/{kind}/{*path}", get(answer))
                .with_state(cdn.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

            let files = tempdir().unwrap();
            let region = |name: &str, provider| {
                let mut region = test_region(provider);
                let path = |file: &str| Some(files.path().join(file).to_string_lossy().into());
                // The payload export has nothing to do; only raw bundles move.
                region.filters.start_app = Vec::new();
                region.filters.on_demand = Vec::new();
                region.paths.asset_save_dir = path(&format!("{name}/save"));
                region.paths.downloaded_asset_record_file = path(&format!("{name}.json"));
                region.export.raw_bundles = Some(RawBundleExportConfig {
                    output_dir: path(&format!("{name}/bundles")),
                    catalog_dir: path(name),
                    ..RawBundleExportConfig::default()
                });
                region
            };
            let jp = region(
                "jp",
                RegionProviderConfig::ColorfulPalette {
                    asset_info_url_template: format!("http://{address}/jp/info/{{asset_version}}"),
                    asset_bundle_url_template: format!(
                        "http://{address}/jp/bundle/{{bundle_path}}"
                    ),
                    profile: "production".to_string(),
                    profile_hashes: BTreeMap::from([("production".to_string(), String::new())]),
                    required_cookies: false,
                    cookie_bootstrap_url: None,
                },
            );
            let mut tw = region(
                "tw",
                RegionProviderConfig::Nuverse {
                    asset_version_url: format!("http://{address}/tw/version/now"),
                    app_version: "6.4.0".to_string(),
                    asset_info_url_template: format!("http://{address}/tw/info/{{asset_version}}"),
                    asset_bundle_url_template: format!(
                        "http://{address}/tw/bundle/{{bundle_path}}"
                    ),
                    required_cookies: false,
                    cookie_bootstrap_url: None,
                },
            );
            let raw_bundles = tw.export.raw_bundles.as_mut().unwrap();
            raw_bundles.share_with = vec!["jp".to_string()];
            raw_bundles.share_by_name = vec!["^body/".to_string()];
            let mut config = AppConfig {
                regions: BTreeMap::from([("jp".to_string(), jp), ("tw".to_string(), tw)]),
                ..AppConfig::default()
            };
            config.execution.retry.attempts = 1;
            config.validate().unwrap();
            Self { cdn, files, config }
        }

        fn serve(&self, region: &str, bundles: &[(&str, Bundle)]) {
            let bundles = bundles
                .iter()
                .map(|(name, bundle)| ((*name).to_string(), bundle.clone()))
                .collect();
            lock(&self.cdn).bundles.insert(region.to_string(), bundles);
        }

        fn context(
            &self,
            region: &str,
            version: &str,
            mode: AssetUpdateMode,
        ) -> AssetExecutionContext {
            let request = AssetUpdateRequest {
                region: region.to_string(),
                asset_version: Some(version.to_string()),
                asset_hash: Some("hash".to_string()),
                dry_run: false,
                mode,
            };
            let prepared = prepare_asset_run(&self.config, &request).unwrap();
            AssetExecutionContext::new(&self.config, &prepared, &request).unwrap()
        }

        /// Runs an update and returns the bundle requests it made, sorted.
        async fn update(&self, region: &str, version: &str) -> (ExecutionSummary, Vec<String>) {
            lock(&self.cdn).requests.clear();
            let summary = self
                .context(region, version, AssetUpdateMode::Update)
                .execute(&self.config, None, None)
                .await
                .unwrap();
            (summary, self.requests())
        }

        fn requests(&self) -> Vec<String> {
            let mut requests = std::mem::take(&mut lock(&self.cdn).requests);
            requests.sort();
            requests
        }

        fn path(&self, path: &str) -> PathBuf {
            self.files.path().join(path)
        }

        fn read(&self, path: &str) -> String {
            std::fs::read_to_string(self.path(path)).unwrap()
        }

        fn inode(&self, path: &str) -> u64 {
            std::fs::metadata(self.path(path)).unwrap().ino()
        }

        fn published(&self, region: &str) -> PublishedCatalog {
            load_record(&self.path(&format!("{region}/current.json"))).unwrap()
        }
    }

    #[tokio::test]
    async fn selection_follows_dependencies_and_ignores_the_region_filters() {
        let mut setup = Setup::new().await;
        let raw_bundles = &mut setup
            .config
            .regions
            .get_mut("jp")
            .unwrap()
            .export
            .raw_bundles;
        *raw_bundles = Some(RawBundleExportConfig {
            include: vec!["^live_pv/".to_string()],
            exclude: vec!["/debug/".to_string(), "^shader/".to_string()],
            superseded: vec![SupersededBundles {
                pattern: "^live_pv/character/(.*)$".to_string(),
                by: "live_pv/characterv2/$1".to_string(),
            }],
            ..RawBundleExportConfig::default()
        });
        let context = setup.context("jp", "1", AssetUpdateMode::Update);
        let with = |dependencies: &[&str]| Bundle {
            dependencies: dependencies.iter().map(|d| (*d).to_string()).collect(),
            ..Bundle::default()
        };
        let info = catalogue(&HashMap::from(
            [
                ("live_pv/body", with(&["shader/live", "live_pv/gone"])),
                ("live_pv/debug/body", with(&["debug/only"])),
                // A cycle, reached only through a dependency the excludes match.
                ("shader/live", with(&["shader/common"])),
                ("shader/common", with(&["shader/live"])),
                ("shader/unused", with(&[])),
                ("debug/only", with(&[])),
                // Only the first has a replacement.
                ("live_pv/character/1", with(&[])),
                ("live_pv/characterv2/1", with(&[])),
                ("live_pv/character/2", with(&[])),
            ]
            .map(|(name, bundle)| (name.to_string(), bundle)),
        ));

        assert_eq!(
            context.select_raw_bundles(&info),
            HashSet::from([
                "live_pv/body",
                "shader/live",
                "shader/common",
                "live_pv/characterv2/1",
                "live_pv/character/2",
            ])
        );
    }

    #[tokio::test]
    async fn a_region_downloads_only_what_the_other_one_does_not_have() {
        let mut setup = Setup::new().await;
        // `output_dir` is enough for a region that exports nothing else.
        for region in setup.config.regions.values_mut() {
            region.paths.asset_save_dir = None;
        }
        setup.serve(
            "jp",
            &[
                ("music/a", bundle(1, "same")),
                ("stamp/a", bundle(2, "japanese")),
                ("body/a", bundle(3, "jp body")),
            ],
        );
        setup.serve(
            "tw",
            &[
                ("music/a", bundle(1, "same")),
                ("stamp/a", bundle(20, "chinese!")),
                ("body/a", bundle(30, "tw body")),
                ("body/tw_only", bundle(4, "exclusive")),
            ],
        );
        setup.update("jp", "1").await;

        let (_, requests) = setup.update("tw", "").await;

        assert_eq!(requests, ["GET tw body/tw_only", "GET tw stamp/a"]);
        assert_eq!(setup.read("tw/bundles/stamp/a.bundle"), "chinese!");
        for shared in ["music/a", "body/a"] {
            assert_eq!(
                setup.inode(&format!("tw/bundles/{shared}.bundle")),
                setup.inode(&format!("jp/bundles/{shared}.bundle")),
            );
        }
        assert_eq!(setup.published("tw").in_scope, 4);
        assert_eq!(setup.update("tw", "").await.1, [""; 0]);

        // jp moves on. A bundle shared by content stays what tw's catalogue
        // lists, without a download; one shared by name follows jp.
        setup.serve(
            "jp",
            &[
                ("music/a", bundle(10, "newer")),
                ("body/a", bundle(31, "jp body 2")),
            ],
        );
        setup.update("jp", "2").await;
        assert_eq!(setup.read("tw/bundles/body/a.bundle"), "jp body");

        let (_, requests) = setup.update("tw", "").await;

        assert_eq!(requests, [""; 0]);
        assert_eq!(setup.read("tw/bundles/music/a.bundle"), "same");
        assert_eq!(setup.read("tw/bundles/body/a.bundle"), "jp body 2");
    }

    #[tokio::test]
    async fn an_own_copy_gives_way_once_the_other_region_has_the_bundle() {
        let setup = Setup::new().await;
        for region in ["jp", "tw"] {
            setup.serve(region, &[("music/a", bundle(1, "same"))]);
        }
        let (_, requests) = setup.update("tw", "").await;
        assert_eq!(requests, ["GET tw music/a"]);
        setup.update("jp", "1").await;

        let (_, requests) = setup.update("tw", "").await;

        assert_eq!(requests, [""; 0]);
        let shared = setup.inode("jp/bundles/music/a.bundle");
        assert_eq!(setup.inode("tw/bundles/music/a.bundle"), shared);

        // Without tw's ledger the link is made again over itself; no temporary
        // name is left behind.
        std::fs::remove_file(setup.path("tw.raw_bundles.json")).unwrap();
        assert_eq!(setup.update("tw", "").await.1, [""; 0]);
        let files = std::fs::read_dir(setup.path("tw/bundles/music")).unwrap();
        assert_eq!(files.count(), 1);
    }

    #[tokio::test]
    async fn only_a_rebuild_of_the_first_region_is_shared_by_name() {
        let mut setup = Setup::new().await;
        setup.serve(
            "jp",
            &[
                ("body/a", bundle(1, "jp body")),
                ("body/b", bundle(2, "same")),
            ],
        );
        setup.serve(
            "tw",
            &[
                ("body/a", bundle(10, "tw body")),
                ("body/b", bundle(2, "same")),
            ],
        );
        setup.update("jp", "1").await;
        assert_eq!(setup.update("tw", "").await.1, [""; 0]);

        // tw changes the costume: its build is no longer a rebuild of jp's.
        let changed = "tw's own body".repeat(1000);
        setup.serve(
            "tw",
            &[
                ("body/a", bundle(11, &changed)),
                ("body/b", bundle(2, "same")),
            ],
        );
        assert_eq!(setup.update("tw", "").await.1, ["GET tw body/a"]);
        assert_eq!(setup.read("tw/bundles/body/a.bundle"), changed);
        setup.serve(
            "tw",
            &[
                ("body/a", bundle(10, "tw body")),
                ("body/b", bundle(2, "same")),
            ],
        );
        assert_eq!(setup.update("tw", "").await.1, [""; 0]);

        // Behind another region, jp's build is no replacement for tw's own.
        let tw = setup.config.regions.get_mut("tw").unwrap();
        tw.export.raw_bundles.as_mut().unwrap().share_with = ["kr", "jp"].map(String::from).into();
        let (_, requests) = setup.update("tw", "").await;

        assert_eq!(requests, ["GET tw body/a"]);
        assert_eq!(setup.read("tw/bundles/body/a.bundle"), "tw body");
        assert_eq!(setup.read("jp/bundles/body/a.bundle"), "jp body");
        let shared = "bundles/body/b.bundle";
        assert_eq!(
            setup.inode(&format!("tw/{shared}")),
            setup.inode(&format!("jp/{shared}"))
        );
    }

    #[tokio::test]
    async fn a_shared_file_that_is_not_the_recorded_one_is_not_linked() {
        let setup = Setup::new().await;
        for region in ["jp", "tw"] {
            setup.serve(region, &[("music/a", bundle(1, "same"))]);
        }
        setup.update("jp", "1").await;
        // As if a jp job had replaced the file and not saved its ledger yet.
        std::fs::write(setup.path("jp/bundles/music/a.bundle"), "being replaced").unwrap();

        let (_, requests) = setup.update("tw", "").await;

        assert_eq!(requests, ["GET tw music/a"]);
        assert_eq!(setup.read("tw/bundles/music/a.bundle"), "same");
        // jp notices its own file, too.
        assert_eq!(setup.update("jp", "1").await.1, ["GET jp music/a"]);
    }

    #[tokio::test]
    async fn a_new_version_fetches_only_the_bundles_the_cdn_rebuilt() {
        let setup = Setup::new().await;
        setup.serve("jp", &[("a", bundle(1, "one")), ("b", bundle(2, "two"))]);
        setup.update("jp", "1").await;
        assert_eq!(setup.update("jp", "1").await.1, [""; 0]);

        // The same rows, but other bytes for `b`.
        setup.serve("jp", &[("a", bundle(1, "one")), ("b", bundle(2, "TWO"))]);
        assert_eq!(setup.update("jp", "1").await.1, [""; 0]);
        let (summary, requests) = setup.update("jp", "2").await;

        assert_eq!(requests, ["GET jp b", "HEAD jp a", "HEAD jp b"]);
        assert_eq!(summary.queued_downloads, 1);
        assert_eq!(setup.read("jp/bundles/b.bundle"), "TWO");
        assert_eq!(setup.update("jp", "2").await.1, [""; 0]);

        // A prefetch job checks within a version as well.
        setup.serve("jp", &[("a", bundle(1, "ONE")), ("b", bundle(2, "TWO"))]);
        let summary = setup
            .context("jp", "2", AssetUpdateMode::PrefetchRawBundles)
            .prefetch_asset_bundles(&setup.config, None, None)
            .await
            .unwrap();
        assert_eq!(summary.completed_downloads, 1);
        assert_eq!(setup.requests(), ["GET jp a", "HEAD jp a", "HEAD jp b"]);
        assert_eq!(setup.read("jp/bundles/a.bundle"), "ONE");

        // A bundle that cannot be checked counts as a failure and keeps its file.
        let broken = Bundle {
            status: Some(StatusCode::INTERNAL_SERVER_ERROR),
            ..bundle(1, "ONE")
        };
        setup.serve("jp", &[("a", broken), ("b", bundle(2, "TWO"))]);
        let (summary, _) = setup.update("jp", "3").await;
        assert_eq!(summary.failed_downloads, 1);
        assert_eq!(setup.read("jp/bundles/a.bundle"), "ONE");
        assert_eq!(setup.published("jp").asset_version, "2");
    }

    #[tokio::test]
    async fn the_catalogue_is_published_only_when_every_bundle_is_there() {
        let mut setup = Setup::new().await;
        let good = [("a", bundle(1, "one"))];
        setup.serve("jp", &good);
        setup.update("jp", "1").await;
        let published = setup.published("jp");
        assert_eq!(published.catalog, "catalogs/1.msgpack");
        assert_eq!(published.asset_hash.as_deref(), Some("hash"));
        let bytes = std::fs::read(setup.path("jp/catalogs/1.msgpack")).unwrap();
        let catalogue = sekai_asset_pipeline::decode_asset_bundle_info(&bytes).unwrap();
        assert!(catalogue.bundles.contains_key("a"));

        let broken = Bundle {
            status: Some(StatusCode::INTERNAL_SERVER_ERROR),
            ..bundle(2, "two")
        };
        setup.serve("jp", &[("a", bundle(1, "one")), ("b", broken)]);
        let (summary, _) = setup.update("jp", "2").await;
        assert_eq!(summary.failed_downloads, 1);
        assert_eq!(setup.published("jp").asset_version, "1");
        assert!(!setup.path("jp/catalogs/2.msgpack").exists());

        // The previous catalogue stays; the one before it goes.
        setup.serve("jp", &good);
        for version in ["2", "2", "3"] {
            setup.update("jp", version).await;
        }
        let published = setup.published("jp");
        assert_eq!(published.catalog, "catalogs/3.msgpack");
        let previous = published.previous_catalog.as_deref();
        assert_eq!(previous, Some("catalogs/2.msgpack"));
        // Each with its gzip copy.
        let files = std::fs::read_dir(setup.path("jp/catalogs")).unwrap();
        assert_eq!(files.count(), 4);

        setup.serve("tw", &good);
        setup.update("tw", "").await;
        let published = setup.published("tw");
        assert_eq!(published.asset_version, "6.4.0-r28");
        assert_eq!(published.provider_version.as_deref(), Some("28"));

        // A new app version can restart at the same revision; it is a new release.
        let tw = setup.config.regions.get_mut("tw").unwrap();
        tw.export.raw_bundles.as_mut().unwrap().share_with.clear();
        setup.update("tw", "").await;
        let tw = setup.config.regions.get_mut("tw").unwrap();
        let RegionProviderConfig::Nuverse { app_version, .. } = &mut tw.provider else {
            unreachable!()
        };
        *app_version = "6.5.0".to_string();
        assert_eq!(setup.update("tw", "").await.1, ["HEAD tw a"]);
        assert_eq!(setup.published("tw").asset_version, "6.5.0-r28");
    }

    #[derive(serde::Deserialize)]
    struct CostumeCatalogFile {
        os: String,
        bundles: BTreeMap<String, CostumeBundleRow>,
    }

    #[derive(Debug, PartialEq, serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CostumeBundleRow {
        hash: String,
        crc: i64,
        file_size: i64,
        dependencies: Vec<String>,
    }

    #[tokio::test]
    async fn a_costume_catalogue_goes_with_the_full_one() {
        let mut setup = Setup::new().await;
        let raw_bundles = |setup: &mut Setup, change: fn(&mut RawBundleExportConfig)| {
            let jp = setup.config.regions.get_mut("jp").unwrap();
            change(jp.export.raw_bundles.as_mut().unwrap());
        };
        raw_bundles(&mut setup, |raw_bundles| {
            raw_bundles.costume_catalog = vec!["^body/".to_string()];
        });
        let body = Bundle {
            dependencies: vec!["shader/live".to_string(), "gone".to_string()],
            ..bundle(1, "body")
        };
        let bundles = [
            ("body/a", body),
            ("shader/live", bundle(2, "shader")),
            ("music/a", bundle(3, "music")),
        ];
        setup.serve("jp", &bundles);
        setup.update("jp", "1").await;
        // What the costume master sync adds stays.
        update_current(&setup.path("jp"), |current| {
            current.data_version = Some("1.0.9".to_string());
            current.app_version = Some("1.0".to_string());
        })
        .unwrap();
        // The first has a second costume catalogue, under the name of 7.9.
        for name in ["1.costume.msgpack", "other.costume.msgpack"] {
            publish_file(&setup.path(&format!("jp/catalogs/{name}")), b"old").unwrap();
        }
        for version in ["2", "3"] {
            setup.update("jp", version).await;
        }

        let published = setup.published("jp");
        let name = published.costume_catalog.clone().unwrap();
        assert!(name.starts_with("catalogs/3-") && name.ends_with(".costume.msgpack"));
        assert_eq!(published.data_version.as_deref(), Some("1.0.9"));
        assert_eq!(published.app_version.as_deref(), Some("1.0"));
        let bytes = std::fs::read(setup.path(&format!("jp/{name}"))).unwrap();
        let catalogue: CostumeCatalogFile = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(catalogue.os, "ios");
        let bundle = |crc: i64, size: i64, dependencies: &[&str]| CostumeBundleRow {
            hash: String::new(),
            crc,
            file_size: size,
            dependencies: dependencies.iter().map(|d| (*d).to_string()).collect(),
        };
        let expected = [
            ("body/a", bundle(1, 4, &["shader/live", "gone"])),
            ("shader/live", bundle(2, 6, &[])),
        ];
        assert_eq!(
            catalogue.bundles,
            expected.map(|(name, row)| (name.to_string(), row)).into()
        );
        let mut files: Vec<_> = std::fs::read_dir(setup.path("jp/catalogs"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        files.sort();
        let digest = &name["catalogs/3-".len()..];
        let kept = [
            format!("2-{digest}"),
            "2.msgpack".to_string(),
            format!("3-{digest}"),
            "3.msgpack".to_string(),
            "other.costume.msgpack".to_string(),
        ];
        let kept: Vec<_> = kept
            .iter()
            .flat_map(|name| [name.clone(), format!("{name}.gz")])
            .collect();
        assert_eq!(files, kept);

        raw_bundles(&mut setup, |raw_bundles| {
            raw_bundles.costume_catalog.clear()
        });
        setup.update("jp", "3").await;
        assert_eq!(setup.published("jp").costume_catalog, None);
    }

    #[tokio::test]
    async fn the_files_of_a_shared_directory_are_linked() {
        let mut setup = Setup::new().await;
        setup.serve("jp", &[]);
        setup.serve("tw", &[]);
        let tw = setup.config.regions.get_mut("tw").unwrap();
        let raw_bundles = tw.export.raw_bundles.as_mut().unwrap();
        raw_bundles.link_dirs = vec!["ui".to_string(), "absent".to_string()];
        std::fs::create_dir_all(setup.path("jp/ui/archive")).unwrap();
        std::fs::write(setup.path("jp/ui/archive/1.png"), "one").unwrap();

        setup.update("tw", "").await;
        let linked = |setup: &Setup| {
            assert_eq!(
                setup.inode("tw/ui/archive/1.png"),
                setup.inode("jp/ui/archive/1.png")
            );
        };
        linked(&setup);

        // A replaced file is linked again.
        std::fs::remove_file(setup.path("jp/ui/archive/1.png")).unwrap();
        std::fs::write(setup.path("jp/ui/archive/1.png"), "replaced").unwrap();
        setup.update("tw", "").await;
        linked(&setup);

        // Failing to link them does not fail the job.
        std::fs::remove_dir_all(setup.path("tw/ui")).unwrap();
        std::fs::write(setup.path("tw/ui"), "in the way").unwrap();
        setup.update("tw", "").await;
        assert_eq!(setup.read("tw/ui"), "in the way");
    }

    #[tokio::test]
    async fn a_bundle_that_the_cdn_does_not_have_does_not_hold_the_catalogue_back() {
        let setup = Setup::new().await;
        let refused = |crc, body| Bundle {
            status: Some(StatusCode::FORBIDDEN),
            ..bundle(crc, body)
        };
        // Also on the first job, whichever download finishes first.
        setup.serve("jp", &[("a", bundle(1, "one")), ("b", refused(2, "two"))]);
        let (summary, requests) = setup.update("jp", "1").await;
        assert_eq!(summary.failed_downloads, 0);
        assert_eq!(requests, ["GET jp a", "GET jp b", "HEAD jp a", "HEAD jp b"]);
        let published = setup.published("jp");
        assert_eq!(published.asset_version, "1");
        assert_eq!(published.in_scope, 2);
        assert_eq!(published.missing, ["b"]);

        // Refused altogether, the client cannot tell what is missing.
        setup.serve("jp", &[("a", refused(1, "one")), ("b", refused(2, "two"))]);
        assert_eq!(setup.update("jp", "2").await.0.failed_downloads, 2);
        assert_eq!(setup.published("jp").asset_version, "1");

        // What is on disk already is not missing.
        setup.serve("jp", &[("a", refused(1, "one")), ("c", bundle(3, "three"))]);
        assert_eq!(setup.update("jp", "3").await.0.failed_downloads, 0);
        let published = setup.published("jp");
        assert_eq!(published.asset_version, "3");
        assert!(published.missing.is_empty());
        assert_eq!(setup.read("jp/bundles/a.bundle"), "one");

        // Every run asks again, so a late upload is found.
        setup.serve("jp", &[("a", bundle(1, "one")), ("b", bundle(2, "two"))]);
        setup.update("jp", "4").await;
        assert_eq!(setup.read("jp/bundles/b.bundle"), "two");
        assert!(setup.published("jp").missing.is_empty());
    }

    #[tokio::test]
    async fn a_missing_bundle_still_fails_the_payload_export() {
        let setup = Setup::new().await;
        let refused = Bundle {
            status: Some(StatusCode::NOT_FOUND),
            ..bundle(2, "")
        };
        setup.serve("jp", &[("a", bundle(1, "one")), ("b", refused)]);
        let info = catalogue(&lock(&setup.cdn).bundles["jp"]);
        let mut context = setup.context("jp", "1", AssetUpdateMode::Update);
        let not_found = || {
            AssetExecutionError::AssetClient(ClientError::HttpStatus {
                url: String::new(),
                status: 404,
            })
        };
        let task = DownloadTask {
            export_payloads: true,
            ..context.raw_bundle_task("b", &info)
        };
        let settled = context.settle_failed_raw_bundle(&task, not_found());
        assert!(settled.await.is_err());

        context.load_raw_bundle_ledger().unwrap();
        let ledger = context.raw_bundle_ledger.clone().unwrap();
        // There is no other bundle to ask for.
        let settled = context.settle_failed_raw_bundle(&task, not_found());
        assert!(settled.await.is_err());
        assert!(lock(&ledger.missing).is_empty());

        *lock(&ledger.witnesses) = vec![context.raw_bundle_task("a", &info)];
        let settled = context.settle_failed_raw_bundle(&task, not_found());
        assert!(settled.await.is_err());
        assert!(lock(&ledger.missing).contains("b"));
    }

    #[tokio::test]
    async fn a_version_that_cannot_name_a_file_is_refused() {
        let setup = Setup::new().await;
        setup.serve("jp", &[("a", bundle(1, "one"))]);
        let mut context = setup.context("jp", "..", AssetUpdateMode::Update);
        context.load_raw_bundle_ledger().unwrap();
        context.raw_catalog = Some(Arc::new(Vec::new()));
        // Nothing planned yet: an interrupted run publishes nothing.
        context.finish_raw_bundles().await.unwrap();
        assert!(!setup.path("jp/current.json").exists());

        let ledger = context.raw_bundle_ledger.as_ref().unwrap();
        ledger.outstanding.store(0, Ordering::Release);
        assert!(matches!(
            context.finish_raw_bundles().await,
            Err(AssetExecutionError::InvalidRawBundlePath { .. })
        ));
        assert!(is_published_catalog("catalogs/7.2.0.30.msgpack"));
        for name in ["catalogs/../../x.msgpack", "x.msgpack", "catalogs/.msgpack"] {
            assert!(!is_published_catalog(name), "{name}");
        }
    }

    #[tokio::test]
    async fn failed_writes_report_the_cause_and_leave_nothing_behind() {
        let files = tempdir().unwrap();
        let target = files.path().join("dir/file");
        assert!(matches!(
            replace_file(&target, |_| Err(std::io::Error::other("full"))),
            Err(AssetExecutionError::WriteRawBundle { .. })
        ));
        assert_eq!(
            std::fs::read_dir(files.path().join("dir")).unwrap().count(),
            0
        );
        std::fs::write(files.path().join("file"), b"").unwrap();
        assert!(matches!(
            replace_file(&files.path().join("file/below"), |_| Ok(())),
            Err(AssetExecutionError::CreateRawBundleDir { .. })
        ));

        let mut setup = Setup::new().await;
        let jp = setup.config.regions.get_mut("jp").unwrap();
        jp.export.raw_bundles = Some(RawBundleExportConfig::default());
        assert_eq!(
            raw_bundle_root("jp", jp).unwrap(),
            files
                .path()
                .join("jp/save/AssetBundles")
                .strip_prefix(files.path())
                .map(|tail| { setup.files.path().join(tail) })
                .unwrap()
        );
        jp.paths.asset_save_dir = None;
        assert!(matches!(
            raw_bundle_root("jp", jp),
            Err(AssetExecutionError::MissingAssetSaveDir { .. })
        ));
    }

    #[tokio::test]
    async fn nothing_is_planned_or_saved_without_the_setting() {
        let mut setup = Setup::new().await;
        setup.serve("jp", &[("a", bundle(1, "one"))]);
        setup
            .config
            .regions
            .get_mut("jp")
            .unwrap()
            .export
            .raw_bundles = None;

        let (summary, requests) = setup.update("jp", "1").await;

        assert_eq!((summary.queued_downloads, requests.len()), (0, 0));
        assert!(!setup.path("jp.raw_bundles.json").exists());
    }

    /// Both regions export iOS payloads and Android raw bundles.
    async fn android_setup() -> Setup {
        let mut setup = Setup::new().await;
        for (name, region) in &mut setup.config.regions {
            let templates = match &mut region.provider {
                RegionProviderConfig::ColorfulPalette {
                    asset_info_url_template,
                    asset_bundle_url_template,
                    ..
                } => vec![asset_info_url_template, asset_bundle_url_template],
                RegionProviderConfig::Nuverse {
                    asset_version_url,
                    asset_info_url_template,
                    asset_bundle_url_template,
                    ..
                } => vec![
                    asset_version_url,
                    asset_info_url_template,
                    asset_bundle_url_template,
                ],
            };
            for template in templates {
                *template =
                    template.replace(&format!("/{name}/"), &format!("/{name}-{{platform}}/"));
            }
            region.export.raw_bundles.as_mut().unwrap().platform = Some(GamePlatform::Android);
        }
        setup.config.validate().unwrap();
        setup
    }

    #[tokio::test]
    async fn raw_bundles_can_come_from_another_platform_than_the_payloads() {
        let mut setup = android_setup().await;
        let jp = setup.config.regions.get_mut("jp").unwrap();
        jp.filters.start_app = vec!["^start/".to_string()];
        // Raw bundles stay out of it: its entries are the payload export's.
        setup.config.execution.asset_bundle_cache_dir =
            Some(setup.path("cache").to_string_lossy().into());
        let text = Bundle {
            body: text_asset_unity_fs_bundle("text", b"payload"),
            ..bundle(1, "")
        };
        setup.serve(
            "jp-ios",
            &[("start/a", text), ("music/a", bundle(2, "ios"))],
        );
        setup.serve(
            "jp-android",
            &[
                ("start/a", bundle(3, "android")),
                ("music/a", bundle(4, "music")),
            ],
        );
        setup.serve("tw-ios", &[("music/a", bundle(5, "tw ios"))]);
        setup.serve("tw-android", &[("music/a", bundle(4, "music"))]);

        let (summary, requests) = setup.update("jp", "1").await;

        let android = ["GET jp-android music/a", "GET jp-android start/a"];
        assert_eq!(requests, [&android[..], &["GET jp-ios start/a"]].concat());
        assert_eq!(summary.failed_downloads, 0);
        assert_eq!(summary.updated_record_entries, 1);
        assert_eq!(setup.read("jp/bundles/start/a.bundle"), "android");
        assert!(setup.read("jp.json").contains("hash-1"));
        assert_eq!(setup.published("jp").in_scope, 2);
        let bytes = std::fs::read(setup.path("jp/catalogs/1.msgpack")).unwrap();
        let catalogue = sekai_asset_pipeline::decode_asset_bundle_info(&bytes).unwrap();
        assert_eq!(catalogue.bundles["start/a"].crc, 3);
        assert!(setup.path("cache/jp/start/a").exists());
        assert!(!setup.path("cache/jp/music").exists());
        assert_eq!(setup.update("jp", "1").await.1, [""; 0]);

        // The release is the one that this platform's CDN is at.
        assert_eq!(setup.update("tw", "").await.1, [""; 0]);
        assert_eq!(setup.published("tw").asset_version, "6.4.0-r26");
        assert_eq!(
            setup.inode("tw/bundles/music/a.bundle"),
            setup.inode("jp/bundles/music/a.bundle")
        );

        std::fs::remove_file(setup.path("jp/bundles/music/a.bundle")).unwrap();
        let summary = setup
            .context("jp", "1", AssetUpdateMode::PrefetchRawBundles)
            .prefetch_asset_bundles(&setup.config, None, None)
            .await
            .unwrap();
        assert_eq!(summary.failed_downloads, 0);
        assert_eq!(setup.read("jp/bundles/music/a.bundle"), "music");
    }

    #[tokio::test]
    async fn a_platform_that_is_behind_does_not_hold_the_payload_export_back() {
        let mut setup = android_setup().await;
        let jp = setup.config.regions.get_mut("jp").unwrap();
        jp.filters.start_app = vec!["^start/".to_string()];
        let text = Bundle {
            body: text_asset_unity_fs_bundle("text", b"payload"),
            ..bundle(1, "")
        };
        setup.serve("jp-ios", &[("start/a", text)]);

        // Also with nothing left to do for the payload export.
        for requests in [&["GET jp-ios start/a"][..], &[]] {
            let update = setup.context("jp", "1", AssetUpdateMode::Update);
            let result = update.execute(&setup.config, None, None).await;
            assert!(
                matches!(result, Err(AssetExecutionError::AssetClient(_))),
                "{result:?}"
            );
            assert_eq!(setup.requests(), requests);
            assert!(setup.read("jp.json").contains("start/a"));
            assert!(!setup.path("jp/current.json").exists());
        }

        setup.serve("jp-android", &[("start/a", bundle(3, "android"))]);
        setup.update("jp", "1").await;
        assert_eq!(setup.published("jp").asset_version, "1");
    }

    #[test]
    fn regions_and_platforms_have_their_own_ledgers() {
        assert_eq!(
            ledger_path("/records/jp.json", GamePlatform::Ios),
            Path::new("/records/jp.raw_bundles.json")
        );
        assert_eq!(
            ledger_path("/records/en.json", GamePlatform::Android),
            Path::new("/records/en.raw_bundles.android.json")
        );
    }
}
