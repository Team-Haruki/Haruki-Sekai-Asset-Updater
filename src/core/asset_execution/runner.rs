//! The run loop: scheduling bundles, recording what completed, finishing jobs.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

use super::model::{
    AssetExecutionContext, BundleWorkOutput, DownloadTask, NativeBundlePostProcessJob,
};
use super::progress::ExecutionProgressUpdate;
use super::shared_files::SharedFiles;
use crate::core::config::{
    pipeline_options, AppConfig, AssetHttpVersion, GamePlatform, RegionConfig, RegionProviderConfig,
};
use crate::core::download_records::{load_download_record, save_download_record, DownloadRecord};
use crate::core::errors::AssetExecutionError;
use crate::core::git_sync::sync_chart_hashes;
use crate::core::models::{AssetUpdateRequest, ExecutionSummary, JobPhase};
use crate::core::pipeline::PreparedAssetRun;
use crate::core::storage::{upload_to_all_storages, StorageUploadOptions};
use sekai_asset_client::{
    ClientConfig, HttpVersion, ProviderEndpoint, RetryOptions as ClientRetryOptions,
    SekaiAssetClient,
};
use sekai_asset_pipeline::{
    flat_pipeline_enabled, post_process_exported_files, scan_all_files, scoped_upload_files,
    ExportPipelineError, NativeSemanticExportPathRegistry, ResolvedRelease,
};

pub(super) fn publishable_bundle_files(
    upload_enabled: bool,
    export_path: &Path,
    scoped_post_process: bool,
    scoped_files: &[PathBuf],
    generated_files: &[PathBuf],
) -> Result<Vec<PathBuf>, ExportPipelineError> {
    if !upload_enabled {
        Ok(Vec::new())
    } else if scoped_post_process {
        Ok(scoped_upload_files(scoped_files, generated_files))
    } else {
        scan_all_files(export_path)
    }
}

pub(super) fn post_process_backlog_capacity(
    download_concurrency: usize,
    post_process_concurrency: usize,
) -> usize {
    let _ = download_concurrency;
    post_process_concurrency.saturating_mul(2).max(1)
}

pub(super) fn blocking_panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "blocking task panicked".to_string()
    }
}

pub(super) fn bytes_to_units(bytes: usize) -> usize {
    bytes.div_ceil(BundleMemoryLimiter::UNIT_BYTES).max(1)
}

impl BundleMemoryLimiter {
    const UNIT_BYTES: usize = 1024 * 1024;

    pub(super) fn from_config(app_config: &AppConfig) -> Self {
        let limit_bytes = app_config.resources.memory.max_in_flight_bundle_bytes;
        if limit_bytes == 0 {
            return Self {
                semaphore: None,
                limit_bytes,
                limit_units: 0,
            };
        }
        let limit_units = bytes_to_units(limit_bytes).min(u32::MAX as usize).max(1) as u32;
        Self {
            semaphore: Some(Arc::new(Semaphore::new(limit_units as usize))),
            limit_bytes,
            limit_units,
        }
    }

    pub(super) fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub(super) async fn acquire(&self, estimated_bytes: usize) -> Option<OwnedSemaphorePermit> {
        let semaphore = self.semaphore.as_ref()?;
        let units = bytes_to_units(estimated_bytes)
            .min(self.limit_units as usize)
            .max(1) as u32;
        semaphore.clone().acquire_many_owned(units).await.ok()
    }
}

#[derive(Clone)]
pub(super) struct BundleMemoryLimiter {
    pub(super) semaphore: Option<Arc<Semaphore>>,
    pub(super) limit_bytes: usize,
    pub(super) limit_units: u32,
}

impl AssetExecutionContext {
    /// Builds an executor from an already-prepared run.
    ///
    /// Taking `PreparedAssetRun` rather than a config and a region name is what
    /// stops this path from deriving the region and the download-record path a
    /// second time, differently from the plan the caller was shown.
    pub fn new(
        app_config: &AppConfig,
        prepared: &PreparedAssetRun,
        request: &AssetUpdateRequest,
    ) -> Result<Self, AssetExecutionError> {
        let region = &prepared.region;
        let resolved_release =
            request
                .asset_version
                .as_ref()
                .map(|asset_version| ResolvedRelease {
                    asset_version: asset_version.clone(),
                    asset_hash: request.asset_hash.clone().unwrap_or_default(),
                });

        Ok(Self {
            client: Self::client_for(app_config, region, region.platform)?,
            region_name: prepared.region_name.clone(),
            region: region.clone(),
            platform: region.platform,
            request: request.clone(),
            resolved_release,
            download_record_file: prepared.download_record_file.clone(),
            raw_bundle_ledger: None,
            raw_catalog: None,
        })
    }

    pub(super) fn client_for(
        app_config: &AppConfig,
        region: &RegionConfig,
        platform: GamePlatform,
    ) -> Result<SekaiAssetClient, AssetExecutionError> {
        let endpoint = match &region.provider_for(platform) {
            RegionProviderConfig::ColorfulPalette {
                asset_info_url_template,
                asset_bundle_url_template,
                profile,
                profile_hashes,
                ..
            } => ProviderEndpoint::ColorfulPalette {
                asset_info_url_template: asset_info_url_template.clone(),
                asset_bundle_url_template: asset_bundle_url_template.clone(),
                profile: profile.clone(),
                profile_hash: profile_hashes.get(profile).cloned().unwrap_or_default(),
            },
            RegionProviderConfig::Nuverse {
                asset_version_url,
                asset_info_url_template,
                asset_bundle_url_template,
                app_version,
                ..
            } => ProviderEndpoint::Nuverse {
                asset_version_url_template: asset_version_url.clone(),
                asset_info_url_template: asset_info_url_template.clone(),
                asset_bundle_url_template: asset_bundle_url_template.clone(),
                app_version: app_version.clone(),
            },
        };
        let mut client_config = ClientConfig::new(endpoint, &region.runtime.unity_version);
        client_config.proxy = app_config.server.proxy.clone();
        client_config.http_version = match app_config.server.asset_http_version {
            AssetHttpVersion::Auto => HttpVersion::Auto,
            AssetHttpVersion::Http1 => HttpVersion::Http1,
        };
        client_config.retry = ClientRetryOptions {
            attempts: app_config.execution.retry.attempts,
            initial_backoff: Duration::from_millis(app_config.execution.retry.initial_backoff_ms),
            max_backoff: Duration::from_millis(app_config.execution.retry.max_backoff_ms),
        };
        Ok(SekaiAssetClient::new(client_config)?)
    }

    pub async fn execute(
        mut self,
        app_config: &AppConfig,
        progress: Option<UnboundedSender<ExecutionProgressUpdate>>,
        cancel_flag: Option<Arc<AtomicBool>>,
    ) -> Result<ExecutionSummary, AssetExecutionError> {
        self.ensure_not_cancelled(&cancel_flag)?;
        // Resolved once, when the run was prepared.
        let record_path = self.download_record_file.clone();
        let mut downloaded_assets = load_download_record(&record_path)?;
        self.load_raw_bundle_ledger()?;

        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::Phase {
                phase: JobPhase::FetchingAssetInfo,
                message: "fetching asset bundle info".to_string(),
            },
        );

        self.fetch_runtime_cookies_if_required().await?;

        self.ensure_not_cancelled(&cancel_flag)?;
        let info = Arc::new(self.fetch_asset_bundle_info().await?);
        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::Phase {
                phase: JobPhase::PlanningDownloads,
                message: "building download task list".to_string(),
            },
        );
        let tasks = self.build_download_tasks(&info, &downloaded_assets);
        let (raw_context, tasks) = self
            .plan_raw_bundles(app_config, tasks, &info, &cancel_flag)
            .await?;
        let discovered_bundles = info.bundles.len();
        let queued_downloads = tasks.len();
        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::DownloadsPlanned {
                total: queued_downloads,
            },
        );

        if tasks.is_empty() {
            tracing::info!(
                region = %self.region_name,
                discovered = discovered_bundles,
                "no new assets to download"
            );
            let raw_bundles = raw_context.finish_raw_bundles().await;
            crate::core::asset_index::publish_after_update(
                app_config,
                &self.region_name,
                &self.region,
                0,
                &cancel_flag,
            )
            .await?;
            raw_bundles?;
            return Ok(ExecutionSummary {
                discovered_bundles,
                queued_downloads: 0,
                completed_downloads: 0,
                failed_downloads: 0,
                updated_record_entries: 0,
                chart_hash_sync_performed: false,
            });
        }
        // `AssetBundleInfo` can contain tens of thousands of entries. The execution phase only
        // needs the compact task list and the discovered count, so release the larger manifest
        // before any bundle payloads enter memory.
        drop(info);

        let mut completed = 0usize;
        let mut updated_record_entries = 0usize;
        let mut failed = 0usize;
        let mut pending_save_count = 0usize;
        let batch_save_size = app_config.execution.batch_save_size;
        let concurrency = app_config.effective_concurrency();
        let download_concurrency = concurrency.download.max(1);
        let media_encode_concurrency = concurrency
            .audio_encode
            .max(concurrency.video_encode)
            .max(concurrency.media_encode)
            .max(1);
        let post_process_concurrency = if concurrency.post_process == 0 {
            media_encode_concurrency
        } else {
            concurrency.post_process
        }
        .max(1);
        let semaphore = std::sync::Arc::new(Semaphore::new(download_concurrency));
        let memory_limiter = BundleMemoryLimiter::from_config(app_config);
        let post_process_semaphore = std::sync::Arc::new(Semaphore::new(post_process_concurrency));
        let post_process_backlog_capacity =
            post_process_backlog_capacity(download_concurrency, post_process_concurrency);
        let post_process_backlog_semaphore =
            std::sync::Arc::new(Semaphore::new(post_process_backlog_capacity));
        let post_process_queued = std::sync::Arc::new(AtomicUsize::new(0));
        let post_process_active = std::sync::Arc::new(AtomicUsize::new(0));
        let mut joins = JoinSet::new();
        let mut post_process_joins = JoinSet::new();
        let export_path_registry = NativeSemanticExportPathRegistry::default();
        // Spawned tasks require an owned `'static` config. Share one deep clone rather than cloning
        // every region/filter/storage string once per bundle.
        let app_config_cloned = Arc::new(app_config.clone());
        let execution_context = Arc::new(self.clone());
        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::Phase {
                phase: JobPhase::DownloadingBundles,
                message: format!("downloading {queued_downloads} bundle(s)"),
            },
        );
        tracing::info!(
            region = %self.region_name,
            queued = queued_downloads,
            download_concurrency,
            audio_encode_concurrency = concurrency.audio_encode,
            video_encode_concurrency = concurrency.video_encode,
            post_process_concurrency,
            memory_limit_bytes = memory_limiter.limit_bytes(),
            "starting asset bundle processing"
        );

        let spawn_bundle_task = |joins: &mut JoinSet<_>, task: DownloadTask| {
            let ctx = if task.export_payloads {
                execution_context.clone()
            } else {
                raw_context.clone()
            };
            let semaphore = semaphore.clone();
            let memory_limiter = memory_limiter.clone();
            let post_process_backlog_semaphore = post_process_backlog_semaphore.clone();
            let app_config = app_config_cloned.clone();
            let progress = progress.clone();
            let cancel_flag = cancel_flag.clone();
            let export_path_registry = export_path_registry.clone();
            joins.spawn(async move {
                let download_slot_wait_started = Instant::now();
                let _permit = semaphore.acquire_owned().await.expect("semaphore closed");
                let download_slot_wait_ms = download_slot_wait_started.elapsed().as_millis();
                if cancel_flag
                    .as_ref()
                    .is_some_and(|flag| flag.load(Ordering::SeqCst))
                {
                    return (
                        task.bundle_path.clone(),
                        None,
                        Err(AssetExecutionError::Cancelled),
                    );
                }
                let memory_wait_started = Instant::now();
                let mut memory_permit =
                    memory_limiter.acquire(task.file_size.max(0) as usize).await;
                let memory_wait_ms = memory_wait_started.elapsed().as_millis();
                Self::send_progress(
                    &progress,
                    ExecutionProgressUpdate::BundleStarted {
                        bundle: task.bundle_path.clone(),
                    },
                );
                let bundle_path = task.bundle_path.clone();
                // Only a payload export enters the region's download record.
                let record_revision = task.export_payloads.then(|| task.revision.clone());
                let result = match ctx
                    .download_and_export_bundle_payloads(
                        &app_config,
                        &task,
                        &progress,
                        &export_path_registry,
                    )
                    .await
                {
                    Ok(None) => Ok(BundleWorkOutput::Completed),
                    Ok(Some(mut job)) if flat_pipeline_enabled() => {
                        // Flat mode: this worker finishes its own bundle instead of
                        // handing it to a second pool, so there is no queue between
                        // the stages and no backlog to bound. Parallelism is exactly
                        // the number of workers, which is what the Python front-end
                        // this is measured against does.
                        job._memory_permit = memory_permit.take();
                        match Self::finish_native_bundle_post_process(
                            &app_config,
                            &ctx.region_name,
                            &ctx.region,
                            &progress,
                            *Box::new(job),
                            0,
                        )
                        .await
                        {
                            Ok(()) => Ok(BundleWorkOutput::Completed),
                            Err(error) => Err(error),
                        }
                    }
                    Ok(Some(mut job)) => {
                        let backlog_wait_started = Instant::now();
                        let backlog_permit = post_process_backlog_semaphore
                            .acquire_owned()
                            .await
                            .expect("post-process backlog semaphore closed");
                        let backlog_wait_ms = backlog_wait_started.elapsed().as_millis();
                        job.backlog_wait_ms = backlog_wait_ms;
                        job._backlog_permit = Some(backlog_permit);
                        job._memory_permit = memory_permit.take();
                        Ok(BundleWorkOutput::NativePostProcess(Box::new(job)))
                    }
                    Err(error) => Err(error),
                };
                let mut phase_ms = HashMap::new();
                phase_ms.insert(
                    "scheduler.download_slot_wait".to_string(),
                    download_slot_wait_ms.min(u128::from(u64::MAX)) as u64,
                );
                phase_ms.insert(
                    "scheduler.memory_wait".to_string(),
                    memory_wait_ms.min(u128::from(u64::MAX)) as u64,
                );
                Self::send_progress(
                    &progress,
                    ExecutionProgressUpdate::SchedulerTelemetry {
                        bundle: Some(task.bundle_path.clone()),
                        phase_ms,
                    },
                );
                (bundle_path, record_revision, result)
            });
        };

        // Maintain a fixed refill window instead of creating one Tokio task per bundle up front.
        // The semaphore remains as a defensive invariant, while pending task metadata stays O(D)
        // where D is download concurrency rather than O(all discovered bundles).
        let mut remaining_tasks = tasks.into_iter();
        for task in remaining_tasks.by_ref().take(download_concurrency) {
            spawn_bundle_task(&mut joins, task);
        }

        while !joins.is_empty() || !post_process_joins.is_empty() {
            // If cancellation was requested, stop scheduling/awaiting more (expensive) post-process
            // work and fall through to persist the record before returning Cancelled, rather than
            // draining every already-queued bundle first.
            if self.ensure_not_cancelled(&cancel_flag).is_err() {
                break;
            }
            tokio::select! {
                Some(result) = joins.join_next(), if !joins.is_empty() => {
                    let completed_task = match result {
                        Ok(tuple) => Some(tuple),
                        Err(join_err) => {
                            // A download/export sub-task panicked or was aborted. Count it as a
                            // failed bundle instead of unwinding the orchestrator (which would
                            // leave the owning job wedged in Running forever).
                            failed += 1;
                            tracing::error!(
                                region = %self.region_name,
                                error = %join_err,
                                "bundle download/export task panicked or was aborted; counting as failed"
                            );
                            None
                        }
                    };
                    if let Some((bundle_path, record_revision, result)) = completed_task {
                      match result {
                       Ok(BundleWorkOutput::Completed) => {
                            self.record_completed_bundle(
                                &progress,
                                &record_path,
                                &mut downloaded_assets,
                                &mut completed,
                                &mut updated_record_entries,
                                &mut pending_save_count,
                                batch_save_size,
                                bundle_path,
                                record_revision,
                            )
                            .await;
                        }
                       Ok(BundleWorkOutput::NativePostProcess(job)) => {
                            let app_config = app_config_cloned.clone();
                            let region = self.region.clone();
                            let region_name = self.region_name.clone();
                            let progress = progress.clone();
                            let semaphore = post_process_semaphore.clone();
                            let post_process_queued = post_process_queued.clone();
                            let post_process_active = post_process_active.clone();
                            let queued = post_process_queued.fetch_add(1, Ordering::Relaxed) + 1;
                            Self::send_progress(
                                &progress,
                                ExecutionProgressUpdate::SchedulerTelemetry {
                                    bundle: Some(job.bundle_path.clone()),
                                    phase_ms: HashMap::from([
                                        (
                                            "scheduler.post_process_queued".to_string(),
                                            queued as u64,
                                        ),
                                        (
                                            "scheduler.post_process_backlog_capacity".to_string(),
                                            post_process_backlog_capacity as u64,
                                        ),
                                        (
                                            "scheduler.post_process_concurrency".to_string(),
                                            post_process_concurrency as u64,
                                        ),
                                    ]),
                                },
                            );
                            post_process_joins.spawn(async move {
                                let queue_started = Instant::now();
                                let _permit = semaphore.acquire_owned().await.expect("semaphore closed");
                                let queue_wait_ms = queue_started.elapsed().as_millis();
                                post_process_queued.fetch_sub(1, Ordering::Relaxed);
                                let active = post_process_active.fetch_add(1, Ordering::Relaxed) + 1;
                                let bundle_path = job.bundle_path.clone();
                                let bundle_hash = job.bundle_hash.clone();
                                let result = Self::finish_native_bundle_post_process(
                                    &app_config,
                                    &region_name,
                                    &region,
                                    &progress,
                                    *job,
                                    queue_wait_ms,
                                )
                                .await;
                                post_process_active.fetch_sub(1, Ordering::Relaxed);
                                Self::send_progress(
                                    &progress,
                                    ExecutionProgressUpdate::SchedulerTelemetry {
                                        bundle: Some(bundle_path.clone()),
                                        phase_ms: HashMap::from([
                                            (
                                                "scheduler.post_process_active_peak".to_string(),
                                                active as u64,
                                            ),
                                            (
                                                "scheduler.post_process_queue_wait".to_string(),
                                                queue_wait_ms.min(u128::from(u64::MAX)) as u64,
                                            ),
                                        ]),
                                    },
                                );
                                (bundle_path, Some(bundle_hash), result)
                            });
                        }
                       Err(AssetExecutionError::Cancelled) => {
                            // Stop scheduling further work but fall through to persist the record so
                            // already-completed bundles aren't re-downloaded on the next run.
                            break;
                        }
                       Err(err) => {
                            failed += 1;
                            Self::send_progress(
                                &progress,
                                ExecutionProgressUpdate::BundleFailed {
                                    bundle: bundle_path.clone(),
                                    error: err.to_string(),
                                },
                            );
                            tracing::warn!(
                                region = %self.region_name,
                                bundle = %bundle_path,
                                error = %err,
                                "bundle processing failed"
                            );
                        }
                      }
                    }
                    if let Some(task) = remaining_tasks.next() {
                        spawn_bundle_task(&mut joins, task);
                    }
                }
                Some(result) = post_process_joins.join_next(), if !post_process_joins.is_empty() => {
                    let (bundle_path, record_revision, result) = match result {
                        Ok(tuple) => tuple,
                        Err(join_err) => {
                            // Post-process sub-task panicked or was aborted: count as failed
                            // rather than re-panicking the orchestrator.
                            failed += 1;
                            tracing::error!(
                                region = %self.region_name,
                                error = %join_err,
                                "bundle post-process task panicked or was aborted; counting as failed"
                            );
                            continue;
                        }
                    };
                    match result {
                        Ok(()) => {
                            self.record_completed_bundle(
                                &progress,
                                &record_path,
                                &mut downloaded_assets,
                                &mut completed,
                                &mut updated_record_entries,
                                &mut pending_save_count,
                                batch_save_size,
                                bundle_path,
                                record_revision,
                            )
                            .await;
                        }
                        Err(AssetExecutionError::Cancelled) => {
                            // Stop scheduling further work but fall through to persist the record so
                            // already-completed bundles aren't re-downloaded on the next run.
                            break;
                        }
                        Err(err) => {
                            failed += 1;
                            Self::send_progress(
                                &progress,
                                ExecutionProgressUpdate::BundleFailed {
                                    bundle: bundle_path.clone(),
                                    error: err.to_string(),
                                },
                            );
                            tracing::warn!(
                                region = %self.region_name,
                                bundle = %bundle_path,
                                error = %err,
                                "bundle post-process failed"
                            );
                        }
                    }
                }
            }
        }

        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::Phase {
                phase: JobPhase::PersistingState,
                message: "saving downloaded asset record".to_string(),
            },
        );
        // Persist the record BEFORE honoring cancellation: every bundle that finished already ran
        // its export/upload side effects, so dropping them here would force a redundant re-run.
        // A raw export that cannot be published fails the job, but only after the payload
        // export has been recorded and followed up.
        let raw_bundles = raw_context.finish_raw_bundles().await;
        Self::save_download_record_on_blocking_thread(record_path.clone(), &mut downloaded_assets)
            .await?;
        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::RecordSaved {
                entries: downloaded_assets.len(),
            },
        );
        // Honor cancellation now that the record is durable (this skips the heavier chart sync).
        self.ensure_not_cancelled(&cancel_flag)?;
        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::Phase {
                phase: JobPhase::SyncingChartHashes,
                message: "syncing chart hashes".to_string(),
            },
        );
        let chart_hash_sync_performed = sync_chart_hashes(
            &app_config.git_sync.chart_hashes,
            &self.region_name,
            &downloaded_assets,
            app_config.server.proxy.as_deref(),
            &app_config.execution.retry,
            false,
        )?
        .is_some();
        Self::send_progress(
            &progress,
            ExecutionProgressUpdate::ChartHashSyncFinished {
                performed: chart_hash_sync_performed,
            },
        );

        crate::core::asset_index::publish_after_update(
            app_config,
            &self.region_name,
            &self.region,
            failed,
            &cancel_flag,
        )
        .await?;
        raw_bundles?;
        Ok(ExecutionSummary {
            discovered_bundles,
            queued_downloads,
            completed_downloads: completed,
            failed_downloads: failed,
            // Number of record entries actually added/updated this run (not the whole record size),
            // keeping the semantics consistent with the empty-task early-return path above.
            updated_record_entries,
            chart_hash_sync_performed,
        })
    }

    pub(super) fn ensure_not_cancelled(
        &self,
        cancel_flag: &Option<Arc<AtomicBool>>,
    ) -> Result<(), AssetExecutionError> {
        if cancel_flag
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
        {
            Err(AssetExecutionError::Cancelled)
        } else {
            Ok(())
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn record_completed_bundle(
        &self,
        progress: &Option<UnboundedSender<ExecutionProgressUpdate>>,
        record_path: &str,
        downloaded_assets: &mut DownloadRecord,
        completed: &mut usize,
        updated_record_entries: &mut usize,
        pending_save_count: &mut usize,
        batch_save_size: usize,
        bundle_path: String,
        record_revision: Option<String>,
    ) {
        *completed += 1;
        if let Some(revision) = record_revision {
            *updated_record_entries += 1;
            downloaded_assets.insert(bundle_path.clone(), revision);
        }
        *pending_save_count += 1;
        if progress.is_none() {
            tracing::info!(
                region = %self.region_name,
                bundle = %bundle_path,
                completed = *completed,
                "bundle completed"
            );
        }
        Self::send_progress(
            progress,
            ExecutionProgressUpdate::BundleCompleted {
                bundle: bundle_path,
            },
        );
        if batch_save_size > 0 && *pending_save_count >= batch_save_size {
            tracing::info!(
                region = %self.region_name,
                batch = *pending_save_count,
                "batch-flushing download record"
            );
            let save_result = match Self::save_download_record_on_blocking_thread(
                record_path.to_string(),
                downloaded_assets,
            )
            .await
            {
                Ok(()) => self.checkpoint_raw_bundles().await,
                Err(error) => Err(error),
            };
            match save_result {
                Ok(()) => Self::send_progress(
                    progress,
                    ExecutionProgressUpdate::RecordSaved {
                        entries: downloaded_assets.len(),
                    },
                ),
                Err(err) => tracing::warn!(
                    region = %self.region_name,
                    error = %err,
                    "mid-run batch save of download record failed; will retry at end"
                ),
            }
            *pending_save_count = 0;
        }
    }

    pub(super) async fn save_download_record_on_blocking_thread(
        record_path: String,
        downloaded_assets: &mut DownloadRecord,
    ) -> Result<(), AssetExecutionError> {
        let record = std::mem::take(downloaded_assets);
        let (record, result) = tokio::task::spawn_blocking(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                save_download_record(record_path, &record)
            }));
            (record, result)
        })
        .await
        .map_err(|source| AssetExecutionError::BlockingTask(source.to_string()))?;
        *downloaded_assets = record;
        result
            .map_err(|panic| AssetExecutionError::BlockingTask(blocking_panic_message(panic)))?
            .map_err(AssetExecutionError::from)
    }

    pub(super) async fn finish_native_bundle_post_process(
        app_config: &AppConfig,
        region_name: &str,
        region: &RegionConfig,
        progress: &Option<UnboundedSender<ExecutionProgressUpdate>>,
        job: NativeBundlePostProcessJob,
        queue_wait_ms: u128,
    ) -> Result<(), AssetExecutionError> {
        let options = pipeline_options(app_config, region);
        let post_process_summary = post_process_exported_files(
            &options,
            &job.payload_export.export_root,
            &job.payload_export.export_path,
            job.payload_export.native_scoped_post_process,
            &job.payload_export.native_written_files,
            job.payload_export.native_acb_sources,
        )
        .await?;

        let mut phase_ms = job.payload_export.unity_rs_export_phase_ms;
        phase_ms.extend(post_process_summary.post_process_phase_ms);

        let publishable_files = publishable_bundle_files(
            region.upload.enabled,
            &job.payload_export.export_path,
            job.payload_export.native_scoped_post_process,
            &job.payload_export.native_written_files,
            &post_process_summary.generated_files,
        )?;

        // Before the upload, which may delete the images.
        let web_started = Instant::now();
        if region.export.images.web.is_some() {
            let files = scoped_upload_files(
                &job.payload_export.native_written_files,
                &post_process_summary.generated_files,
            );
            Self::follow_with_web_images(app_config, region_name, region, progress, files).await?;
            phase_ms.insert(
                "post_process.web_images".to_string(),
                web_started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
            );
        }

        // Publishing is separate from converting, so an upload failure is
        // reported as an upload failure rather than as a broken export.
        if !publishable_files.is_empty() {
            let upload_started = Instant::now();
            let summary = upload_to_all_storages(
                &app_config.storage,
                region_name,
                &job.payload_export.export_root,
                &publishable_files,
                StorageUploadOptions {
                    selected_providers: &region.upload.providers,
                    public_read_include: &region.upload.public_read.include,
                    public_read_exclude: &region.upload.public_read.exclude,
                    remove_local: region.upload.remove_local_after_upload,
                    skip_unchanged: region.upload.skip_unchanged,
                    concurrency: app_config.effective_concurrency().upload,
                    retry: &app_config.execution.retry,
                },
            )
            .await?;
            Self::send_progress(progress, summary.into());
            phase_ms.insert(
                "post_process.upload".to_string(),
                upload_started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            );
        }
        let shared = SharedFiles::of(app_config, region_name, region);
        if let Some(shared) = shared.filter(SharedFiles::has_sources) {
            let share_started = Instant::now();
            let files = scoped_upload_files(
                &job.payload_export.native_written_files,
                &post_process_summary.generated_files,
            );
            // The job keeps the region until every sender is gone. Without one here,
            // a job that timed out would leave this running beside the next export.
            let running = progress.clone();
            let share = move || {
                shared.share_all(&files);
                drop(running);
            };
            tokio::task::spawn_blocking(share)
                .await
                .map_err(|source| AssetExecutionError::BlockingTask(source.to_string()))?;
            phase_ms.insert(
                "post_process.share".to_string(),
                share_started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            );
        }
        phase_ms.insert(
            "post_process.queue_wait".to_string(),
            queue_wait_ms.min(u128::from(u64::MAX)) as u64,
        );
        phase_ms.insert(
            "scheduler.post_process_backlog_wait".to_string(),
            job.backlog_wait_ms.min(u128::from(u64::MAX)) as u64,
        );
        phase_ms.insert(
            "scheduler.bundle_active_before_post_process".to_string(),
            job.export_started
                .elapsed()
                .as_millis()
                .min(u128::from(u64::MAX)) as u64,
        );
        if !phase_ms.is_empty() {
            Self::send_progress(
                progress,
                ExecutionProgressUpdate::BundleUnityRsExportPhases {
                    bundle: job.bundle_path.clone(),
                    phase_ms,
                },
            );
        }
        if !job.payload_export.unity_rs_skipped_object_reads.is_empty() {
            Self::send_progress(
                progress,
                ExecutionProgressUpdate::BundleUnityRsSkippedObjectReads {
                    bundle: job.bundle_path.clone(),
                    count: job.payload_export.unity_rs_skipped_object_reads.len(),
                },
            );
        }
        if !job.payload_export.unity_rs_object_read_plan.is_empty() {
            Self::send_progress(
                progress,
                ExecutionProgressUpdate::BundleUnityRsObjectReadPlan {
                    bundle: job.bundle_path.clone(),
                    plan: job.payload_export.unity_rs_object_read_plan,
                },
            );
        }
        Self::send_progress(
            progress,
            ExecutionProgressUpdate::BundleExported {
                bundle: job.bundle_path,
                elapsed_ms: job.export_started.elapsed().as_millis(),
            },
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    use axum::Router;
    use tempfile::tempdir;

    use crate::core::config::{
        AppConfig, RegionConfig, RegionPathsConfig, RegionProviderConfig, RegionRuntimeConfig,
    };
    use crate::core::download_records::DownloadRecord;
    use crate::core::errors::AssetExecutionError;
    use crate::core::models::{AssetUpdateMode, AssetUpdateRequest};
    use crate::core::pipeline::prepare_asset_run;

    use super::super::model::AssetExecutionContext;
    use super::super::runner::{post_process_backlog_capacity, publishable_bundle_files};
    use super::super::test_support::{
        encrypt_asset_info, text_asset_unity_fs_bundle, TEST_AES_IV_HEX, TEST_AES_KEY_HEX,
    };
    use sekai_asset_pipeline::{
        AssetBundleDetail, AssetBundleInfo, AssetCategory, ResolvedRelease,
    };

    #[tokio::test]
    async fn blocking_record_save_returns_the_original_record() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("downloaded_assets.json");
        let mut record = DownloadRecord::from([("bundle".to_string(), "hash".to_string())]);

        AssetExecutionContext::save_download_record_on_blocking_thread(
            path.to_string_lossy().into_owned(),
            &mut record,
        )
        .await
        .unwrap();

        assert_eq!(record.get("bundle").map(String::as_str), Some("hash"));
        assert_eq!(
            crate::core::download_records::load_download_record(&path).unwrap(),
            record
        );
    }

    #[tokio::test]
    async fn memory_limiter_and_completion_helpers_cover_edge_cases() {
        assert_eq!(super::bytes_to_units(0), 1);
        assert_eq!(super::bytes_to_units(1024 * 1024 + 1), 2);
        assert_eq!(
            super::blocking_panic_message(Box::new("borrowed")),
            "borrowed"
        );
        assert_eq!(
            super::blocking_panic_message(Box::new("owned".to_string())),
            "owned"
        );
        assert_eq!(
            super::blocking_panic_message(Box::new(7_u8)),
            "blocking task panicked"
        );

        let mut config = AppConfig::default();
        config.resources.memory.max_in_flight_bundle_bytes = 0;
        let disabled = super::BundleMemoryLimiter::from_config(&config);
        assert_eq!(disabled.limit_bytes(), 0);
        assert!(disabled.acquire(42).await.is_none());
        config.resources.memory.max_in_flight_bundle_bytes = 2 * 1024 * 1024;
        let enabled = super::BundleMemoryLimiter::from_config(&config);
        let permit = enabled.acquire(usize::MAX).await.unwrap();
        assert_eq!(permit.num_permits(), 2);
        drop(permit);

        let dir = tempdir().unwrap();
        let record_path = dir.path().join("record.json");
        let mut record = DownloadRecord::new();
        let mut completed = 0;
        let mut pending = 0;
        let (config, request) =
            execution_config(std::net::SocketAddr::from(([127, 0, 0, 1], 1)), dir.path());
        let context = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap();
        let mut updated = 0;
        context
            .record_completed_bundle(
                &None,
                &record_path.to_string_lossy(),
                &mut record,
                &mut completed,
                &mut updated,
                &mut pending,
                1,
                "start/test".to_string(),
                Some("revision".to_string()),
            )
            .await;
        assert_eq!((completed, updated, pending), (1, 1, 0));
        assert_eq!(
            record.get("start/test").map(String::as_str),
            Some("revision")
        );
        assert!(record_path.exists());
    }

    #[test]
    fn post_process_backlog_capacity_tracks_post_process_pressure() {
        assert_eq!(post_process_backlog_capacity(0, 0), 1);
        assert_eq!(post_process_backlog_capacity(8, 2), 4);
        assert_eq!(post_process_backlog_capacity(4, 12), 24);
    }

    #[test]
    fn application_upload_setting_controls_publishable_inventory() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("sample.json");
        std::fs::write(&file, b"{}").unwrap();

        assert_eq!(
            publishable_bundle_files(true, dir.path(), false, &[], &[]).unwrap(),
            vec![file]
        );
        assert!(publishable_bundle_files(false, dir.path(), false, &[], &[])
            .unwrap()
            .is_empty());
    }

    /// Serves an asset-info document and one bundle per name, so `execute` can
    /// be driven end to end without a network.
    fn serve(
        bundles: Vec<(&'static str, Vec<u8>)>,
    ) -> (
        std::net::SocketAddr,
        tokio::task::JoinHandle<()>,
        AssetBundleInfo,
    ) {
        use axum::routing::get;

        let info = AssetBundleInfo {
            version: Some("1".to_string()),
            os: Some("ios".to_string()),
            bundles: bundles
                .iter()
                .map(|(name, body)| {
                    (
                        (*name).to_string(),
                        AssetBundleDetail {
                            bundle_name: (*name).to_string(),
                            cache_file_name: name.replace('/', "_"),
                            cache_directory_name: "d".to_string(),
                            hash: format!("{name}-hash"),
                            category: AssetCategory::StartApp,
                            crc: 1,
                            file_size: i64::try_from(body.len()).unwrap(),
                            dependencies: Vec::new(),
                            paths: Vec::new(),
                            is_builtin: false,
                            is_relocate: None,
                            md5_hash: None,
                            download_path: None,
                        },
                    )
                })
                .collect(),
        };

        let encrypted = encrypt_asset_info(&info);
        let mut app = Router::new().route(
            "/info/production/abc/1/hash",
            get(move || {
                let encrypted = encrypted.clone();
                async move {
                    (
                        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
                        encrypted,
                    )
                }
            }),
        );
        for (name, body) in bundles {
            app = app.route(
                &format!("/bundle/{name}"),
                get(move || {
                    let body = body.clone();
                    async move {
                        (
                            [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
                            axum::body::Body::from(body),
                        )
                    }
                }),
            );
        }

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            axum::serve(listener, app).await.unwrap();
        });
        (addr, handle, info)
    }

    fn execution_config(
        addr: std::net::SocketAddr,
        temp: &std::path::Path,
    ) -> (AppConfig, AssetUpdateRequest) {
        let mut profile_hashes = BTreeMap::new();
        profile_hashes.insert("production".to_string(), "abc".to_string());
        let region = RegionConfig {
            enabled: true,
            provider: RegionProviderConfig::ColorfulPalette {
                asset_info_url_template: format!(
                    "http://{addr}/info/{{env}}/{{hash}}/{{asset_version}}/{{asset_hash}}"
                ),
                asset_bundle_url_template: format!("http://{addr}/bundle/{{bundle_path}}"),
                profile: "production".to_string(),
                profile_hashes,
                required_cookies: false,
                cookie_bootstrap_url: None,
            },
            crypto: crate::core::config::CryptoConfig {
                aes_key_hex: Some(TEST_AES_KEY_HEX.to_string()),
                aes_iv_hex: Some(TEST_AES_IV_HEX.to_string()),
            },
            runtime: RegionRuntimeConfig {
                unity_version: "2022.3.21f1".to_string(),
            },
            paths: RegionPathsConfig {
                asset_save_dir: Some(temp.join("exports").to_string_lossy().into_owned()),
                downloaded_asset_record_file: Some(
                    temp.join("record.json").to_string_lossy().into_owned(),
                ),
            },
            filters: crate::core::config::RegionFiltersConfig {
                start_app: vec!["^start/".to_string()],
                on_demand: Vec::new(),
                other: Vec::new(),
                skip: Vec::new(),
                priority: vec!["^start/".to_string()],
            },
            ..RegionConfig::default()
        };
        let mut regions = BTreeMap::new();
        regions.insert("jp".to_string(), region);
        (
            AppConfig {
                regions,
                ..AppConfig::default()
            },
            AssetUpdateRequest {
                region: "jp".to_string(),
                asset_version: Some("1".to_string()),
                asset_hash: Some("hash".to_string()),
                dry_run: false,
                mode: AssetUpdateMode::Update,
            },
        )
    }

    /// Every queued bundle must be accounted for exactly once. Unrecognized
    /// payloads fail export and stay out of the download record so a later run
    /// can fetch them again; one bad bundle still must not deadlock the job.
    #[tokio::test]
    async fn every_queued_bundle_is_accounted_for_exactly_once() {
        let temp = tempdir().unwrap();
        // Deobfuscation strips this header; what is left is not a Unity bundle.
        let garbage = |tag: u8| vec![0x20, 0x00, 0x00, 0x00, b'N', b'O', b'P', b'E', tag];
        let (addr, server, _info) = serve(vec![
            ("start/a", garbage(1)),
            ("start/b", garbage(2)),
            ("start/c", garbage(3)),
        ]);
        let (config, request) = execution_config(addr, temp.path());

        let executor = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap();
        let summary = executor.execute(&config, None, None).await.unwrap();

        assert_eq!(summary.queued_downloads, 3);
        assert_eq!(
            summary.completed_downloads + summary.failed_downloads,
            3,
            "every queued bundle must be accounted for exactly once"
        );
        assert_eq!(
            (summary.completed_downloads, summary.failed_downloads),
            (0, 3),
            "unrecognized bundle payloads must fail instead of looking complete"
        );

        let record =
            crate::core::download_records::load_download_record(temp.path().join("record.json"))
                .unwrap();
        assert_eq!(
            record.len(),
            0,
            "failed bundles must remain eligible for a later refetch"
        );
        server.abort();
    }

    #[tokio::test]
    async fn valid_unity_bundle_runs_the_complete_download_export_and_record_flow() {
        let temp = tempdir().unwrap();
        let bundle = text_asset_unity_fs_bundle("hello", b"pipeline coverage");
        let (addr, server, _info) = serve(vec![("start/text", bundle)]);
        let (config, request) = execution_config(addr, temp.path());

        let executor = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap();
        let summary = executor.execute(&config, None, None).await.unwrap();

        assert_eq!(
            (summary.queued_downloads, summary.completed_downloads),
            (1, 1)
        );
        assert_eq!(summary.failed_downloads, 0);
        let record =
            crate::core::download_records::load_download_record(temp.path().join("record.json"))
                .unwrap();
        assert_eq!(
            record.get("start/text").map(String::as_str),
            Some("start/text-hash")
        );
        assert!(temp.path().join("exports").exists());
        server.abort();
    }

    /// Two regions keep one copy of a file that is the same in both, until one
    /// of them exports it anew.
    #[tokio::test]
    async fn an_exported_file_is_shared_until_a_region_changes_it() {
        use std::os::unix::fs::MetadataExt;

        let temp = tempdir().unwrap();
        let export = async |region: &str, run: &str, text: &[u8]| {
            let bundle = text_asset_unity_fs_bundle("hello", text);
            let (addr, server, _info) = serve(vec![("start/text", bundle)]);
            let (mut config, mut request) = execution_config(addr, temp.path());
            let jp = config.regions["jp"].clone();
            let mut tw = jp.clone();
            let path = |name: String| Some(temp.path().join(name).to_string_lossy().into_owned());
            tw.paths.asset_save_dir = path("tw".to_string());
            tw.export.share_with = vec!["jp".to_string()];
            config.regions.insert("tw".to_string(), tw);
            let region_config = config.regions.get_mut(region).unwrap();
            region_config.paths.downloaded_asset_record_file = path(format!("{region}{run}.json"));
            request.region = region.to_string();
            let prepared = prepare_asset_run(&config, &request).unwrap();
            let executor = AssetExecutionContext::new(&config, &prepared, &request).unwrap();
            let summary = executor.execute(&config, None, None).await.unwrap();
            assert_eq!(summary.completed_downloads, 1);
            server.abort();
        };
        let exported = |region: &str| {
            let dir = temp.path().join(region);
            let files = sekai_asset_pipeline::scan_all_files(&dir).unwrap();
            let mut files = files.into_iter().filter(|path| {
                !path
                    .file_name()
                    .unwrap()
                    .as_encoded_bytes()
                    .starts_with(b".")
            });
            let file = files.next().unwrap();
            assert!(files.next().is_none());
            let inode = std::fs::metadata(&file).unwrap().ino();
            (std::fs::read(&file).unwrap(), inode)
        };

        export("jp", "1", b"the same text").await;
        export("tw", "1", b"the same text").await;
        let shared = exported("exports");
        assert_eq!(shared.0, b"the same text");
        assert_eq!(exported("tw"), shared);
        export("jp", "2", b"the same text").await;
        assert_eq!(exported("exports"), shared, "nothing new keeps the link");

        export("jp", "3", b"another text").await;
        assert_eq!(exported("exports").0, b"another text");
        assert_eq!(exported("tw"), shared, "the other region keeps its file");
    }

    /// The raw export reaches bundles the region's filters leave out, keeps
    /// them out of the region's record, and downloads each revision once.
    #[tokio::test]
    async fn raw_bundles_outside_the_filters_are_exported_once() {
        let temp = tempdir().unwrap();
        let bundle = text_asset_unity_fs_bundle("hello", b"raw");
        let (addr, server, _info) = serve(vec![
            ("start/text", bundle.clone()),
            ("live_pv/model/a", bundle.clone()),
        ]);
        let (mut config, mut request) = execution_config(addr, temp.path());
        config.regions.get_mut("jp").unwrap().export.raw_bundles =
            Some(crate::core::config::RawBundleExportConfig {
                include: vec!["^live_pv/".to_string()],
                ..Default::default()
            });
        let executor = |request: &AssetUpdateRequest| {
            AssetExecutionContext::new(
                &config,
                &prepare_asset_run(&config, request).unwrap(),
                request,
            )
            .unwrap()
        };

        let first = executor(&request)
            .execute(&config, None, None)
            .await
            .unwrap();
        assert_eq!((first.completed_downloads, first.failed_downloads), (2, 0));
        assert_eq!(first.updated_record_entries, 1);
        let raw = temp
            .path()
            .join("exports/AssetBundles/live_pv/model/a.bundle");
        assert_eq!(std::fs::read(&raw).unwrap(), bundle);
        let load = |name: &str| {
            crate::core::download_records::load_download_record(temp.path().join(name)).unwrap()
        };
        assert!(load("record.json").keys().eq(["start/text"]));
        let raw_ledger =
            std::fs::read_to_string(temp.path().join("record.raw_bundles.json")).unwrap();
        assert!(raw_ledger.contains("live_pv/model/a") && !raw_ledger.contains("start/text"));

        let again = executor(&request)
            .execute(&config, None, None)
            .await
            .unwrap();
        assert_eq!(again.queued_downloads, 0);

        // Without a bundle cache a prefetch is the raw export alone.
        request.mode = AssetUpdateMode::PrefetchRawBundles;
        let current = executor(&request)
            .prefetch_asset_bundles(&config, None, None)
            .await
            .unwrap();
        assert_eq!(current.queued_downloads, 0);
        std::fs::remove_file(&raw).unwrap();
        config.execution.batch_save_size = 1;
        let restored = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap()
        .prefetch_asset_bundles(&config, None, None)
        .await
        .unwrap();
        assert_eq!(restored.completed_downloads, 1);
        assert_eq!(std::fs::read(&raw).unwrap(), bundle);
        server.abort();
    }

    #[tokio::test]
    async fn provider_adapter_validates_release_profile_crypto_and_cookie_modes() {
        let temp = tempdir().unwrap();
        let (addr, server, _info) = serve(vec![("start/a", vec![1])]);
        let (mut config, request) = execution_config(addr, temp.path());
        let prepared = prepare_asset_run(&config, &request).unwrap();
        let mut context = AssetExecutionContext::new(&config, &prepared, &request).unwrap();
        assert!(!context.requires_cookies());
        context.fetch_runtime_cookies_if_required().await.unwrap();
        let task = super::super::model::DownloadTask {
            priority: 0,
            export_payloads: true,
            raw_content: None,
            bundle: sekai_asset_pipeline::ResolvedBundle {
                bundle_path: "start/a".to_string(),
                download_path: "start/a".to_string(),
                revision: "hash".to_string(),
                category: AssetCategory::StartApp,
                file_size: 1,
            },
        };
        context.resolved_release = None;
        assert!(context.bundle_request(&task).is_err());
        context.resolved_release = Some(ResolvedRelease {
            asset_version: "1".to_string(),
            asset_hash: "hash".to_string(),
        });
        assert_eq!(
            context.bundle_request(&task).unwrap().bundle.bundle_path,
            "start/a"
        );

        let region = config.regions.get_mut("jp").unwrap();
        if let RegionProviderConfig::ColorfulPalette {
            required_cookies,
            profile_hashes,
            ..
        } = &mut region.provider
        {
            *required_cookies = true;
            profile_hashes.clear();
        }
        let prepared = prepare_asset_run(&config, &request).unwrap();
        let mut missing_profile = AssetExecutionContext::new(&config, &prepared, &request).unwrap();
        assert!(missing_profile.requires_cookies());
        missing_profile
            .fetch_runtime_cookies_if_required()
            .await
            .unwrap();
        assert!(matches!(
            missing_profile.fetch_asset_bundle_info().await,
            Err(AssetExecutionError::MissingProfileHash { .. })
        ));

        if let RegionProviderConfig::ColorfulPalette { profile_hashes, .. } =
            &mut config.regions.get_mut("jp").unwrap().provider
        {
            profile_hashes.insert("production".to_string(), "abc".to_string());
        }
        let missing_release_request = AssetUpdateRequest {
            asset_version: None,
            asset_hash: None,
            ..request.clone()
        };
        let prepared = prepare_asset_run(&config, &missing_release_request).unwrap();
        let mut missing_release =
            AssetExecutionContext::new(&config, &prepared, &missing_release_request).unwrap();
        assert!(matches!(
            missing_release.fetch_asset_bundle_info().await,
            Err(AssetExecutionError::MissingAssetVersionOrHash { .. })
        ));

        config.regions.get_mut("jp").unwrap().crypto.aes_key_hex = None;
        let prepared = prepare_asset_run(&config, &request).unwrap();
        let mut missing_crypto = AssetExecutionContext::new(&config, &prepared, &request).unwrap();
        assert!(matches!(
            missing_crypto.fetch_asset_bundle_info().await,
            Err(AssetExecutionError::MissingCryptoConfig { .. })
        ));
        server.abort();
    }

    /// A run cancelled before it starts reports cancellation rather than
    /// quietly succeeding with nothing done.
    #[tokio::test]
    async fn a_cancelled_run_stops_instead_of_reporting_success() {
        let temp = tempdir().unwrap();
        let (addr, server, _info) = serve(vec![("start/a", vec![0x20, 0, 0, 0, b'X'])]);
        let (config, request) = execution_config(addr, temp.path());

        let executor = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap();
        let cancelled = Arc::new(AtomicBool::new(true));
        let error = executor
            .execute(&config, None, Some(cancelled))
            .await
            .unwrap_err();

        assert!(
            error.to_string().to_lowercase().contains("cancel"),
            "{error}"
        );
        server.abort();
    }

    /// Nothing to download is a successful run with an empty summary, not an
    /// error -- the scheduler calls this on every region, most of which have no
    /// new assets most of the time.
    #[tokio::test]
    async fn a_run_with_no_matching_bundles_succeeds_empty() {
        let temp = tempdir().unwrap();
        let (addr, server, _info) = serve(vec![("other/a", vec![0x20, 0, 0, 0, b'X'])]);
        let (config, request) = execution_config(addr, temp.path());

        let executor = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap();
        let summary = executor.execute(&config, None, None).await.unwrap();

        assert_eq!(summary.queued_downloads, 0);
        assert_eq!(summary.completed_downloads, 0);
        assert_eq!(summary.failed_downloads, 0);
        assert_eq!(summary.discovered_bundles, 1);
        server.abort();
    }
}
