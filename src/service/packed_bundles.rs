//! Compresses new costume bundles in the background.
//!
//! It is not part of an asset job: the bundles of a new version are published
//! right away, and their brotli copies follow (see `core::packed_bundles`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::Serialize;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::core::config::AppConfig;
use crate::core::download_records::load_record;
use crate::core::packed_bundles::{pack, plan, Finished, PACKED_DIR};
use crate::core::published_files::{update_current, PublishedCatalog};

/// The `/healthz` summary, for alerting.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BundlePackerHealth {
    pub consecutive_failures: u32,
    pub last_success_at: Option<DateTime<Utc>>,
    /// Bundles still to be compressed in the current run.
    pub pending: usize,
}

#[derive(Clone)]
pub struct BundlePacker {
    config: Arc<AppConfig>,
    health: Arc<Mutex<BundlePackerHealth>>,
    /// What each region had published when all its copies were last complete.
    done: Arc<Mutex<BTreeMap<String, PublishedCatalog>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl BundlePacker {
    pub fn new(config: Arc<AppConfig>) -> Self {
        Self {
            config,
            health: Arc::default(),
            done: Arc::default(),
        }
    }

    pub fn health(&self) -> Option<BundlePackerHealth> {
        let is_enabled = self.config.packed_bundles.enabled;
        is_enabled.then(|| lock(&self.health).clone())
    }

    /// Starts the poller when `packed_bundles.enabled`.
    pub fn spawn_poller(&self) -> Option<JoinHandle<()>> {
        let settings = &self.config.packed_bundles;
        if !settings.enabled {
            return None;
        }
        let packer = self.clone();
        let interval = Duration::from_secs(settings.interval_secs.max(1));
        info!(
            interval_secs = interval.as_secs(),
            concurrency = settings.concurrency,
            "bundle packer enabled"
        );
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                packer.poll_once().await;
            }
        }))
    }

    /// Makes the missing copies if a region has published something since the
    /// last complete run.
    pub async fn poll_once(&self) {
        let result = self.pack_regions().await;
        let mut health = lock(&self.health);
        health.pending = 0;
        match result {
            Ok(()) => {
                health.consecutive_failures = 0;
                health.last_success_at = Some(Utc::now());
            }
            Err(error) => {
                health.consecutive_failures += 1;
                warn!(error = %error, "bundles could not be packed");
            }
        }
    }

    async fn pack_regions(&self) -> Result<(), String> {
        let mut regions = Vec::new();
        for (name, region) in self.config.costume_catalog_regions() {
            let raw_bundles = region.export.raw_bundles.as_ref();
            let dir = raw_bundles.and_then(|raw_bundles| raw_bundles.catalog_dir.as_ref());
            let Some(dir) = dir.map(PathBuf::from) else {
                continue;
            };
            let current: PublishedCatalog =
                load_record(&dir.join("current.json")).map_err(|error| error.to_string())?;
            regions.push((name, region, dir, current));
        }
        // A region links the copies of the ones it shares bundles with.
        regions.sort_by_key(|(_, region, _, _)| {
            let raw_bundles = region.export.raw_bundles.as_ref();
            raw_bundles.map_or(0, |raw_bundles| raw_bundles.share_with.len())
        });
        let is_done = |name: &str, current: &PublishedCatalog| {
            lock(&self.done).get(name).is_some_and(|done| {
                (&done.costume_catalog, &done.finished_at)
                    == (&current.costume_catalog, &current.finished_at)
            })
        };
        if regions.iter().all(|(name, _, _, now)| is_done(name, now)) {
            return Ok(());
        }

        let mut finished = Finished::default();
        for (name, region, dir, current) in regions {
            let started = Instant::now();
            let (region_name, region, folder) = (name.to_string(), region.clone(), dir.clone());
            let planned = tokio::task::spawn_blocking(move || {
                let due = plan(&region_name, &region, &folder, &mut finished);
                due.map(|due| (due, finished))
            });
            let planned = planned.await.map_err(|error| error.to_string())?;
            let (due, found) = planned.map_err(|error| format!("{name}: {error}"))?;
            finished = found;

            let count = due.len();
            lock(&self.health).pending = count;
            // One task per bundle, so that a shutdown waits for a few at most.
            let mut tasks = futures_util::stream::iter(due)
                .map(|copy| tokio::task::spawn_blocking(move || pack(&copy).map(|()| copy)))
                .buffer_unordered(self.config.packed_bundles.concurrency.max(1));
            let mut failure = None;
            while let Some(result) = tasks.next().await {
                match result.map_err(|error| error.to_string()) {
                    Ok(Ok(copy)) => finished.add(&copy),
                    Ok(Err(error)) => failure = Some(error.to_string()),
                    Err(error) => failure = Some(error),
                }
                lock(&self.health).pending -= 1;
            }
            if let Some(error) = failure {
                return Err(format!("{name}: {error}"));
            }
            if count > 0 {
                info!(
                    region = %name,
                    bundles = count,
                    elapsed_secs = started.elapsed().as_secs(),
                    "packed costume bundles"
                );
            }
            if current.costume_catalog.is_some() {
                update_current(&dir, |current| {
                    current.packed_bundles = Some(PACKED_DIR.to_string());
                })
                .map_err(|error| error.to_string())?;
                lock(&self.done).insert(name.to_string(), current);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tempfile::tempdir;

    use crate::core::config::{RawBundleExportConfig, RegionConfig};
    use crate::core::published_files::publish_file;

    #[tokio::test]
    async fn copies_are_announced_once_they_are_there() {
        let dir = tempdir().unwrap();
        let path = |path: &str| dir.path().join(path);
        let mut config = AppConfig::default();
        config.packed_bundles.enabled = true;
        let mut region = RegionConfig {
            enabled: true,
            ..Default::default()
        };
        region.export.raw_bundles = Some(RawBundleExportConfig {
            output_dir: Some(path("bundles").to_string_lossy().into_owned()),
            catalog_dir: Some(dir.path().to_string_lossy().into_owned()),
            costume_catalog: vec!["^face/".to_string()],
            ..Default::default()
        });
        config.regions.insert("jp".to_string(), region);
        assert!(config.costume_catalog_regions().count() == 1);
        let packer = BundlePacker::new(Arc::new(config));
        let packed = || {
            let current: PublishedCatalog = load_record(&path("current.json")).unwrap();
            current.packed_bundles
        };

        packer.poll_once().await;
        assert_eq!(packer.health().unwrap().consecutive_failures, 0);
        assert!(!path("current.json").exists(), "nothing is published yet");

        let publish = |finished_at: &str| {
            let row = BTreeMap::from([("crc", 1), ("fileSize", 7)]);
            let rows = BTreeMap::from([("bundles", BTreeMap::from([("face/a", row)]))]);
            let bytes = rmp_serde::to_vec_named(&rows).unwrap();
            publish_file(&path("catalogs/1.costume.msgpack"), &bytes).unwrap();
            update_current(dir.path(), |current| {
                current.costume_catalog = Some("catalogs/1.costume.msgpack".to_string());
                current.finished_at = finished_at.to_string();
            })
            .unwrap();
        };
        let copy = path("packed/face/a-1-7.bundle.br");
        std::fs::create_dir_all(path("bundles/face")).unwrap();
        std::fs::write(path("bundles/face/a.bundle"), b"content").unwrap();
        // In the way of the copy's directory.
        std::fs::create_dir(path("packed")).unwrap();
        std::fs::write(path("packed/face"), b"").unwrap();
        publish("1");
        packer.poll_once().await;
        assert_eq!(packer.health().unwrap().consecutive_failures, 1);
        assert_eq!(packed(), None);

        std::fs::remove_file(path("packed/face")).unwrap();
        packer.poll_once().await;
        let health = packer.health().unwrap();
        assert_eq!((health.consecutive_failures, health.pending), (0, 0));
        assert!(health.last_success_at.is_some() && copy.exists());
        assert_eq!(packed().as_deref(), Some("packed/"));

        // Looked for again only after the next job.
        std::fs::remove_file(&copy).unwrap();
        packer.poll_once().await;
        assert!(!copy.exists());
        publish("2");
        packer.poll_once().await;
        assert!(copy.exists());

        let disabled = BundlePacker::new(Arc::new(AppConfig::default()));
        assert!(disabled.health().is_none() && disabled.spawn_poller().is_none());
        packer.spawn_poller().unwrap().abort();
    }
}
