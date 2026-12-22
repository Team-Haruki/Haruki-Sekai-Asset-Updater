//! The types the execution path moves around.

use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::OwnedSemaphorePermit;

use super::raw_bundles::RawBundleLedger;
use crate::core::config::{GamePlatform, RegionConfig};
use crate::core::models::AssetUpdateRequest;
use sekai_asset_pipeline::{ResolvedBundle, ResolvedRelease, UnityAssetBundlePayloadExport};

#[cfg(test)]
impl BundleFetchSource {
    pub(super) const fn as_str(&self) -> &'static str {
        match self {
            Self::CacheHit => "cache_hit",
            Self::CacheMiss => "cache_miss",
            Self::Network => "network",
        }
    }
}

#[derive(Debug)]
pub(super) enum BundleFetchSource {
    CacheHit,
    CacheMiss,
    Network,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BundleCacheEntryStatus {
    Current,
    Stale,
    Missing,
}

#[derive(Debug)]
pub(super) struct BundleFetch {
    /// Deobfuscated file ready to pass directly to unity-rs.
    pub(super) path: PathBuf,
    pub(super) decoded_bytes: u64,
    /// The provider's `ETag`; a cache hit has none.
    pub(super) etag: Option<String>,
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) source: BundleFetchSource,
    /// Keeps network-only downloads alive until the application has copied or
    /// processed them. Persistent cache hits do not need an owner.
    pub(super) _temporary_directory: Option<tempfile::TempDir>,
}

pub(super) enum BundleWorkOutput {
    Completed,
    NativePostProcess(Box<NativeBundlePostProcessJob>),
}

pub(super) struct NativeBundlePostProcessJob {
    pub(super) bundle_path: String,
    pub(super) bundle_hash: String,
    pub(super) export_started: Instant,
    pub(super) payload_export: UnityAssetBundlePayloadExport,
    pub(super) backlog_wait_ms: u128,
    pub(super) _backlog_permit: Option<OwnedSemaphorePermit>,
    pub(super) _memory_permit: Option<OwnedSemaphorePermit>,
}

#[derive(Debug, Clone)]
pub struct AssetExecutionContext {
    pub(super) client: sekai_asset_client::SekaiAssetClient,
    pub(super) region_name: String,
    pub(super) region: RegionConfig,
    /// Whose bundles `client` downloads.
    pub(super) platform: GamePlatform,
    pub(super) request: AssetUpdateRequest,
    pub(super) resolved_release: Option<ResolvedRelease>,
    /// Resolved when the run was prepared, so execution cannot disagree with
    /// the plan the caller was shown.
    pub(super) download_record_file: String,
    /// Set when a run starts and the region exports raw bundles.
    pub(super) raw_bundle_ledger: Option<Arc<RawBundleLedger>>,
    /// The catalogue as the provider sent it, kept only if it will be published.
    pub(super) raw_catalog: Option<Arc<Vec<u8>>>,
}

#[derive(Debug, Clone)]
pub(crate) struct DownloadTask {
    pub(crate) bundle: ResolvedBundle,
    pub(crate) priority: usize,
    /// Export the bundle's payloads and enter it in the region's download record.
    pub(crate) export_payloads: bool,
    /// Set to copy the bundle into the raw-bundle tree: what its catalogue row
    /// says the content is, for the raw ledger.
    pub(crate) raw_content: Option<String>,
}

impl Deref for DownloadTask {
    type Target = ResolvedBundle;

    fn deref(&self) -> &Self::Target {
        &self.bundle
    }
}
