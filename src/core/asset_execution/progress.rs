//! Progress updates emitted while a job runs.

use std::collections::HashMap;

use tokio::sync::mpsc::UnboundedSender;

use super::model::AssetExecutionContext;
use crate::core::models::JobPhase;
use crate::core::storage::UploadSummary;
use sekai_asset_pipeline::NativeObjectReadPlanStats;

#[derive(Debug, Clone)]
pub enum ExecutionProgressUpdate {
    Phase {
        phase: JobPhase,
        message: String,
    },
    DownloadsPlanned {
        total: usize,
    },
    BundleStarted {
        bundle: String,
    },
    BundleDownloaded {
        bundle: String,
        bytes: usize,
        elapsed_ms: u128,
    },
    BundleExported {
        bundle: String,
        elapsed_ms: u128,
    },
    BundleUnityRsExportPhases {
        bundle: String,
        phase_ms: HashMap<String, u64>,
    },
    BundleUnityRsSkippedObjectReads {
        bundle: String,
        count: usize,
    },
    BundleUnityRsObjectReadPlan {
        bundle: String,
        plan: NativeObjectReadPlanStats,
    },
    SchedulerTelemetry {
        bundle: Option<String>,
        phase_ms: HashMap<String, u64>,
    },
    /// Files of a bundle that reached the storage, once per provider.
    FilesUploaded {
        uploaded: usize,
        unchanged: usize,
    },
    BundleCompleted {
        bundle: String,
    },
    BundleFailed {
        bundle: String,
        error: String,
    },
    RecordSaved {
        entries: usize,
    },
    ChartHashSyncFinished {
        performed: bool,
    },
}

impl From<UploadSummary> for ExecutionProgressUpdate {
    fn from(summary: UploadSummary) -> Self {
        Self::FilesUploaded {
            uploaded: summary.uploaded,
            unchanged: summary.unchanged,
        }
    }
}

impl AssetExecutionContext {
    pub(super) fn send_progress(
        sender: &Option<UnboundedSender<ExecutionProgressUpdate>>,
        update: ExecutionProgressUpdate,
    ) {
        if let Some(sender) = sender {
            let _ = sender.send(update);
        }
    }
}
