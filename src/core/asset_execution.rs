//! Running an asset update: planning, downloading, exporting, recording.
//!
//! This file is the application module entry point; the submodules below hold the implementation.
//! Every external path -- `crate::core::asset_execution::Thing` -- is
//! unchanged.

mod cache;
mod download;
mod model;
mod planning;
mod progress;
mod provider;
mod raw_bundles;
mod runner;
mod shared_files;
#[cfg(test)]
mod test_support;
mod web_images;

pub use model::AssetExecutionContext;
pub use planning::should_download_bundle;
pub use progress::ExecutionProgressUpdate;
pub use provider::fetch_live_asset_bundle_info;
