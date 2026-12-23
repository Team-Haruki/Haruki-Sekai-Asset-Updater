//! Reusable primitives for resolving and processing individual Sekai bundles.
//!
//! Application concerns such as HTTP routing, job state, batch scheduling,
//! download records, publishing, and Git synchronization deliberately stay in
//! the consuming application.

mod acb_sequence;
mod bundle;
mod cleanup;
mod codec;
mod crypto;
mod error;
mod export;
mod manifest;
mod media;
mod options;
mod output;
mod path;
mod process;
mod provider;
mod retry;
mod unity_fs;

#[cfg(test)]
mod test_support;

pub use acb_sequence::{export_acb_block_sequences, export_acb_block_sequences_mp3};
pub use bundle::{Artifact, ArtifactManifest, BundleRequest, BundleResult, ResolvedBundle};
pub use cleanup::{remove_file_if_exists, remove_file_with_retries};
pub use codec::{
    codec_summary, decode_hca_bytes_to_wav, decode_hca_bytes_to_wav_bytes, decode_hca_to_wav,
    export_acb, export_acb_unique_to_memory, export_usm, export_usm_reader_to_memory,
    export_usm_to_memory, file_has_usm_magic, has_usm_magic, read_usm_metadata, CodecSummary,
    CODEC_BACKEND,
};
pub use crypto::{
    decode_asset_bundle_info, decrypt_asset_bundle_info, decrypt_asset_bundle_info_bytes,
    deobfuscate, deobfuscate_owned,
};
pub use error::{CodecError, ExportPipelineError, PipelineError};
pub use export::{
    encode_png, export_unity_asset_bundle_payloads,
    export_unity_asset_bundle_payloads_with_registry, extract_unity_asset_bundle,
    flat_pipeline_enabled, get_export_group, post_process_exported_files, scan_all_files,
    scoped_upload_files, write_web_image, NativeInMemoryMediaSource, NativeObjectReadPlanStats,
    NativeObjectTypeReadStats, NativeSemanticExportPathRegistry, NativeSkippedObjectRead,
    PostProcessSummary, UnityAssetBundlePayloadExport,
};
pub use manifest::{asset_category_name, AssetBundleDetail, AssetBundleInfo, AssetCategory};
pub use media::{
    convert_hca_bytes_to_flac_with_backend, convert_hca_bytes_to_mp3_with_backend,
    convert_m2v_bytes_to_mp4_with_backend, convert_m2v_to_mp4_with_backend,
    convert_usm_to_mp4_with_backend, convert_wav_bytes_to_flac_with_backend,
    convert_wav_bytes_to_mp3_with_backend, convert_wav_to_flac_with_backend,
    convert_wav_to_mp3_with_backend, FrameRate,
};
pub use options::{
    AcbExportOptions, AssetStudioOptions, AudioExportOptions, AudioFormat, BackendsOptions,
    ConcurrencyOptions, CpuResourceOptions, CpuThrottleOptions, ExecutionOptions, HcaExportOptions,
    ImageEncodingOptions, ImageExportOptions, ImageFormat, ImageRule, MediaBackend, MediaOptions,
    MemoryResourceOptions, PipelineOptions, PipelineRegionOptions, PngCompression,
    RegionExportOptions, RegionRuntimeOptions, ResourceOptions, RetryOptions, UsmExportOptions,
    VideoExportOptions, VideoFormat, WebpEncoding,
};
pub use output::{files_are_identical, hash_file, write_output_file, PendingFile};
pub use path::{raw_bundle_output_path, validate_relative_bundle_path};
pub use process::process_bundle;
pub use provider::{ProviderKind, ResolvedRelease};
pub use retry::{retry_async, retry_sync, RetryPolicy};
pub use unity_fs::{unpack_unity_fs, UnityFsError};
