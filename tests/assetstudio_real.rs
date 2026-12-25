use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use haruki_sekai_asset_updater::core::config::{
    pipeline_options, AppConfig, ChartHashConfig, GitSyncConfig, RegionConfig, RegionExportConfig,
    RegionPathsConfig, RegionProviderConfig, RegionRuntimeConfig, RegionUploadConfig, RetryConfig,
    StorageConfig,
};
use sekai_asset_pipeline::extract_unity_asset_bundle;
use tempfile::tempdir;

fn required_env(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.trim().is_empty())
}

fn parse_bool_env(name: &str, default: bool) -> bool {
    required_env(name)
        .map(|value| matches!(value.as_str(), "1" | "true" | "TRUE" | "yes" | "YES"))
        .unwrap_or(default)
}

/// Opt-in: point `ASSET_STUDIO_BUNDLE_PATH` at a real bundle to run it. The
/// engine is linked into the test binary, so no library path is involved.
#[test]
fn real_unity_rs_exports_expected_file_when_configured() {
    let Some(bundle_path) = required_env("ASSET_STUDIO_BUNDLE_PATH") else {
        return;
    };
    run_real_assetstudio_export(bundle_path);
}

fn run_real_assetstudio_export(bundle_path: String) {
    let expected_relative_file = required_env("ASSET_STUDIO_EXPECTED_RELATIVE_FILE");

    let unity_version =
        required_env("ASSET_STUDIO_UNITY_VERSION").unwrap_or_else(|| "2022.3.21f1".to_string());
    let export_path = required_env("ASSET_STUDIO_EXPORT_PATH")
        .unwrap_or_else(|| "assetstudio/fixture".to_string());
    let by_category = parse_bool_env("ASSET_STUDIO_BY_CATEGORY", false);
    let category = required_env("ASSET_STUDIO_CATEGORY").unwrap_or_else(|| "StartApp".to_string());

    let output_dir = tempdir().unwrap();
    let mut region = RegionConfig {
        enabled: true,
        provider: RegionProviderConfig::default(),
        runtime: RegionRuntimeConfig { unity_version },
        paths: RegionPathsConfig {
            asset_save_dir: Some(output_dir.path().to_string_lossy().into_owned()),
            downloaded_asset_record_file: Some(
                output_dir
                    .path()
                    .join("downloaded_assets.json")
                    .to_string_lossy()
                    .into_owned(),
            ),
        },
        export: RegionExportConfig {
            by_category,
            video: haruki_sekai_asset_updater::core::config::VideoExportConfig {
                formats: vec![haruki_sekai_asset_updater::core::config::VideoOutputFormat::M2v],
                direct_mp4: false,
                ..Default::default()
            },
            audio: haruki_sekai_asset_updater::core::config::AudioExportConfig {
                formats: vec![haruki_sekai_asset_updater::core::config::AudioOutputFormat::Wav],
            },
            images: haruki_sekai_asset_updater::core::config::ImageExportConfig {
                formats: vec![haruki_sekai_asset_updater::core::config::ImageOutputFormat::Png],
                ..Default::default()
            },
            ..RegionExportConfig::default()
        },
        upload: RegionUploadConfig {
            enabled: false,
            publish_asset_index: false,
            providers: Vec::new(),
            public_read: haruki_sekai_asset_updater::core::config::UploadPublicReadConfig::default(
            ),
            remove_local_after_upload: false,
            skip_unchanged: false,
        },
        ..RegionConfig::default()
    };
    region.export.usm.export = true;
    region.export.usm.decode = true;
    region.export.acb.export = true;
    region.export.acb.decode = true;
    region.export.hca.decode = true;

    let config = AppConfig {
        backends: haruki_sekai_asset_updater::core::config::BackendsConfig {
            media: haruki_sekai_asset_updater::core::config::MediaBackendConfig {
                ffmpeg_path: "ffmpeg".to_string(),
                ..haruki_sekai_asset_updater::core::config::MediaBackendConfig::default()
            },
            asset_studio:
                haruki_sekai_asset_updater::core::config::AssetStudioBackendConfig::default(),
            ..haruki_sekai_asset_updater::core::config::BackendsConfig::default()
        },
        storage: StorageConfig {
            providers: Vec::new(),
        },
        git_sync: GitSyncConfig {
            chart_hashes: ChartHashConfig::default(),
        },
        execution: haruki_sekai_asset_updater::core::config::ExecutionConfig {
            retry: RetryConfig {
                attempts: 2,
                initial_backoff_ms: 100,
                max_backoff_ms: 200,
            },
            ..haruki_sekai_asset_updater::core::config::ExecutionConfig::default()
        },
        ..AppConfig::default()
    };

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let options = pipeline_options(&config, &region);
    let summary = runtime
        .block_on(extract_unity_asset_bundle(
            &options,
            Path::new(&bundle_path),
            &export_path,
            output_dir.path(),
            &category,
        ))
        .unwrap();
    let object_plan = &summary.unity_rs_object_read_plan;
    eprintln!(
        "unity-rs objects: inspected={}, planned={}, succeeded={}, failed={}, skipped={}",
        object_plan.inspected_objects,
        object_plan.planned_objects,
        object_plan.successful_reads,
        object_plan.failed_reads,
        object_plan.skipped_reads
    );
    assert_eq!(
        object_plan.successful_reads + object_plan.failed_reads,
        object_plan.planned_objects,
        "every selected unity-rs object should be attempted"
    );
    assert_eq!(
        object_plan.failed_reads, 0,
        "real unity-rs export contained failed object reads: {:?}",
        summary.unity_rs_skipped_object_reads
    );

    let export_root = if by_category {
        output_dir
            .path()
            .join(category.to_lowercase())
            .join(&export_path)
    } else {
        output_dir.path().join(&export_path)
    };
    let exported_files = walk_files(&export_root);
    if let Some(expected_relative_file) = expected_relative_file {
        let expected_path = export_root.join(PathBuf::from(expected_relative_file));
        assert!(
            expected_path.exists(),
            "expected AssetStudio output missing: {}; exported: {:?}",
            expected_path.display(),
            exported_files
        );
    }
    assert!(
        summary.export_root.exists(),
        "export root missing: {}",
        summary.export_root.display()
    );

    let exported_count = exported_files.len();
    assert!(exported_count > 0, "no files exported by AssetStudio");
}

fn walk_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                files.extend(walk_files(&path));
            } else {
                files.push(path);
            }
        }
    }
    files
}
