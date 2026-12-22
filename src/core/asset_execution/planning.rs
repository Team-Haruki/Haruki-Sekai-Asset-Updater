//! Turning a region's filters and an asset-info document into download tasks.

use super::model::{AssetExecutionContext, DownloadTask};
use crate::core::config::{RegionConfig, RegionProviderConfig};
use crate::core::download_records::DownloadRecord;
use crate::core::regions::{compile_patterns, first_match_index, matches_any};
use sekai_asset_pipeline::{AssetBundleDetail, AssetBundleInfo, AssetCategory, ResolvedBundle};

pub(super) fn download_path_for_region(
    provider: &RegionProviderConfig,
    bundle_name: &str,
    detail: &AssetBundleDetail,
) -> String {
    let kind = match provider {
        RegionProviderConfig::ColorfulPalette { .. } => {
            sekai_asset_pipeline::ProviderKind::ColorfulPalette
        }
        RegionProviderConfig::Nuverse { .. } => sekai_asset_pipeline::ProviderKind::Nuverse,
    };
    kind.download_path(bundle_name, detail.download_path.as_deref())
}

pub fn should_download_bundle(
    region: &RegionConfig,
    bundle_name: &str,
    category: &AssetCategory,
) -> bool {
    let compiled = match category {
        AssetCategory::StartApp => compile_patterns(&region.filters.start_app),
        AssetCategory::OnDemand | AssetCategory::LivePv => {
            compile_patterns(&region.filters.on_demand)
        }
        AssetCategory::Other(_) => compile_patterns(&region.filters.other),
    };
    if compiled.is_empty() {
        return false;
    }
    matches_any(&compiled, bundle_name)
}

impl AssetExecutionContext {
    pub(super) fn resolve_bundle(
        &self,
        bundle_name: &str,
        detail: &AssetBundleDetail,
    ) -> ResolvedBundle {
        ResolvedBundle {
            download_path: download_path_for_region(&self.region.provider, bundle_name, detail),
            bundle_path: bundle_name.to_string(),
            revision: match self.region.provider {
                RegionProviderConfig::Nuverse { .. } => detail.crc.to_string(),
                RegionProviderConfig::ColorfulPalette { .. } => detail.hash.clone(),
            },
            category: detail.category.clone(),
            file_size: detail.file_size,
        }
    }

    pub(super) fn build_download_tasks(
        &self,
        info: &AssetBundleInfo,
        downloaded_assets: &DownloadRecord,
    ) -> Vec<DownloadTask> {
        let skip_patterns = compile_patterns(&self.region.filters.skip);
        let priority_patterns = compile_patterns(&self.region.filters.priority);
        let start_app_patterns = compile_patterns(&self.region.filters.start_app);
        let on_demand_patterns = compile_patterns(&self.region.filters.on_demand);
        let other_patterns = compile_patterns(&self.region.filters.other);
        let mut tasks = Vec::new();

        for (bundle_name, detail) in &info.bundles {
            if matches_any(&skip_patterns, bundle_name) {
                continue;
            }
            let category_patterns = match &detail.category {
                AssetCategory::StartApp => &start_app_patterns,
                AssetCategory::OnDemand | AssetCategory::LivePv => &on_demand_patterns,
                AssetCategory::Other(_) => &other_patterns,
            };
            if category_patterns.is_empty() || !matches_any(category_patterns, bundle_name) {
                continue;
            }

            let bundle = self.resolve_bundle(bundle_name, detail);
            if downloaded_assets
                .get(bundle_name)
                .is_some_and(|existing| existing == &bundle.revision)
            {
                continue;
            }

            let priority = first_match_index(&priority_patterns, bundle_name).unwrap_or(usize::MAX);
            tasks.push(DownloadTask {
                bundle,
                priority,
                export_payloads: true,
                raw_content: None,
            });
        }

        tasks.sort_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| a.bundle_path.cmp(&b.bundle_path))
        });
        tasks
    }
}

#[cfg(test)]
mod tests {
    use crate::core::pipeline::prepare_asset_run;
    use std::collections::{BTreeMap, HashMap};

    use crate::core::config::{AppConfig, RegionProviderConfig};
    use crate::core::download_records::DownloadRecord;
    use crate::core::models::{AssetUpdateMode, AssetUpdateRequest};

    use super::super::model::AssetExecutionContext;
    use super::super::planning::should_download_bundle;

    use super::super::test_support::test_region;
    use sekai_asset_pipeline::{
        raw_bundle_output_path, AssetBundleDetail, AssetBundleInfo, AssetCategory,
    };

    #[test]
    fn build_download_tasks_skips_unchanged_and_queues_changed() {
        let region = test_region(RegionProviderConfig::ColorfulPalette {
            asset_info_url_template: String::new(),
            asset_bundle_url_template: String::new(),
            profile: "production".to_string(),
            profile_hashes: BTreeMap::from([("production".to_string(), "abc".to_string())]),
            required_cookies: false,
            cookie_bootstrap_url: None,
        });
        let mut config = AppConfig::default();
        config.regions.insert("jp".to_string(), region.clone());
        let request = AssetUpdateRequest {
            region: "jp".to_string(),
            asset_version: Some("1".to_string()),
            asset_hash: Some("hash".to_string()),
            dry_run: false,
            mode: AssetUpdateMode::Update,
        };
        let ctx = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap();

        let detail = |hash: &str| AssetBundleDetail {
            bundle_name: String::new(),
            cache_file_name: String::new(),
            cache_directory_name: String::new(),
            hash: hash.to_string(),
            category: AssetCategory::StartApp,
            crc: 0,
            file_size: 1,
            dependencies: Vec::new(),
            paths: Vec::new(),
            is_builtin: false,
            is_relocate: None,
            md5_hash: None,
            download_path: None,
        };
        let info = AssetBundleInfo {
            version: Some("1".to_string()),
            os: Some("ios".to_string()),
            bundles: HashMap::from([
                ("start/a".to_string(), detail("h1")),
                ("start/aa".to_string(), detail("h2")),
            ]),
        };

        // Recorded hash matches -> skipped; bundle absent from record -> queued.
        let record = DownloadRecord::from([("start/a".to_string(), "h1".to_string())]);
        let tasks = ctx.build_download_tasks(&info, &record);
        let paths: Vec<&str> = tasks.iter().map(|task| task.bundle_path.as_str()).collect();
        assert!(
            !paths.contains(&"start/a"),
            "unchanged bundle must be skipped"
        );
        assert!(paths.contains(&"start/aa"), "new bundle must be queued");

        // Recorded hash differs -> re-queued.
        let stale = DownloadRecord::from([("start/a".to_string(), "OLD".to_string())]);
        let tasks = ctx.build_download_tasks(&info, &stale);
        let paths: Vec<&str> = tasks.iter().map(|task| task.bundle_path.as_str()).collect();
        assert!(
            paths.contains(&"start/a"),
            "changed bundle must be re-queued"
        );
    }

    #[test]
    fn download_filters_match_go_logic() {
        let region = test_region(RegionProviderConfig::ColorfulPalette {
            asset_info_url_template: "".to_string(),
            asset_bundle_url_template: "".to_string(),
            profile: "production".to_string(),
            profile_hashes: BTreeMap::from([("production".to_string(), "abc".to_string())]),
            required_cookies: false,
            cookie_bootstrap_url: None,
        });

        assert!(should_download_bundle(
            &region,
            "start/a",
            &AssetCategory::StartApp
        ));
        assert!(should_download_bundle(
            &region,
            "ond/a",
            &AssetCategory::OnDemand
        ));
        assert!(should_download_bundle(
            &region,
            "live_pv/model/characterv2/body/99/0018/ladies_s",
            &AssetCategory::LivePv
        ));
        assert!(!should_download_bundle(
            &region,
            "other/a",
            &AssetCategory::OnDemand
        ));
        assert!(!should_download_bundle(
            &region,
            "character/member/001",
            &AssetCategory::LivePv
        ));
    }

    #[test]
    fn other_catalogue_categories_use_the_other_filter() {
        let mut region = test_region(RegionProviderConfig::ColorfulPalette {
            asset_info_url_template: "".to_string(),
            asset_bundle_url_template: "".to_string(),
            profile: "production".to_string(),
            profile_hashes: BTreeMap::from([("production".to_string(), "abc".to_string())]),
            required_cookies: false,
            cookie_bootstrap_url: None,
        });
        let additional_voice = AssetCategory::Other("AdditionalVoice".to_string());

        assert!(should_download_bundle(
            &region,
            "sound/actionset/voice/areatalk02_007",
            &additional_voice
        ));
        assert!(!should_download_bundle(
            &region,
            "sound/system/voice/01ichika",
            &additional_voice
        ));
        // The StartApp/OnDemand lists never admit another category's bundle.
        assert!(!should_download_bundle(
            &region,
            "ond/a",
            &AssetCategory::Other("Tutorial".to_string())
        ));

        region.filters.other.clear();
        assert!(
            !should_download_bundle(
                &region,
                "sound/actionset/voice/areatalk02_007",
                &additional_voice
            ),
            "an empty other filter keeps skipping these categories"
        );
    }

    #[test]
    fn build_download_tasks_queues_other_categories_matching_the_other_filter() {
        let region = test_region(RegionProviderConfig::ColorfulPalette {
            asset_info_url_template: String::new(),
            asset_bundle_url_template: String::new(),
            profile: "production".to_string(),
            profile_hashes: BTreeMap::from([("production".to_string(), "abc".to_string())]),
            required_cookies: false,
            cookie_bootstrap_url: None,
        });
        let mut config = AppConfig::default();
        config.regions.insert("jp".to_string(), region.clone());
        let request = AssetUpdateRequest {
            region: "jp".to_string(),
            asset_version: Some("1".to_string()),
            asset_hash: Some("hash".to_string()),
            dry_run: false,
            mode: AssetUpdateMode::Update,
        };
        let ctx = AssetExecutionContext::new(
            &config,
            &prepare_asset_run(&config, &request).unwrap(),
            &request,
        )
        .unwrap();
        let detail = |category: &str| AssetBundleDetail {
            bundle_name: String::new(),
            cache_file_name: String::new(),
            cache_directory_name: String::new(),
            hash: "h".to_string(),
            category: AssetCategory::Other(category.to_string()),
            crc: 0,
            file_size: 1,
            dependencies: Vec::new(),
            paths: Vec::new(),
            is_builtin: false,
            is_relocate: None,
            md5_hash: None,
            download_path: None,
        };
        let info = AssetBundleInfo {
            version: Some("1".to_string()),
            os: Some("ios".to_string()),
            bundles: HashMap::from([
                (
                    "sound/actionset/voice/areatalk02_007".to_string(),
                    detail("AdditionalVoice"),
                ),
                (
                    "mysekai/talk/voice/mysekai_talk_001".to_string(),
                    detail("MysekaiVoice"),
                ),
            ]),
        };

        let tasks = ctx.build_download_tasks(&info, &DownloadRecord::new());
        let paths: Vec<&str> = tasks.iter().map(|task| task.bundle_path.as_str()).collect();
        assert_eq!(paths, vec!["sound/actionset/voice/areatalk02_007"]);
        assert_eq!(
            tasks[0].category,
            AssetCategory::Other("AdditionalVoice".to_string())
        );
    }

    #[test]
    fn raw_bundle_output_path_appends_bundle_extension_and_rejects_unsafe_paths() {
        let root = std::path::Path::new("/tmp/raw-root");
        assert_eq!(
            raw_bundle_output_path(root, "live_pv/model/character/body/foo").unwrap(),
            root.join("live_pv/model/character/body/foo.bundle")
        );
        assert_eq!(
            raw_bundle_output_path(root, "character/motion/costume_setting/01_00.bundle").unwrap(),
            root.join("character/motion/costume_setting/01_00.bundle")
        );
        assert!(raw_bundle_output_path(root, "").is_err());
        assert!(raw_bundle_output_path(root, "/absolute/path").is_err());
        assert!(raw_bundle_output_path(root, "../escape").is_err());
        assert!(raw_bundle_output_path(root, "safe/../escape").is_err());
        assert!(raw_bundle_output_path(root, "safe/./escape").is_err());
    }
}
