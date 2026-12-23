//! Rules a config must satisfy to be runnable.
//!
//! Everything here rejects; nothing here mutates shape. A config that parses
//! but cannot run -- an unknown image format, a region whose filters do not
//! compile -- fails at this layer rather than at first use.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

use crate::core::costume_master::REFERENCE_REGION;
use crate::core::errors::ConfigError;

use super::schema::{
    AppConfig, AppVersionSyncConfig, AudioExportConfig, AuthConfig, CryptoConfig, ImageBackend,
    ImageBackendConfig, ImageExportConfig, ImageOutputFormat, MediaBackend, MediaBackendConfig,
    RegionConfig, VideoExportConfig,
};

pub(super) fn validate_region_names(config: &AppConfig) -> Result<(), ConfigError> {
    for region_name in config.regions.keys() {
        if region_name.to_lowercase() != *region_name {
            return Err(ConfigError::InvalidRegionName(region_name.clone()));
        }
    }
    Ok(())
}

pub(super) fn validate_runtime_settings(config: &AppConfig) -> Result<(), ConfigError> {
    let budget_ratio = config.resources.cpu.budget_ratio;
    if !(0.0..=1.0).contains(&budget_ratio) || budget_ratio == 0.0 {
        return Err(ConfigError::InvalidValue {
            field: "resources.cpu.budget_ratio".to_string(),
            value: budget_ratio.to_string(),
            expected: "a number greater than 0 and less than or equal to 1".to_string(),
        });
    }
    validate_positive_setting(
        "backends.asset_studio.read_batch_size",
        config.backends.asset_studio.read_batch_size,
    )?;
    validate_positive_setting("concurrency.media_encode", config.concurrency.media_encode)?;
    validate_positive_setting("concurrency.audio_encode", config.concurrency.audio_encode)?;
    validate_positive_setting("concurrency.video_encode", config.concurrency.video_encode)?;
    if let Some(image_format) = &config.backends.asset_studio.image_format {
        validate_asset_studio_image_format(image_format)?;
    }
    validate_image_backend(&config.backends.image)
}

pub(super) fn validate_positive_setting(field: &str, value: usize) -> Result<(), ConfigError> {
    if value == 0 {
        return Err(ConfigError::InvalidValue {
            field: field.to_string(),
            value: "0".to_string(),
            expected: "a positive integer".to_string(),
        });
    }
    Ok(())
}

pub(super) fn validate_app_version_sync(config: &AppVersionSyncConfig) -> Result<(), ConfigError> {
    if config.state_file.trim().is_empty() {
        return Err(ConfigError::InvalidValue {
            field: "app_version_sync.state_file".to_string(),
            value: String::new(),
            expected: "a non-empty file path".to_string(),
        });
    }
    if config.request_timeout_secs == 0 {
        return Err(ConfigError::InvalidValue {
            field: "app_version_sync.request_timeout_secs".to_string(),
            value: "0".to_string(),
            expected: "a positive number of seconds".to_string(),
        });
    }
    if !config.enabled {
        return Ok(());
    }
    let registry_url = config.registry_url.trim();
    if !(registry_url.starts_with("http://") || registry_url.starts_with("https://")) {
        return Err(ConfigError::InvalidValue {
            field: "app_version_sync.registry_url".to_string(),
            value: config.registry_url.clone(),
            expected: "an http:// or https:// URL when app_version_sync is enabled".to_string(),
        });
    }
    if config.interval_secs == 0 {
        return Err(ConfigError::InvalidValue {
            field: "app_version_sync.interval_secs".to_string(),
            value: "0".to_string(),
            expected: "a positive number of seconds".to_string(),
        });
    }
    Ok(())
}

/// Every region's costumes are compared with the reference region's, so that one
/// has to publish a catalogue too.
pub(super) fn validate_costume_master(config: &AppConfig) -> Result<(), ConfigError> {
    let settings = &config.costume_master;
    if !settings.enabled {
        return Ok(());
    }
    let invalid = |field: &str, value: &str, expected: &str| ConfigError::InvalidValue {
        field: format!("costume_master.{field}"),
        value: value.to_string(),
        expected: expected.to_string(),
    };
    let is_http = |url: &str| url.starts_with("http://") || url.starts_with("https://");
    if !is_http(&settings.registry_url) {
        let expected = "an http:// or https:// URL";
        return Err(invalid("registry_url", &settings.registry_url, expected));
    }
    for url in settings.table_urls.values() {
        if !is_http(url) || !url.contains("{name}") {
            let expected = "an http:// or https:// URL with {name}";
            return Err(invalid("table_urls", url, expected));
        }
    }
    for (field, value) in [
        ("interval_secs", settings.interval_secs),
        ("request_timeout_secs", settings.request_timeout_secs),
    ] {
        if value == 0 {
            return Err(invalid(field, "0", "a positive number of seconds"));
        }
    }
    if settings.cache_dir.trim().is_empty() {
        return Err(invalid("cache_dir", "", "a directory"));
    }
    let mut published = config.catalog_dirs().map(|(region, _)| region);
    if !published.any(|region| region == REFERENCE_REGION) {
        let expected = "an enabled `jp` region with `export.raw_bundles.catalog_dir`";
        return Err(invalid("enabled", "true", expected));
    }
    Ok(())
}

pub(super) fn validate_packed_bundles(config: &AppConfig) -> Result<(), ConfigError> {
    let settings = &config.packed_bundles;
    if !settings.enabled {
        return Ok(());
    }
    let invalid = |field: &str, value: &str, expected: &str| {
        Err(ConfigError::InvalidValue {
            field: format!("packed_bundles.{field}"),
            value: value.to_string(),
            expected: expected.to_string(),
        })
    };
    if settings.interval_secs == 0 {
        return invalid("interval_secs", "0", "a positive number of seconds");
    }
    if settings.concurrency == 0 {
        return invalid("concurrency", "0", "at least one bundle at a time");
    }
    if config.costume_catalog_regions().next().is_none() {
        let expected = "an enabled region with `catalog_dir` and `costume_catalog` in \
                        `export.raw_bundles`";
        return invalid("enabled", "true", expected);
    }
    Ok(())
}

pub(super) fn validate_auth_config(auth: &AuthConfig) -> Result<(), ConfigError> {
    if !auth.enabled {
        return Ok(());
    }
    let has_credential = auth
        .bearer_token
        .as_deref()
        .is_some_and(|token| !token.is_empty())
        || auth
            .user_agent_prefix
            .as_deref()
            .is_some_and(|prefix| !prefix.is_empty());
    if has_credential {
        return Ok(());
    }
    Err(ConfigError::InvalidValue {
        field: "server.auth".to_string(),
        value: "enabled=true with no credentials".to_string(),
        expected: "a non-empty bearer_token or user_agent_prefix when auth is enabled".to_string(),
    })
}

pub(super) fn validate_regions(config: &AppConfig) -> Result<(), ConfigError> {
    for (region_name, region) in &config.regions {
        validate_image_export_config(region_name, &region.export.images)?;
        validate_video_export_config(region_name, &region.export.video)?;
        validate_audio_export_config(region_name, &region.export.audio)?;
        if region.enabled {
            validate_region_crypto(region_name, &region.crypto)?;
            validate_region_filter_regexes(region_name, region)?;
        }
    }
    validate_file_sharing(&config.regions)?;
    validate_web_images(&config.regions)?;
    validate_raw_bundle_sharing(&config.regions)
}

pub(super) fn validate_region_crypto(
    region_name: &str,
    crypto: &CryptoConfig,
) -> Result<(), ConfigError> {
    if let Some(key_hex) = &crypto.aes_key_hex {
        validate_aes_hex(
            &format!("regions.{region_name}.crypto.aes_key_hex"),
            key_hex,
            &[16, 24, 32],
        )?;
    }
    if let Some(iv_hex) = &crypto.aes_iv_hex {
        validate_aes_hex(
            &format!("regions.{region_name}.crypto.aes_iv_hex"),
            iv_hex,
            &[16],
        )?;
    }
    Ok(())
}

pub(super) fn validate_aes_hex(
    field: &str,
    value: &str,
    allowed_lengths: &[usize],
) -> Result<(), ConfigError> {
    let bytes = hex::decode(value).map_err(|_| ConfigError::InvalidValue {
        field: field.to_string(),
        value: "<redacted>".to_string(),
        expected: "a valid hexadecimal string".to_string(),
    })?;
    if !allowed_lengths.contains(&bytes.len()) {
        return Err(ConfigError::InvalidValue {
            field: field.to_string(),
            value: format!("{} byte(s)", bytes.len()),
            expected: format!("hex decoding to one of {allowed_lengths:?} bytes"),
        });
    }
    Ok(())
}

pub(super) fn validate_region_filter_regexes(
    region_name: &str,
    region: &RegionConfig,
) -> Result<(), ConfigError> {
    let filters = &region.filters;
    validate_regex_patterns(
        &format!("regions.{region_name}.filters.start_app"),
        &filters.start_app,
    )?;
    validate_regex_patterns(
        &format!("regions.{region_name}.filters.on_demand"),
        &filters.on_demand,
    )?;
    validate_regex_patterns(
        &format!("regions.{region_name}.filters.other"),
        &filters.other,
    )?;
    validate_regex_patterns(
        &format!("regions.{region_name}.filters.skip"),
        &filters.skip,
    )?;
    validate_regex_patterns(
        &format!("regions.{region_name}.filters.priority"),
        &filters.priority,
    )?;
    if let Some(raw_bundles) = &region.export.raw_bundles {
        let platform = region.raw_bundle_platform();
        if platform != region.platform && !region.provider.has_platform_placeholder() {
            return Err(ConfigError::InvalidValue {
                field: format!("regions.{region_name}.export.raw_bundles.platform"),
                value: platform.as_str().to_string(),
                expected: "the region's own platform, or `{platform}` where the provider's URL \
                           templates name it"
                    .to_string(),
            });
        }
        validate_regex_patterns(
            &format!("regions.{region_name}.export.raw_bundles.include"),
            &raw_bundles.include,
        )?;
        validate_regex_patterns(
            &format!("regions.{region_name}.export.raw_bundles.exclude"),
            &raw_bundles.exclude,
        )?;
        validate_regex_patterns(
            &format!("regions.{region_name}.export.raw_bundles.share_by_name"),
            &raw_bundles.share_by_name,
        )?;
        validate_regex_patterns(
            &format!("regions.{region_name}.export.raw_bundles.costume_catalog"),
            &raw_bundles.costume_catalog,
        )?;
        for dir in &raw_bundles.link_dirs {
            let mut parts = Path::new(dir).components();
            if dir.is_empty() || !parts.all(|part| matches!(part, Component::Normal(_))) {
                return Err(ConfigError::InvalidValue {
                    field: format!("regions.{region_name}.export.raw_bundles.link_dirs"),
                    value: dir.clone(),
                    expected: "a relative path without `..`".to_string(),
                });
            }
        }
        let superseded: Vec<_> = raw_bundles
            .superseded
            .iter()
            .map(|entry| entry.pattern.clone())
            .collect();
        validate_regex_patterns(
            &format!("regions.{region_name}.export.raw_bundles.superseded"),
            &superseded,
        )?;
    }
    Ok(())
}

/// A region shares exported files with other regions that export some.
fn validate_file_sharing(regions: &BTreeMap<String, RegionConfig>) -> Result<(), ConfigError> {
    let exports = |name: &String| {
        let region = regions.get(name);
        region.is_some_and(|region| region.paths.asset_save_dir.is_some())
    };
    for (name, region) in regions {
        let mut sources = region.export.share_with.iter();
        let unusable = sources.find(|source| *source == name || !exports(source));
        if let Some(source) = unusable {
            return Err(ConfigError::InvalidValue {
                field: format!("regions.{name}.export.share_with"),
                value: source.clone(),
                expected: "another region with a paths.asset_save_dir".to_string(),
            });
        }
    }
    Ok(())
}

/// Copies for web pages have a directory of their own: among the exports, they
/// would be exports to everyone who reads those.
fn validate_web_images(regions: &BTreeMap<String, RegionConfig>) -> Result<(), ConfigError> {
    let export_dirs = regions.iter().filter_map(|(name, region)| {
        let dir = region.paths.asset_save_dir.as_deref()?;
        Some((name, "paths.asset_save_dir", dir))
    });
    let web_dirs = regions.iter().filter_map(|(name, region)| {
        let web = region.export.images.web.as_ref()?;
        Some((name, "export.images.web.dir", web.dir.as_str()))
    });
    let dirs: Vec<_> = export_dirs.chain(web_dirs).collect();
    for (name, region) in regions {
        let Some(web) = &region.export.images.web else {
            continue;
        };
        let field = |field: &str| format!("regions.{name}.export.images.web.{field}");
        let invalid = |name: &str, value: &str, expected: &str| {
            Err(ConfigError::InvalidValue {
                field: field(name),
                value: value.to_string(),
                expected: expected.to_string(),
            })
        };
        if web.dir.trim().is_empty() {
            return invalid("dir", "", "a directory");
        }
        if region.paths.asset_save_dir.is_none() {
            return invalid("dir", &web.dir, "a region with a paths.asset_save_dir");
        }
        let overlapping = dirs.iter().find(|(owner, setting, dir)| {
            let is_itself = *owner == name && *setting == "export.images.web.dir";
            !is_itself && directories_overlap(&web.dir, dir)
        });
        if let Some((owner, setting, _)) = overlapping {
            let expected = format!("a directory apart from regions.{owner}.{setting}");
            return invalid("dir", &web.dir, &expected);
        }
        if web.include.is_empty() {
            return invalid("include", "[]", "at least one pattern");
        }
        validate_regex_patterns(&field("include"), &web.include)?;
        if let Some(quality) = web.quality {
            validate_quality(&field("quality"), quality)?;
        }
    }
    Ok(())
}

/// Whether one directory is the other or in it, however the two are written.
fn directories_overlap(left: &str, right: &str) -> bool {
    let (left, right) = (resolved(left), resolved(right));
    left.starts_with(&right) || right.starts_with(&left)
}

/// The absolute path without `..` and symbolic links. The end of it need not
/// exist yet.
fn resolved(path: &str) -> PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| PathBuf::from(path));
    let mut resolved = PathBuf::new();
    for part in absolute.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                resolved.pop();
            }
            part => {
                resolved.push(part);
                resolved = resolved.canonicalize().unwrap_or(resolved);
            }
        }
    }
    resolved
}

/// Every region a raw export links from must export raw bundles of the same
/// platform itself, and the links must not form a circle: two regions sharing by
/// name would otherwise keep handing each other the copy that should have been
/// updated.
pub(super) fn validate_raw_bundle_sharing(
    regions: &BTreeMap<String, RegionConfig>,
) -> Result<(), ConfigError> {
    fn sources<'a>(
        regions: &'a BTreeMap<String, RegionConfig>,
        name: &str,
    ) -> Option<&'a [String]> {
        let raw_bundles = regions.get(name)?.export.raw_bundles.as_ref()?;
        Some(&raw_bundles.share_with)
    }
    for (name, region) in regions {
        let mut pending: Vec<&String> = sources(regions, name).unwrap_or_default().iter().collect();
        let mut seen = std::collections::BTreeSet::new();
        while let Some(source) = pending.pop() {
            let next = sources(regions, source).filter(|_| {
                source != name
                    && regions[source].raw_bundle_platform() == region.raw_bundle_platform()
            });
            let Some(next) = next else {
                return Err(ConfigError::InvalidValue {
                    field: format!("regions.{name}.export.raw_bundles.share_with"),
                    value: source.clone(),
                    expected: "another region that exports raw bundles of the same platform and \
                               does not itself share, directly or not, with this one"
                        .to_string(),
                });
            };
            if seen.insert(source) {
                pending.extend(next);
            }
        }
    }
    Ok(())
}

pub(super) fn validate_regex_patterns(field: &str, patterns: &[String]) -> Result<(), ConfigError> {
    for pattern in patterns {
        regex::Regex::new(pattern).map_err(|source| ConfigError::InvalidValue {
            field: field.to_string(),
            value: pattern.clone(),
            expected: format!("a valid regular expression ({source})"),
        })?;
    }
    Ok(())
}

pub(super) fn normalize_asset_studio_image_format(value: &str) -> Result<String, ConfigError> {
    let normalized = value.trim().to_lowercase();
    validate_asset_studio_image_format(&normalized)?;
    Ok(normalized)
}

pub(super) fn validate_asset_studio_image_format(value: &str) -> Result<(), ConfigError> {
    match value.trim().to_lowercase().as_str() {
        "raw_rgba" => Ok(()),
        other => Err(ConfigError::InvalidValue {
            field: "backends.asset_studio.image_format".to_string(),
            value: other.to_string(),
            expected: "raw_rgba".to_string(),
        }),
    }
}

pub(super) fn validate_image_backend(image: &ImageBackendConfig) -> Result<(), ConfigError> {
    match image.backend {
        ImageBackend::Rust => {}
    }
    validate_quality("backends.image.jpeg_quality", image.jpeg_quality)?;
    validate_quality("backends.image.webp_quality", image.webp_quality)
}

fn validate_quality(field: &str, quality: u8) -> Result<(), ConfigError> {
    if (1..=100).contains(&quality) {
        return Ok(());
    }
    Err(ConfigError::InvalidValue {
        field: field.to_string(),
        value: quality.to_string(),
        expected: "an integer from 1 to 100".to_string(),
    })
}

pub(super) fn validate_image_export_config(
    region_name: &str,
    images: &ImageExportConfig,
) -> Result<(), ConfigError> {
    let field = format!("regions.{region_name}.export.images");
    let has_formats = |field: String, formats: &[ImageOutputFormat]| {
        if !formats.is_empty() {
            return Ok(());
        }
        Err(ConfigError::InvalidValue {
            field,
            value: "[]".to_string(),
            expected: "at least one of png, jpg, or webp".to_string(),
        })
    };
    has_formats(format!("{field}.formats"), &images.formats)?;
    for (index, rule) in images.rules.iter().enumerate() {
        let field = format!("{field}.rules[{index}]");
        validate_regex_patterns(
            &format!("{field}.pattern"),
            std::slice::from_ref(&rule.pattern),
        )?;
        has_formats(format!("{field}.formats"), &rule.output_formats(images))?;
        let quality_field = format!("{field}.webp_quality");
        let Some(quality) = rule.webp_quality else {
            continue;
        };
        validate_quality(&quality_field, quality)?;
        if rule.webp_lossless == Some(true) {
            return Err(ConfigError::InvalidValue {
                field: quality_field,
                value: quality.to_string(),
                expected: "no quality together with `webp_lossless: true`".to_string(),
            });
        }
    }
    Ok(())
}

pub(super) fn validate_video_export_config(
    region_name: &str,
    video: &VideoExportConfig,
) -> Result<(), ConfigError> {
    let formats = video.output_formats();
    if formats.is_empty() {
        return Err(ConfigError::InvalidValue {
            field: format!("regions.{region_name}.export.video.formats"),
            value: "[]".to_string(),
            expected: "at least one of m2v or mp4".to_string(),
        });
    }
    if !(1..=51).contains(&video.crf) {
        return Err(ConfigError::InvalidValue {
            field: format!("regions.{region_name}.export.video.crf"),
            value: video.crf.to_string(),
            expected: "an integer from 1 to 51".to_string(),
        });
    }
    Ok(())
}

pub(super) fn validate_audio_export_config(
    region_name: &str,
    audio: &AudioExportConfig,
) -> Result<(), ConfigError> {
    let formats = audio.output_formats();
    if formats.is_empty() {
        return Err(ConfigError::InvalidValue {
            field: format!("regions.{region_name}.export.audio.formats"),
            value: "[]".to_string(),
            expected: "at least one of wav, flac, or mp3".to_string(),
        });
    }
    Ok(())
}

pub(super) fn validate_asset_studio_read_kinds(
    read_kinds: &BTreeMap<String, String>,
) -> Result<(), ConfigError> {
    for (asset_type, kind) in read_kinds {
        if asset_type.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                field: "backends.asset_studio.read_kinds".to_string(),
                value: asset_type.clone(),
                expected: "non-empty AssetStudio type selector".to_string(),
            });
        }
        validate_asset_studio_read_kind(
            &format!("backends.asset_studio.read_kinds.{asset_type}"),
            kind,
        )?;
    }
    Ok(())
}

pub(super) fn warn_media_fallback_backend_options(media: &MediaBackendConfig) {
    match media.backend {
        MediaBackend::Ffi => {}
        MediaBackend::Cli => {
            tracing::warn!("backends.media.backend=cli is a fallback mode; production Linux builds should prefer ffi")
        }
        MediaBackend::Auto => tracing::warn!(
            "backends.media.backend=auto is a fallback mode; production Linux builds should prefer ffi"
        ),
    }
}

pub(super) fn validate_asset_studio_read_kind(field: &str, value: &str) -> Result<(), ConfigError> {
    match value.trim().to_lowercase().as_str() {
        "auto" | "raw" | "typetree_json" | "image" | "image_archive" | "audio" | "video"
        | "font" | "shader" | "text" | "text_bytes" | "mesh" | "obj" | "animator" | "fbx"
        | "motion3" => {
            Ok(())
        }
        other => Err(ConfigError::InvalidValue {
            field: field.to_string(),
            value: other.to_string(),
            expected: "auto, raw, typetree_json, image, image_archive, audio, video, font, shader, text, text_bytes, mesh, obj, animator, fbx, or motion3".to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::core::config::{
        GamePlatform, RawBundleExportConfig, RegionExportConfig, RegionProviderConfig,
    };
    use crate::core::errors::ConfigError;

    #[test]
    fn app_version_sync_settings_are_validated() {
        let mut config = AppConfig::default();
        assert!(config.validate().is_ok(), "disabled by default");

        config.app_version_sync.enabled = true;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("registry_url"), "{err}");

        config.app_version_sync.registry_url = "https://registry.example".to_string();
        assert!(config.validate().is_ok());

        config.app_version_sync.interval_secs = 0;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("interval_secs"), "{err}");

        let mut config = AppConfig::default();
        config.app_version_sync.request_timeout_secs = 0;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("request_timeout_secs"), "{err}");

        config.app_version_sync.state_file = " ".to_string();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("state_file"), "{err}");

        let parsed: AppVersionSyncConfig =
            yaml_serde::from_str("enabled: true\nregistry_url: http://registry\n").unwrap();
        assert_eq!(parsed.interval_secs, 60);
        assert!(parsed.auto_submit);
        assert_eq!(parsed.state_file, "./Data/runtime-versions.json");
    }

    #[test]
    fn packed_bundles_need_a_costume_catalogue() {
        let mut config = AppConfig::default();
        assert!(config.validate().is_ok(), "disabled by default");
        config.packed_bundles.enabled = true;
        let error = |config: &AppConfig| validate_packed_bundles(config).unwrap_err().to_string();
        assert!(error(&config).contains("packed_bundles.enabled"));

        let mut region = RegionConfig {
            enabled: true,
            ..RegionConfig::default()
        };
        region.export.raw_bundles = Some(RawBundleExportConfig {
            catalog_dir: Some("jp".to_string()),
            costume_catalog: vec!["^shader/".to_string()],
            ..Default::default()
        });
        config.regions.insert("jp".to_string(), region);
        validate_packed_bundles(&config).unwrap();
        config.packed_bundles.concurrency = 0;
        assert!(error(&config).contains("packed_bundles.concurrency"));
        config.packed_bundles.interval_secs = 0;
        assert!(error(&config).contains("packed_bundles.interval_secs"));
    }

    #[test]
    fn costume_master_settings_are_validated() {
        let valid: AppConfig = yaml_serde::from_str(
            r#"
costume_master:
  enabled: true
  registry_url: "http://registry"
  table_urls:
    jp: "https://tables.example/{commit}/{name}"
regions:
  jp:
    enabled: true
    export:
      raw_bundles:
        catalog_dir: "./jp"
"#,
        )
        .unwrap();
        assert_eq!(valid.costume_master.interval_secs, 300);
        validate_costume_master(&valid).unwrap();

        let refused = |field: &str, change: fn(&mut AppConfig)| {
            let mut config = valid.clone();
            change(&mut config);
            let error = validate_costume_master(&config).unwrap_err().to_string();
            assert!(
                error.contains(&format!("costume_master.{field}")),
                "{error}"
            );
            config.costume_master.enabled = false;
            validate_costume_master(&config).unwrap();
        };
        refused("registry_url", |config| {
            config.costume_master.registry_url = "registry".to_string();
        });
        refused("table_urls", |config| {
            let urls = &mut config.costume_master.table_urls;
            urls.insert("tw".to_string(), "https://tables.example/".to_string());
        });
        refused("interval_secs", |config| {
            config.costume_master.interval_secs = 0;
        });
        refused("request_timeout_secs", |config| {
            config.costume_master.request_timeout_secs = 0;
        });
        refused("cache_dir", |config| {
            config.costume_master.cache_dir = " ".to_string();
        });
        refused("enabled", |config| {
            config.regions.get_mut("jp").unwrap().enabled = false;
        });
    }

    #[test]
    fn linked_directories_stay_inside_the_tree() {
        let with = |dir: &str| RegionConfig {
            export: RegionExportConfig {
                raw_bundles: Some(RawBundleExportConfig {
                    link_dirs: vec![dir.to_string()],
                    ..RawBundleExportConfig::default()
                }),
                ..RegionExportConfig::default()
            },
            ..RegionConfig::default()
        };
        for dir in ["", "/ui", "../ui", "ui/../../x"] {
            let error = validate_region_filter_regexes("tw", &with(dir)).unwrap_err();
            assert!(error.to_string().contains("link_dirs"), "{error}");
        }
        validate_region_filter_regexes("tw", &with("ui/backgrounds")).unwrap();
    }

    #[test]
    fn rejects_invalid_media_backend() {
        let err = "sidecar"
            .parse::<MediaBackend>()
            .expect_err("invalid media backend should fail");
        assert!(matches!(
            err,
            ConfigError::InvalidValue { field, value, .. }
                if field == "backends.media.backend" && value == "sidecar"
        ));
    }

    #[test]
    fn rejects_legacy_runtime_export_format_fields() {
        assert!(yaml_serde::from_str::<ImageExportConfig>("convert_to_webp: true").is_err());
        assert!(yaml_serde::from_str::<VideoExportConfig>("convert_to_mp4: true").is_err());
        assert!(yaml_serde::from_str::<AudioExportConfig>("convert_to_mp3: true").is_err());
    }

    #[test]
    fn rejects_invalid_image_backend_settings() {
        let mut config = AppConfig::default();
        config.backends.image.jpeg_quality = 0;

        let err = config.validate().unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { field, .. }
                if field == "backends.image.jpeg_quality"
        ));
    }

    #[test]
    fn rejects_zero_asset_studio_read_batch_size() {
        let mut config = AppConfig::default();
        config.backends.asset_studio.read_batch_size = 0;
        let err = config.validate().unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { ref field, ref value, .. }
                if field == "backends.asset_studio.read_batch_size" && value == "0"
        ));
    }

    #[test]
    fn rejects_zero_media_encode_concurrency() {
        let mut config = AppConfig::default();
        config.concurrency.media_encode = 0;
        let err = config.validate().unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { ref field, ref value, .. }
                if field == "concurrency.media_encode" && value == "0"
        ));
    }

    #[test]
    fn rejects_zero_split_media_encode_concurrency() {
        for field in ["audio_encode", "video_encode"] {
            let mut config = AppConfig::default();
            match field {
                "audio_encode" => config.concurrency.audio_encode = 0,
                "video_encode" => config.concurrency.video_encode = 0,
                _ => unreachable!(),
            }
            let err = config.validate().unwrap_err();
            assert!(matches!(
                err,
                ConfigError::InvalidValue { field: ref actual, ref value, .. }
                    if actual == &format!("concurrency.{field}") && value == "0"
            ));
        }
    }

    #[test]
    fn rejects_invalid_asset_studio_image_format() {
        let mut config = AppConfig::default();
        config.backends.asset_studio.image_format = Some("gif".to_string());
        let err = config.validate().unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { ref field, ref value, .. }
                if field == "backends.asset_studio.image_format" && value == "gif"
        ));
    }

    #[test]
    fn accepts_raw_rgba_asset_studio_image_format() {
        let mut config = AppConfig::default();
        config.backends.asset_studio.image_format = Some("raw_rgba".to_string());
        config.validate().unwrap();
    }

    #[test]
    fn accepts_motion3_read_kind_for_animation_clips() {
        let mut config = AppConfig::default();
        config
            .backends
            .asset_studio
            .read_kinds
            .insert("AnimationClip".to_string(), "motion3".to_string());
        config.validate().unwrap();
    }

    #[test]
    fn exported_files_are_shared_with_another_region_that_has_some() {
        let config = |share_with: &str| {
            let mut config = AppConfig::default();
            for (name, dir) in [("jp", Some("jp-assets")), ("en", Some("en")), ("tw", None)] {
                let mut region = RegionConfig::default();
                region.paths.asset_save_dir = dir.map(String::from);
                config.regions.insert(name.to_string(), region);
            }
            let en = config.regions.get_mut("en").unwrap();
            en.export.share_with = vec![share_with.to_string()];
            config
        };
        config("jp").validate().unwrap();
        for unusable in ["en", "tw", "cn"] {
            let error = config(unusable).validate().unwrap_err().to_string();
            assert!(error.contains("regions.en.export.share_with"), "{error}");
        }
    }

    #[test]
    fn copies_for_web_pages_have_a_directory_of_their_own() {
        let check = |web: &str| {
            let mut regions = BTreeMap::new();
            for name in ["en", "jp"] {
                let mut region = RegionConfig::default();
                region.paths.asset_save_dir = Some(format!("./Data/{name}-assets"));
                regions.insert(name.to_string(), region);
            }
            let web_of = |yaml: &str| Some(yaml_serde::from_str(yaml).unwrap());
            let en = regions.get_mut("en").unwrap();
            en.export.images.web = web_of("{dir: ./Data/web/en, include: [a]}");
            regions.get_mut("jp").unwrap().export.images.web = web_of(web);
            validate_web_images(&regions).map_err(|error| error.to_string())
        };
        let good = "{dir: Data/web/jp, include: ['^startapp/'], quality: 85}";
        assert_eq!(check(good), Ok(()));
        for (web, problem) in [
            ("{dir: '', include: [a]}", "web.dir"),
            (
                "{dir: Data/jp-assets, include: [a]}",
                "jp.paths.asset_save_dir",
            ),
            (
                "{dir: ./Data/en-assets/web, include: [a]}",
                "en.paths.asset_save_dir",
            ),
            ("{dir: Data, include: [a]}", "en.export.images.web.dir"),
            ("{dir: Data/web, include: [a]}", "en.export.images.web.dir"),
            ("{dir: Data/web/jp, include: []}", "web.include"),
            ("{dir: Data/web/jp, include: ['(']}", "web.include"),
            (
                "{dir: Data/web/jp, include: [a], quality: 0}",
                "web.quality",
            ),
        ] {
            let error = check(web).unwrap_err();
            assert!(error.contains(problem), "{web}: {error}");
        }

        let mut region = RegionConfig::default();
        region.export.images.web = Some(yaml_serde::from_str(good).unwrap());
        let regions = BTreeMap::from([("jp".to_string(), region)]);
        let error = validate_web_images(&regions).unwrap_err().to_string();
        assert!(
            error.contains("a region with a paths.asset_save_dir"),
            "{error}"
        );
    }

    #[test]
    fn a_directory_is_the_same_however_it_is_written() {
        let here = std::env::current_dir().unwrap();
        let absolute = here.join("Data/jp-assets");
        let absolute = absolute.to_str().unwrap();
        for same in [
            absolute,
            "./Data/jp-assets/",
            "Data/web/../jp-assets/web",
            "Data",
        ] {
            assert!(directories_overlap("Data/jp-assets", same), "{same}");
            assert!(directories_overlap(same, "Data/jp-assets"), "{same}");
        }
        assert!(!directories_overlap("Data/web/jp-assets", absolute));
        assert!(!directories_overlap("Data/jp-assets-web", absolute));
    }

    #[cfg(unix)]
    #[test]
    fn a_directory_is_the_same_through_a_symbolic_link() {
        let dir = tempfile::tempdir().unwrap();
        let at = |path: &str| dir.path().join(path).to_str().unwrap().to_string();
        std::fs::create_dir_all(at("disk/exports")).unwrap();
        std::os::unix::fs::symlink(at("disk/exports"), at("link")).unwrap();
        assert!(directories_overlap(&at("link/jp"), &at("disk/exports/jp")));
        // `..` leaves the directory the link leads to, not the one it is in.
        assert!(directories_overlap(&at("link/../web"), &at("disk/web")));
        assert!(!directories_overlap(&at("link/../web"), &at("web")));
    }

    #[test]
    fn raw_bundle_sharing_needs_an_exporting_region_and_no_circle() {
        let config = |links: &[(&str, Option<&[&str]>)]| {
            let mut config = AppConfig::default();
            for (name, share_with) in links {
                let mut region = RegionConfig::default();
                region.export.raw_bundles =
                    share_with.map(|names| super::super::schema::RawBundleExportConfig {
                        share_with: names.iter().map(|name| (*name).to_string()).collect(),
                        ..Default::default()
                    });
                config.regions.insert((*name).to_string(), region);
            }
            config
        };
        let chain: &[(&str, Option<&[&str]>)] = &[
            ("jp", Some(&[])),
            ("en", Some(&["jp"])),
            ("tw", Some(&["jp", "en"])),
        ];
        config(chain).validate().unwrap();

        let circle: &[(&str, Option<&[&str]>)] = &[
            ("jp", Some(&["tw"])),
            ("en", Some(&["jp"])),
            ("tw", Some(&["en"])),
        ];
        let itself: &[(&str, Option<&[&str]>)] = &[("jp", Some(&["jp"]))];
        let unknown: &[(&str, Option<&[&str]>)] = &[("en", Some(&["jp"]))];
        let not_exporting: &[(&str, Option<&[&str]>)] = &[("en", Some(&["jp"])), ("jp", None)];
        for links in [circle, itself, unknown, not_exporting] {
            let error = config(links).validate().unwrap_err();
            assert!(error.to_string().contains("share_with"), "{error}");
        }
    }

    #[test]
    fn a_raw_bundle_platform_needs_url_templates_that_can_name_it() {
        let mut config: AppConfig = yaml_serde::from_str(
            "regions:
  jp:
    provider:
      kind: colorful_palette
      asset_info_url_template: 'https://info/{asset_version}/os/ios'
      asset_bundle_url_template: 'https://bundle/{platform}/{bundle_path}'
      profile: production
      profile_hashes: {}
    export:
      raw_bundles: {platform: android}
  en:
    platform: android
    export:
      raw_bundles: {share_with: [jp]}
",
        )
        .unwrap();
        let check = |config: &AppConfig| {
            validate_region_filter_regexes("jp", &config.regions["jp"])
                .and_then(|()| validate_raw_bundle_sharing(&config.regions))
        };
        let error = check(&config).unwrap_err().to_string();
        assert!(error.contains("raw_bundles.platform"), "{error}");

        let jp = config.regions.get_mut("jp").unwrap();
        jp.provider = RegionProviderConfig::Nuverse {
            asset_version_url: "https://version/{platform}".to_string(),
            app_version: String::new(),
            asset_info_url_template: "https://info/{platform}{asset_version}".to_string(),
            asset_bundle_url_template: "https://bundle/{bundle_path}".to_string(),
            required_cookies: false,
            cookie_bootstrap_url: None,
        };
        check(&config).unwrap();

        // Files of different platforms cannot be shared.
        config.regions.get_mut("en").unwrap().platform = GamePlatform::Ios;
        let error = check(&config).unwrap_err().to_string();
        assert!(error.contains("same platform"), "{error}");
    }

    #[test]
    fn rejects_unimplemented_pjsk_read_kinds() {
        // Model packages are exported as raw bundles (`export.raw_bundles`) and
        // Live2D clips use `motion3`. Accepting these names here would silently
        // drop every Animator/AnimationClip export.
        for (asset_type, kind) in [
            ("Animator", "pjsk_model_package"),
            ("AnimationClip", "pjsk_animation_clip_decoded"),
        ] {
            let mut config = AppConfig::default();
            config
                .backends
                .asset_studio
                .read_kinds
                .insert(asset_type.to_string(), kind.to_string());
            config.validate().unwrap_err();
        }
    }

    #[test]
    fn rejects_invalid_asset_studio_read_kind() {
        let mut config = AppConfig::default();
        config
            .backends
            .asset_studio
            .read_kinds
            .insert("Sprite".to_string(), "thumbnail".to_string());
        let err = config.validate().unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { ref field, ref value, .. }
                if field == "backends.asset_studio.read_kinds.Sprite" && value == "thumbnail"
        ));
    }

    #[test]
    fn rejects_invalid_cpu_budget_ratio() {
        for ratio in [0.0, -0.5, 1.5] {
            let mut config = AppConfig::default();
            config.resources.cpu.budget_ratio = ratio;
            let err = config.validate().unwrap_err();
            assert!(matches!(
                err,
                ConfigError::InvalidValue { ref field, .. }
                    if field == "resources.cpu.budget_ratio"
            ));
        }
    }

    #[test]
    fn validates_names_auth_crypto_filters_and_formats() {
        let mut config = AppConfig::default();
        config
            .regions
            .insert("JP".to_string(), RegionConfig::default());
        assert!(matches!(
            validate_region_names(&config),
            Err(ConfigError::InvalidRegionName(name)) if name == "JP"
        ));

        assert!(validate_auth_config(&AuthConfig::default()).is_ok());
        let mut auth = AuthConfig {
            enabled: true,
            ..AuthConfig::default()
        };
        assert!(validate_auth_config(&auth).is_err());
        auth.bearer_token = Some("token".to_string());
        assert!(validate_auth_config(&auth).is_ok());
        auth.bearer_token = None;
        auth.user_agent_prefix = Some("Haruki".to_string());
        assert!(validate_auth_config(&auth).is_ok());

        assert!(validate_aes_hex("key", "not-hex", &[16]).is_err());
        assert!(validate_aes_hex("key", "00", &[16]).is_err());
        assert!(validate_aes_hex("key", &"00".repeat(16), &[16]).is_ok());
        let crypto = CryptoConfig {
            aes_key_hex: Some("00".repeat(32)),
            aes_iv_hex: Some("00".repeat(16)),
        };
        assert!(validate_region_crypto("jp", &crypto).is_ok());

        let mut region = RegionConfig {
            enabled: true,
            ..RegionConfig::default()
        };
        region.filters.start_app = vec!["[".to_string()];
        assert!(validate_region_filter_regexes("jp", &region).is_err());
        region.filters.start_app = vec!["^start/".to_string()];
        region.filters.on_demand = vec!["^ondemand/".to_string()];
        region.filters.other = vec!["[".to_string()];
        assert!(validate_region_filter_regexes("jp", &region).is_err());
        region.filters.other = vec!["^sound/actionset/".to_string()];
        region.filters.skip = vec!["skip$".to_string()];
        region.filters.priority = vec!["priority".to_string()];
        region.export.raw_bundles = Some(super::super::schema::RawBundleExportConfig {
            include: vec!["^raw/".to_string()],
            exclude: vec!["tmp$".to_string()],
            share_by_name: vec!["^body/".to_string()],
            superseded: vec![super::super::schema::SupersededBundles {
                pattern: "^v1/".to_string(),
                by: "v2/".to_string(),
            }],
            ..Default::default()
        });
        assert!(validate_region_filter_regexes("jp", &region).is_ok());
        let good = region.export.raw_bundles.clone().unwrap();
        let invalid = || vec!["(".to_string()];
        let mut bad = [good.clone(), good.clone(), good.clone()];
        bad[0].exclude = invalid();
        bad[1].share_by_name = invalid();
        bad[2].superseded[0].pattern = "(".to_string();
        for raw_bundles in bad {
            region.export.raw_bundles = Some(raw_bundles);
            assert!(validate_region_filter_regexes("jp", &region).is_err());
        }

        let images = |yaml: &str| yaml_serde::from_str::<ImageExportConfig>(yaml).unwrap();
        let error = |yaml: &str| {
            let error = validate_image_export_config("jp", &images(yaml)).unwrap_err();
            error.to_string()
        };
        assert!(error("formats: []").contains("images.formats"));
        assert!(error("rules: [{pattern: '('}]").contains("rules[0].pattern"));
        assert!(error("rules: [{pattern: a, formats: []}]").contains("rules[0].formats"));
        for rule in ["webp_quality: 0", "webp_quality: 85, webp_lossless: true"] {
            let error = error(&format!("rules: [{{pattern: a, {rule}}}]"));
            assert!(error.contains("rules[0].webp_quality"), "{error}");
        }
        let good = "rules: [{pattern: a}, {pattern: b, formats: [webp], webp_quality: 85}]";
        assert!(validate_image_export_config("jp", &images(good)).is_ok());
        let backend = ImageBackendConfig {
            webp_quality: 101,
            ..ImageBackendConfig::default()
        };
        assert!(validate_image_backend(&backend).is_err());
        assert!(validate_video_export_config(
            "jp",
            &VideoExportConfig {
                formats: vec![],
                ..VideoExportConfig::default()
            }
        )
        .is_err());
        for (crf, valid) in [(0, false), (1, true), (18, true), (51, true), (52, false)] {
            let video: VideoExportConfig = yaml_serde::from_str(&format!("crf: {crf}")).unwrap();
            let result = validate_video_export_config("jp", &video);
            assert_eq!(result.is_ok(), valid, "{crf}");
        }
        assert!(
            validate_audio_export_config("jp", &AudioExportConfig { formats: vec![] }).is_err()
        );

        assert!(validate_asset_studio_read_kinds(&BTreeMap::from([(
            "".to_string(),
            "auto".to_string(),
        )]))
        .is_err());
        assert_eq!(
            normalize_asset_studio_image_format(" RAW_RGBA ").unwrap(),
            "raw_rgba"
        );
        warn_media_fallback_backend_options(&MediaBackendConfig {
            backend: MediaBackend::Cli,
            ..MediaBackendConfig::default()
        });
        warn_media_fallback_backend_options(&MediaBackendConfig {
            backend: MediaBackend::Auto,
            ..MediaBackendConfig::default()
        });
    }
}
