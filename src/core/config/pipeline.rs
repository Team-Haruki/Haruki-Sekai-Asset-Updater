//! Converts Haruki's service configuration into the narrow shared pipeline view.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};

use regex::Regex;

use crate::core::config::{
    AppConfig, AudioOutputFormat, ImageBackendConfig, ImageExportConfig, ImageOutputFormat,
    ImagePngCompression, ImageRuleConfig, MediaBackend, RegionConfig, VideoOutputFormat,
};
use sekai_asset_pipeline::{
    AcbExportOptions, AssetStudioOptions, AudioExportOptions, AudioFormat, BackendsOptions,
    ConcurrencyOptions, CpuResourceOptions, CpuThrottleOptions, ExecutionOptions, HcaExportOptions,
    ImageEncodingOptions, ImageExportOptions, ImageFormat, ImageRule,
    MediaBackend as PipelineMediaBackend, MediaOptions, MemoryResourceOptions, PipelineOptions,
    PipelineRegionOptions, PngCompression, RegionExportOptions, RegionRuntimeOptions,
    ResourceOptions, RetryOptions, UsmExportOptions, VideoExportOptions, VideoFormat, WebpEncoding,
};

pub fn pipeline_options(app_config: &AppConfig, region: &RegionConfig) -> PipelineOptions {
    let concurrency = app_config.effective_concurrency();
    PipelineOptions {
        backends: BackendsOptions {
            asset_studio: AssetStudioOptions {
                read_batch_size: app_config.backends.asset_studio.read_batch_size,
                image_format: app_config.backends.asset_studio.image_format.clone(),
                read_kinds: app_config.backends.asset_studio.read_kinds.clone(),
            },
            media: MediaOptions {
                backend: map_media_backend(app_config.backends.media.backend),
                ffmpeg_path: app_config.backends.media.ffmpeg_path.clone(),
            },
            image: ImageEncodingOptions {
                png_compression: map_png_compression(app_config.backends.image.png_compression),
                webp: webp_encoding(&app_config.backends.image, None),
                jpeg_quality: app_config.backends.image.jpeg_quality,
            },
        },
        resources: ResourceOptions {
            cpu: CpuResourceOptions {
                throttle: CpuThrottleOptions {
                    enabled: app_config.resources.cpu.throttle.enabled,
                    sample_ms: app_config.resources.cpu.throttle.sample_ms,
                },
            },
            memory: MemoryResourceOptions {
                max_in_flight_bundle_bytes: app_config.resources.memory.max_in_flight_bundle_bytes,
            },
        },
        execution: ExecutionOptions {
            retry: RetryOptions {
                attempts: app_config.execution.retry.attempts,
                initial_backoff_ms: app_config.execution.retry.initial_backoff_ms,
                max_backoff_ms: app_config.execution.retry.max_backoff_ms,
            },
        },
        concurrency: ConcurrencyOptions {
            auto_tune: concurrency.auto_tune,
            download: concurrency.download,
            upload: concurrency.upload,
            post_process: concurrency.post_process,
            acb: concurrency.acb,
            usm: concurrency.usm,
            hca: concurrency.hca,
            media_encode: concurrency.media_encode,
            audio_encode: concurrency.audio_encode,
            video_encode: concurrency.video_encode,
            images: concurrency.images,
        },
        cpu_budget: app_config.effective_cpu_budget(),
        region: PipelineRegionOptions {
            runtime: RegionRuntimeOptions {
                unity_version: region.runtime.unity_version.clone(),
            },
            export: RegionExportOptions {
                by_category: region.export.by_category,
                asset_studio_types: region.export.asset_studio_types.clone(),
                usm: UsmExportOptions {
                    export: region.export.usm.export,
                    decode: region.export.usm.decode,
                },
                acb: AcbExportOptions {
                    export: region.export.acb.export,
                    decode: region.export.acb.decode,
                },
                hca: HcaExportOptions {
                    decode: region.export.hca.decode,
                },
                images: ImageExportOptions {
                    formats: region
                        .export
                        .images
                        .output_formats()
                        .into_iter()
                        .map(map_image_format)
                        .collect(),
                    rules: image_rules(&app_config.backends.image, &region.export.images),
                },
                video: VideoExportOptions {
                    formats: region
                        .export
                        .video
                        .output_formats()
                        .into_iter()
                        .map(map_video_format)
                        .collect(),
                    direct_mp4: region.export.video.direct_mp4,
                    crf: region.export.video.crf,
                },
                audio: AudioExportOptions {
                    formats: region
                        .export
                        .audio
                        .output_formats()
                        .into_iter()
                        .map(map_audio_format)
                        .collect(),
                },
            },
        },
    }
}

fn map_media_backend(value: MediaBackend) -> PipelineMediaBackend {
    match value {
        MediaBackend::Auto => PipelineMediaBackend::Auto,
        MediaBackend::Ffi => PipelineMediaBackend::Ffi,
        MediaBackend::Cli => PipelineMediaBackend::Cli,
    }
}

fn map_png_compression(value: ImagePngCompression) -> PngCompression {
    match value {
        ImagePngCompression::Fast => PngCompression::Fast,
        ImagePngCompression::Default => PngCompression::Default,
        ImagePngCompression::Best => PngCompression::Best,
        ImagePngCompression::Oxipng => PngCompression::Oxipng,
    }
}

fn webp_encoding(backend: &ImageBackendConfig, rule: Option<&ImageRuleConfig>) -> WebpEncoding {
    let quality = rule.and_then(|rule| rule.webp_quality);
    let is_lossless = rule
        .and_then(|rule| rule.webp_lossless)
        .unwrap_or(quality.is_none() && backend.webp_lossless);
    if is_lossless {
        WebpEncoding::Lossless
    } else {
        let quality = quality.unwrap_or(backend.webp_quality);
        WebpEncoding::Lossy { quality }
    }
}

fn image_rules(backend: &ImageBackendConfig, images: &ImageExportConfig) -> Vec<ImageRule> {
    let rules = images.rules.iter().filter_map(|rule| {
        let formats = rule.output_formats(images).into_iter();
        Some(ImageRule {
            pattern: compiled(&rule.pattern)?,
            formats: formats.map(map_image_format).collect(),
            webp: webp_encoding(backend, Some(rule)),
        })
    });
    rules.collect()
}

/// The options are made for every bundle, so a pattern is compiled only once.
/// `None` for one that the validation has refused.
pub(crate) fn compiled(pattern: &str) -> Option<Regex> {
    static PATTERNS: LazyLock<Mutex<HashMap<String, Regex>>> = LazyLock::new(Mutex::default);

    let mut patterns = PATTERNS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(regex) = patterns.get(pattern) {
        return Some(regex.clone());
    }
    let regex = Regex::new(pattern).ok()?;
    patterns.insert(pattern.to_string(), regex.clone());
    Some(regex)
}

fn map_image_format(value: ImageOutputFormat) -> ImageFormat {
    match value {
        ImageOutputFormat::Png => ImageFormat::Png,
        ImageOutputFormat::Jpg => ImageFormat::Jpg,
        ImageOutputFormat::Webp => ImageFormat::Webp,
    }
}

fn map_video_format(value: VideoOutputFormat) -> VideoFormat {
    match value {
        VideoOutputFormat::M2v => VideoFormat::M2v,
        VideoOutputFormat::Mp4 => VideoFormat::Mp4,
    }
}

fn map_audio_format(value: AudioOutputFormat) -> AudioFormat {
    match value {
        AudioOutputFormat::Wav => AudioFormat::Wav,
        AudioOutputFormat::Flac => AudioFormat::Flac,
        AudioOutputFormat::Mp3 => AudioFormat::Mp3,
    }
}

#[cfg(test)]
mod tests {
    use super::pipeline_options;
    use crate::core::config::{AppConfig, ImageOutputFormat, ImagePngCompression, RegionConfig};
    use sekai_asset_pipeline::{ImageFormat, PngCompression, WebpEncoding};

    #[test]
    fn projection_keeps_only_effective_pipeline_values() {
        let mut app_config = AppConfig::default();
        app_config.backends.asset_studio.read_batch_size = 17;
        app_config.backends.image.png_compression = ImagePngCompression::Oxipng;
        let mut region = RegionConfig::default();
        region.runtime.unity_version = "2022.3.21f1".to_string();
        region.export.images.formats = vec![ImageOutputFormat::Webp, ImageOutputFormat::Webp];

        let options = pipeline_options(&app_config, &region);

        assert_eq!(options.backends.asset_studio.read_batch_size, 17);
        let png_compression = options.backends.image.png_compression;
        assert_eq!(png_compression, PngCompression::Oxipng);
        assert_eq!(options.region.runtime.unity_version, "2022.3.21f1");
        assert_eq!(
            options.region.export.images.output_formats(),
            vec![ImageFormat::Webp]
        );
    }

    #[test]
    fn image_rules_override_the_formats_and_the_webp_encoding() {
        let mut app_config = AppConfig::default();
        let mut region = RegionConfig::default();
        region.export.images = yaml_serde::from_str(
            "
            formats: [png]
            rules:
              - {pattern: ^lossy$, formats: [png, webp, webp], webp_quality: 60}
              - {pattern: ^default$, formats: [webp]}
              - {pattern: ^lossless$, formats: [webp], webp_lossless: true}
              - {pattern: '('}
            ",
        )
        .unwrap();
        let rules = |app_config: &AppConfig| {
            let rules = pipeline_options(app_config, &region)
                .region
                .export
                .images
                .rules;
            let rules = rules.into_iter();
            rules
                .map(|rule| (rule.pattern.to_string(), rule.formats, rule.webp))
                .collect::<Vec<_>>()
        };
        let rule = |pattern: &str, formats: &[ImageFormat], webp| {
            (pattern.to_string(), formats.to_vec(), webp)
        };
        let (webp, png) = (ImageFormat::Webp, ImageFormat::Png);
        let lossy = |quality| WebpEncoding::Lossy { quality };
        let first = rule("^lossy$", &[png, webp], lossy(60));
        let last = rule("^lossless$", &[webp], WebpEncoding::Lossless);
        let expected = |default| {
            [
                first.clone(),
                rule("^default$", &[webp], default),
                last.clone(),
            ]
        };
        assert_eq!(rules(&app_config), expected(WebpEncoding::Lossless));

        app_config.backends.image.webp_lossless = false;
        assert_eq!(rules(&app_config), expected(lossy(85)));
        let options = pipeline_options(&app_config, &region);
        assert_eq!(options.backends.image.webp, lossy(85));
    }
}
