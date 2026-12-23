//! Decoding and encoding images.

use tempfile::tempdir;

use crate::{
    ImageEncodingOptions as ImageBackendConfig, ImageFormat as ImageOutputFormat, ImageRule,
    WebpEncoding,
};

use super::super::images::{
    convert_image_to_png, convert_native_surrogate_images_to_png, decode_image_payload_bytes,
    encode_dynamic_image, encode_native_rgba_ir, encode_png, handle_png_conversion,
    parse_native_rgba_ir_payload, write_dynamic_image_to_image_file, write_encoded_image,
};
use super::super::types::{
    DecodedRgbaSurface, UNITY_ENGINE_DEFAULT_IMAGE_FORMAT, UNITY_ENGINE_FAST_IMAGE_FORMAT,
    UNITY_ENGINE_IMAGE_SURROGATE_FORMAT,
};
use super::support::*;

#[test]
fn png_files_are_converted_to_webp() {
    let dir = tempdir().unwrap();
    let png = dir.path().join("sample.png");
    let image = image::RgbaImage::from_pixel(2, 3, image::Rgba([255, 0, 0, 255]));
    image.save(&png).unwrap();

    let mut region = processing_pipeline_options().region;
    region.export.images.formats = vec![ImageOutputFormat::Webp];

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let generated = runtime
        .block_on(handle_png_conversion(
            dir.path(),
            dir.path(),
            &[],
            &region,
            &ImageBackendConfig::default(),
            2,
            2,
            false,
        ))
        .unwrap();

    let webp = dir.path().join("sample.webp");
    assert_eq!(generated, vec![webp.clone()]);
    assert!(!png.exists());
    assert!(webp.exists());

    let decoded = image::ImageReader::open(&webp).unwrap().decode().unwrap();
    assert_eq!(decoded.width(), 2);
    assert_eq!(decoded.height(), 3);
}

/// Transparent on the left, a gradient on the right.
fn picture() -> image::RgbaImage {
    image::RgbaImage::from_fn(64, 64, |x, y| {
        let alpha = if x < 32 { 0 } else { 255 };
        image::Rgba([(x * 4) as u8, (y * 4) as u8, 90, alpha])
    })
}

fn rule(pattern: &str, formats: &[ImageOutputFormat], webp: WebpEncoding) -> ImageRule {
    ImageRule {
        pattern: regex::Regex::new(pattern).unwrap(),
        formats: formats.to_vec(),
        webp,
    }
}

#[test]
fn webp_is_lossless_or_smaller() {
    let image = image::DynamicImage::ImageRgba8(picture());
    let encode = |webp| {
        let backend = ImageBackendConfig {
            webp,
            ..Default::default()
        };
        let target = std::path::Path::new("a.webp");
        encode_dynamic_image(&image, target, ImageOutputFormat::Webp, &backend).unwrap()
    };
    let decode = |bytes: &[u8]| image::load_from_memory(bytes).unwrap().to_rgba8();

    // Also what a transparent pixel hides.
    assert_eq!(decode(&encode(WebpEncoding::Lossless)), picture());

    let good = encode(WebpEncoding::Lossy { quality: 90 });
    let small = encode(WebpEncoding::Lossy { quality: 10 });
    assert!(small.len() < good.len());
    let decoded = decode(&good);
    for (x, y, pixel) in picture().enumerate_pixels() {
        let theirs = decoded.get_pixel(x, y);
        assert_eq!(theirs[3], pixel[3]);
        let is_close = (0..3).all(|channel| theirs[channel].abs_diff(pixel[channel]) < 40);
        assert!(pixel[3] == 0 || is_close, "{theirs:?} for {pixel:?}");
    }

    // One pixel more than libwebp takes.
    let wide = image::RgbaImage::from_pixel(16384, 1, image::Rgba([1, 2, 3, 0]));
    let wide = image::DynamicImage::ImageRgba8(wide);
    for webp in [WebpEncoding::Lossless, WebpEncoding::Lossy { quality: 85 }] {
        let backend = ImageBackendConfig {
            webp,
            ..Default::default()
        };
        let target = std::path::Path::new("wide.webp");
        let encoded = encode_dynamic_image(&wide, target, ImageOutputFormat::Webp, &backend);
        // The decoder of the `image` crate reads this width as 0.
        let decoded = webp::Decoder::new(&encoded.unwrap()).decode().unwrap();
        assert_eq!((decoded.width(), decoded.height()), (16384, 1));
        assert_eq!(&*decoded, wide.as_bytes());
    }

    let empty = image::DynamicImage::ImageRgba8(image::RgbaImage::new(0, 0));
    let target = std::path::Path::new("empty.webp");
    let backend = ImageBackendConfig::default();
    let error = encode_dynamic_image(&empty, target, ImageOutputFormat::Webp, &backend);
    assert!(error.unwrap_err().to_string().contains("empty.webp"));
}

#[test]
fn the_first_matching_rule_decides_about_an_image() {
    let (png, webp) = (ImageOutputFormat::Png, ImageOutputFormat::Webp);
    let lossy = WebpEncoding::Lossy { quality: 85 };
    let mut images = processing_pipeline_options().region.export.images;
    images.rules = vec![
        rule(
            "^startapp/thumbnail/costume/[^/]+$",
            &[png, webp, webp],
            lossy,
        ),
        rule("^startapp/", &[webp], WebpEncoding::Lossless),
    ];
    let root = std::path::Path::new("out/jp-assets");
    let outputs = |path: &str| {
        let encoding = ImageBackendConfig::default();
        let (formats, encoding) = images.outputs_for(root, &root.join(path), &encoding);
        (formats, encoding.webp)
    };
    let thumbnail = outputs("startapp/thumbnail/costume/body_01.png");
    assert_eq!(thumbnail, (vec![png, webp], lossy));
    let other = outputs("startapp/thumbnail/chara/01.png");
    assert_eq!(other, (vec![webp], WebpEncoding::Lossless));
    // The directory above the region's is not part of the path.
    assert_eq!(outputs("jp-assets/startapp/a.png").0, [png]);
}

#[test]
fn rules_apply_to_png_files_that_other_steps_left() {
    let dir = tempdir().unwrap();
    let path = |name: &str| dir.path().join(name);
    for folder in ["thumbnail", "card"] {
        std::fs::create_dir(path(folder)).unwrap();
    }
    for name in ["thumbnail/a.png", "thumbnail/b.png", "card/a.png"] {
        picture().save(path(name)).unwrap();
    }
    // The export has already written both files of this one.
    std::fs::write(path("thumbnail/b.webp"), b"written").unwrap();
    let mut region = processing_pipeline_options().region;
    let (png, webp) = (ImageOutputFormat::Png, ImageOutputFormat::Webp);
    region.export.images.rules = vec![
        rule("^thumbnail/", &[png, webp], WebpEncoding::Lossless),
        rule("^card/", &[webp], WebpEncoding::Lossless),
    ];
    let exported = [
        "thumbnail/a.png",
        "thumbnail/b.png",
        "thumbnail/b.webp",
        "card/a.png",
    ];
    let mut generated = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(handle_png_conversion(
            dir.path(),
            &path("card"),
            &exported.map(path),
            &region,
            &ImageBackendConfig::default(),
            2,
            2,
            true,
        ))
        .unwrap();
    generated.sort();

    assert_eq!(generated, [path("card/a.webp"), path("thumbnail/a.webp")]);
    assert!(path("thumbnail/a.png").exists() && !path("card/a.png").exists());
    assert_eq!(std::fs::read(path("thumbnail/b.webp")).unwrap(), b"written");
}

#[test]
fn unity_engine_default_image_format_preserves_alpha() {
    assert_eq!(UNITY_ENGINE_DEFAULT_IMAGE_FORMAT, "raw_rgba");
    assert_eq!(
        UNITY_ENGINE_FAST_IMAGE_FORMAT,
        UNITY_ENGINE_DEFAULT_IMAGE_FORMAT
    );
    assert_eq!(UNITY_ENGINE_IMAGE_SURROGATE_FORMAT, "bmp");
}

/// `write_rgba_ir` flipped rows while serialising a `Texture2D`; that flip now
/// happens on the surface instead. Pinning it against the library's own output
/// keeps the two from drifting.
#[test]
fn surface_flip_matches_the_serialised_row_order() {
    let width = 3u32;
    let height = 4u32;
    let pixels: Vec<u8> = (0..(width * height * 4) as usize)
        .map(|index| (index % 253) as u8)
        .collect();

    let mut serialised = Vec::new();
    unity_rs_core::texture::write_rgba_ir(
        &unity_rs_core::texture::RgbaImage {
            width,
            height,
            pixels: pixels.clone(),
        },
        &mut serialised,
    )
    .unwrap();

    let mut surface = DecodedRgbaSurface {
        width,
        height,
        pixels,
    };
    surface.flip_vertically();

    assert_eq!(
        &serialised[super::super::types::UNITY_ENGINE_RGBA_IR_HEADER_LEN..],
        surface.pixels.as_slice()
    );
}

#[test]
fn native_surrogate_bmp_is_converted_to_png() {
    let dir = tempdir().unwrap();
    let bmp = dir.path().join("sample.bmp");
    let image = image::RgbaImage::from_pixel(3, 2, image::Rgba([0, 255, 0, 255]));
    image
        .save_with_format(&bmp, image::ImageFormat::Bmp)
        .unwrap();

    let generated = convert_native_surrogate_images_to_png(dir.path(), &[], 2, 2, false).unwrap();

    let png = dir.path().join("sample.png");
    assert_eq!(generated, vec![png.clone()]);
    assert!(!bmp.exists());
    assert!(png.exists());

    let decoded = image::ImageReader::open(&png).unwrap().decode().unwrap();
    assert_eq!(decoded.width(), 3);
    assert_eq!(decoded.height(), 2);
}

#[test]
fn scoped_native_surrogate_conversion_ignores_unlisted_bmp_files() {
    let dir = tempdir().unwrap();
    let own_bmp = dir.path().join("own.bmp");
    let other_bmp = dir.path().join("other.bmp");
    let image = image::RgbaImage::from_pixel(1, 1, image::Rgba([0, 255, 0, 255]));
    image
        .save_with_format(&own_bmp, image::ImageFormat::Bmp)
        .unwrap();
    image
        .save_with_format(&other_bmp, image::ImageFormat::Bmp)
        .unwrap();

    let generated = convert_native_surrogate_images_to_png(
        dir.path(),
        std::slice::from_ref(&own_bmp),
        2,
        2,
        true,
    )
    .unwrap();

    assert_eq!(generated, vec![dir.path().join("own.png")]);
    assert!(!own_bmp.exists());
    assert!(other_bmp.exists());
    assert!(!dir.path().join("other.png").exists());
}

#[test]
fn surrogate_conversion_sniffs_png_payload_with_bmp_extension() {
    let dir = tempdir().unwrap();
    let disguised = dir.path().join("disguised.bmp");
    let image = image::RgbaImage::from_pixel(2, 2, image::Rgba([0, 255, 0, 255]));
    image
        .save_with_format(&disguised, image::ImageFormat::Png)
        .unwrap();

    let generated = convert_native_surrogate_images_to_png(
        dir.path(),
        std::slice::from_ref(&disguised),
        1,
        1,
        true,
    )
    .unwrap();

    let png = dir.path().join("disguised.png");
    assert_eq!(generated, vec![png.clone()]);
    assert!(png.exists());
    assert!(!disguised.exists());
}

#[test]
fn image_codecs_cover_all_formats_compressions_and_native_row_layouts() {
    let dir = tempdir().unwrap();
    let target = dir.path().join("image.out");
    let image =
        image::DynamicImage::ImageLuma8(image::GrayImage::from_pixel(3, 2, image::Luma([127])));
    let backend = ImageBackendConfig::default();

    for (format, magic) in [
        (ImageOutputFormat::Png, b"\x89PNG".as_slice()),
        (ImageOutputFormat::Jpg, b"\xff\xd8".as_slice()),
        (ImageOutputFormat::Webp, b"RIFF".as_slice()),
    ] {
        let encoded = encode_dynamic_image(&image, &target, format, &backend).unwrap();
        assert!(encoded.starts_with(magic));
        let output = dir.path().join(format!("written.{format:?}"));
        write_encoded_image(&output, &encoded).unwrap();
        assert!(!std::fs::read(output).unwrap().is_empty());
    }

    let rgba = unity_rs_core::texture::RgbaImage {
        width: 2,
        height: 2,
        pixels: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
    };
    let mut contiguous = Vec::new();
    unity_rs_core::texture::write_rgba_ir(&rgba, &mut contiguous).unwrap();
    let parsed = parse_native_rgba_ir_payload(&contiguous, &target).unwrap();
    for format in [
        ImageOutputFormat::Png,
        ImageOutputFormat::Jpg,
        ImageOutputFormat::Webp,
    ] {
        assert!(!encode_native_rgba_ir(&parsed, &target, format, &backend)
            .unwrap()
            .is_empty());
    }
    assert_eq!(
        decode_image_payload_bytes(&contiguous, &target)
            .unwrap()
            .width(),
        2
    );

    let mut padded = contiguous[..super::super::types::UNITY_ENGINE_RGBA_IR_HEADER_LEN].to_vec();
    padded[24..28].copy_from_slice(&12_u32.to_le_bytes());
    padded.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    padded.extend_from_slice(&[0; 4]);
    padded.extend_from_slice(&[9, 10, 11, 12, 13, 14, 15, 16]);
    padded.extend_from_slice(&[0; 4]);
    let padded = parse_native_rgba_ir_payload(&padded, &target).unwrap();
    assert_eq!(
        super::super::images::native_rgba_ir_contiguous_pixels(&padded).as_ref(),
        rgba.pixels
    );

    for format in [
        ImageOutputFormat::Png,
        ImageOutputFormat::Jpg,
        ImageOutputFormat::Webp,
    ] {
        let output = dir.path().join(format!("file.{format:?}"));
        write_dynamic_image_to_image_file(&image, &output, format, &backend).unwrap();
        assert!(output.exists());
    }
}

#[test]
fn image_conversion_reports_invalid_inputs_and_handles_empty_work() {
    let dir = tempdir().unwrap();
    let target = dir.path().join("bad.rgba");
    assert!(parse_native_rgba_ir_payload(b"short", &target).is_err());

    let rgba = unity_rs_core::texture::RgbaImage {
        width: 1,
        height: 1,
        pixels: vec![1, 2, 3, 4],
    };
    let mut payload = Vec::new();
    unity_rs_core::texture::write_rgba_ir(&rgba, &mut payload).unwrap();
    let mut invalid_magic = payload.clone();
    invalid_magic[0] ^= 0xff;
    assert!(parse_native_rgba_ir_payload(&invalid_magic, &target).is_err());
    let mut invalid_format = payload.clone();
    invalid_format[28..32].copy_from_slice(&99_u32.to_le_bytes());
    assert!(parse_native_rgba_ir_payload(&invalid_format, &target).is_err());
    let mut invalid_stride = payload.clone();
    invalid_stride[24..28].copy_from_slice(&3_u32.to_le_bytes());
    assert!(parse_native_rgba_ir_payload(&invalid_stride, &target).is_err());
    assert!(parse_native_rgba_ir_payload(&payload[..payload.len() - 1], &target).is_err());
    assert!(decode_image_payload_bytes(b"not an image", &target).is_err());
    assert!(convert_image_to_png(&target, &dir.path().join("bad.png")).is_err());
    assert!(
        convert_native_surrogate_images_to_png(&dir.path().join("missing"), &[], 1, 1, false)
            .unwrap()
            .is_empty()
    );

    let png = dir.path().join("keep.png");
    image::RgbaImage::from_pixel(1, 1, image::Rgba([0, 0, 0, 255]))
        .save(&png)
        .unwrap();
    let mut region = processing_pipeline_options().region;
    region.export.images.formats = vec![ImageOutputFormat::Png, ImageOutputFormat::Jpg];
    let generated = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(handle_png_conversion(
            dir.path(),
            dir.path(),
            &[],
            &region,
            &ImageBackendConfig::default(),
            1,
            1,
            false,
        ))
        .unwrap();
    assert!(png.exists());
    assert_eq!(generated, vec![dir.path().join("keep.jpg")]);
}

#[test]
fn every_png_compression_keeps_the_pixels_and_the_channels() {
    let image = image::RgbaImage::from_fn(96, 64, |x, y| {
        let shade = (x * 2 + y) as u8;
        image::Rgba([shade, shade / 2, (x ^ y) as u8, 255])
    });
    let encode = |compression| encode_png(image.as_raw(), 96, 64, compression).unwrap();
    let fast = encode(crate::PngCompression::Fast);
    for compression in [
        crate::PngCompression::Default,
        crate::PngCompression::Best,
        crate::PngCompression::Oxipng,
    ] {
        let encoded = encode(compression);
        assert!(encoded.len() < fast.len(), "{compression:?}");
        let decoded = image::load_from_memory(&encoded).unwrap();
        // An opaque image would do with three.
        assert_eq!(decoded.color(), image::ColorType::Rgba8, "{compression:?}");
        assert_eq!(decoded.as_rgba8().unwrap(), &image, "{compression:?}");
        assert_eq!(encode(compression), encoded, "{compression:?}");
    }
    assert!(encode_png(&[0; 3], 1, 1, crate::PngCompression::Oxipng).is_err());
}

#[test]
fn oxipng_keeps_the_colour_of_transparent_pixels() {
    let image = image::RgbaImage::from_fn(32, 32, |x, y| {
        image::Rgba([x as u8 * 7, y as u8 * 5, 90, if x < y { 0 } else { 200 }])
    });
    let encoded = encode_png(image.as_raw(), 32, 32, crate::PngCompression::Oxipng).unwrap();
    let decoded = image::load_from_memory(&encoded).unwrap();
    assert_eq!(decoded.as_rgba8().unwrap(), &image);
}

#[test]
fn an_image_without_pixels_is_an_error_with_its_path() {
    let dir = tempdir().unwrap();
    let output = dir.path().join("empty.png");
    let image = image::DynamicImage::new_rgba8(0, 0);
    for compression in [crate::PngCompression::Fast, crate::PngCompression::Oxipng] {
        let options = ImageBackendConfig {
            png_compression: compression,
            ..Default::default()
        };
        let error =
            write_dynamic_image_to_image_file(&image, &output, ImageOutputFormat::Png, &options)
                .unwrap_err();
        assert!(error.to_string().contains("empty.png"), "{error}");
        assert!(!output.exists());
    }
}
