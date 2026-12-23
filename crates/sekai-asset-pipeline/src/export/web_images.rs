//! Lossy WebP copies of exported images, for web pages.
//!
//! They are made from the PNG file instead of the decoded texture. That costs a
//! decode, and lets an image that was exported long ago get its copy the same
//! way as a new one, with the same bytes.

use std::io::Read;
use std::path::Path;

use crate::{ExportPipelineError, PendingFile, WebpEncoding};

use super::images::{decode_image_payload_bytes, encode_webp};
use super::limits::acquire_cpu_budget_permit_blocking;

/// Writes the copy of `png` to `webp`. It gets the modification time of `png`,
/// which tells it from the copy of an image that has changed since.
pub fn write_web_image(
    png: &Path,
    webp: &Path,
    quality: u8,
    cpu_budget: usize,
) -> Result<(), ExportPipelineError> {
    let read = || {
        let mut file = std::fs::File::open(png)?;
        let modified = file.metadata()?.modified()?;
        let mut content = Vec::new();
        file.read_to_end(&mut content)?;
        Ok((content, modified))
    };
    let (content, modified) = read().map_err(io_error_at(png))?;
    let encoded = {
        let _cpu_permit = acquire_cpu_budget_permit_blocking(cpu_budget)?.permit;
        let image = decode_image_payload_bytes(&content, png)?.into_rgba8();
        let (width, height) = image.dimensions();
        let encoding = WebpEncoding::Lossy { quality };
        encode_webp(image.as_raw(), width, height, encoding).map_err(|source| {
            ExportPipelineError::Image {
                path: webp.to_path_buf(),
                source,
            }
        })?
    };
    let write = || {
        std::fs::create_dir_all(webp.parent().unwrap_or(Path::new(".")))?;
        let pending = PendingFile::new(webp);
        std::fs::write(pending.path(), encoded)?;
        std::fs::File::options()
            .append(true)
            .open(pending.path())?
            .set_modified(modified)?;
        // Not `commit`: that keeps a file with the same content, and its time.
        std::fs::rename(pending.path(), webp)
    };
    write().map_err(io_error_at(webp))
}

fn io_error_at(path: &Path) -> impl FnOnce(std::io::Error) -> ExportPipelineError + '_ {
    |source| ExportPipelineError::Io {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::{Duration, SystemTime};

    use crate::PngCompression;

    fn write_png(path: &Path, color: [u8; 4], modified: SystemTime) {
        let pixels = color.repeat(8 * 8);
        let png = super::super::encode_png(&pixels, 8, 8, PngCompression::Fast).unwrap();
        std::fs::write(path, png).unwrap();
        let file = std::fs::File::options().append(true).open(path).unwrap();
        file.set_modified(modified).unwrap();
    }

    #[test]
    fn a_copy_has_the_image_and_its_time() {
        let dir = tempfile::tempdir().unwrap();
        let png = dir.path().join("a.png");
        let webp = dir.path().join("web/deep/a.webp");
        let old = SystemTime::now() - Duration::from_secs(3600);
        write_png(&png, [200, 40, 40, 255], old);
        write_web_image(&png, &webp, 85, 1).unwrap();
        let modified = |path: &Path| std::fs::metadata(path).unwrap().modified().unwrap();
        assert_eq!(modified(&webp), modified(&png));
        let pixel = *image::open(&webp).unwrap().to_rgba8().get_pixel(4, 4);
        assert!(
            pixel[0].abs_diff(200) < 8 && pixel[1].abs_diff(40) < 8,
            "{pixel:?}"
        );

        // Another name of the copy keeps what it had.
        let other = dir.path().join("other.webp");
        std::fs::hard_link(&webp, &other).unwrap();
        let before = std::fs::read(&other).unwrap();
        write_png(&png, [40, 40, 200, 255], SystemTime::now());
        write_web_image(&png, &webp, 85, 1).unwrap();
        assert_eq!(std::fs::read(&other).unwrap(), before);
        assert_ne!(std::fs::read(&webp).unwrap(), before);
        assert_eq!(modified(&webp), modified(&png));
        let left = std::fs::read_dir(webp.parent().unwrap()).unwrap();
        assert_eq!(left.count(), 1, "no temporary file stays");
    }

    #[test]
    fn what_is_no_image_gets_no_copy() {
        let dir = tempfile::tempdir().unwrap();
        let (png, webp) = (dir.path().join("a.png"), dir.path().join("a.webp"));
        let missing = write_web_image(&png, &webp, 85, 1).unwrap_err();
        assert!(matches!(missing, ExportPipelineError::Io { .. }));
        std::fs::write(&png, "text").unwrap();
        assert!(write_web_image(&png, &webp, 85, 1).is_err());
        assert!(!webp.exists());
    }
}
