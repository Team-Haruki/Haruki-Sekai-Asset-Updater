//! Tells whether an object already holds the content of a file.
//!
//! A changed bundle is exported as a whole, and most of its files are the same as
//! before. Asking for an object costs the storage much less than writing it again.

use std::io::Read;
use std::path::Path;

use md5::{Digest, Md5};
use opendal::{ErrorKind, Operator};

/// Compares size, content type and content. `false` whenever something is not known:
/// then the file is uploaded, as without this check.
///
/// `part_size` is the size of the parts that larger files are uploaded in.
pub(super) async fn is_unchanged(
    operator: &Operator,
    remote_path: &str,
    file_path: &Path,
    file_len: u64,
    content_type: &str,
    part_size: usize,
) -> bool {
    let object = match operator.stat(remote_path).await {
        Ok(object) => object,
        Err(error) => {
            if error.kind() != ErrorKind::NotFound {
                tracing::debug!(
                    path = %remote_path,
                    %error,
                    "stored object could not be compared, uploading the file"
                );
            }
            return false;
        }
    };
    if object.content_length() != file_len || object.content_type() != Some(content_type) {
        return false;
    }
    let Some(stored) = object.etag().map(|etag| etag.trim_matches('"').to_string()) else {
        return false;
    };
    // An upload in parts has their number behind the hash.
    let part_size = stored.contains('-').then_some(part_size);
    let path = file_path.to_path_buf();
    let local = tokio::task::spawn_blocking(move || {
        std::fs::File::open(path).and_then(|file| content_etag(file, part_size))
    });
    // A file that cannot be read fails in the upload, which names it.
    matches!(local.await, Ok(Ok(local)) if local == stored)
}

/// The hash behind an `ETag`. S3 prescribes MD5; it only tells a file from its previous
/// version here and protects nothing.
fn etag_hash() -> Md5 {
    Md5::new() // NOSONAR
}

/// The `ETag` that S3 gives to this content: its MD5, or with parts the MD5 of their
/// MD5s and their number.
fn content_etag(mut content: impl Read, part_size: Option<usize>) -> std::io::Result<String> {
    let mut buffer = vec![0u8; 256 * 1024];
    let mut parts = etag_hash();
    let mut count = 0usize;
    loop {
        let mut left = part_size.unwrap_or(usize::MAX);
        let mut part = etag_hash();
        let mut part_len = 0usize;
        while left > 0 {
            let want = left.min(buffer.len());
            let read = content.read(&mut buffer[..want])?;
            if read == 0 {
                break;
            }
            part.update(&buffer[..read]);
            part_len += read;
            left -= read;
        }
        if part_size.is_none() {
            return Ok(hex::encode(part.finalize()));
        }
        if part_len == 0 {
            return Ok(format!("{}-{count}", hex::encode(parts.finalize())));
        }
        parts.update(part.finalize());
        count += 1;
    }
}

#[cfg(test)]
#[path = "unchanged_tests.rs"]
mod tests;
