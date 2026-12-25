use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Router;
use md5::Digest;
use tempfile::{tempdir, TempDir};

use super::super::{
    upload_to_all_storages, StorageUploadOptions, UploadSummary, UPLOAD_STREAM_CHUNK_SIZE,
};
use super::{content_etag, etag_hash, is_unchanged};
use crate::core::config::{RetryConfig, StorageConfig, StorageProviderConfig};

fn md5(content: &[u8]) -> Vec<u8> {
    let mut hash = etag_hash();
    hash.update(content);
    hash.finalize().to_vec()
}

#[derive(Clone, Default)]
struct Object {
    content: Vec<u8>,
    content_type: String,
    etag: Option<String>,
}

#[derive(Default)]
struct Bucket {
    objects: BTreeMap<String, Object>,
    parts: BTreeMap<usize, Vec<u8>>,
    parts_type: String,
    requests: Vec<String>,
    refuse_head: bool,
}

type Shared = Arc<Mutex<Bucket>>;

/// As much of S3 as an upload needs. The `ETag`s are made from the parts that arrive.
async fn s3(
    State(bucket): State<Shared>,
    method: Method,
    uri: Uri,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut bucket = bucket.lock().unwrap();
    let key = uri.path().trim_start_matches("/assets/").to_string();
    bucket.requests.push(format!("{method} {key}"));
    let content_type = headers
        .get("content-type")
        .map(|value| value.to_str().unwrap().to_string())
        .unwrap_or_default();
    if method == Method::HEAD {
        if bucket.refuse_head {
            return StatusCode::FORBIDDEN.into_response();
        }
        let Some(object) = bucket.objects.get(&key) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let mut response = Response::builder()
            .header("content-length", object.content.len())
            .header("content-type", &object.content_type);
        if let Some(etag) = &object.etag {
            response = response.header("etag", format!("\"{etag}\""));
        }
        return response.body(axum::body::Body::empty()).unwrap();
    }
    if query.contains_key("uploads") {
        bucket.parts.clear();
        bucket.parts_type = content_type;
        return "<InitiateMultipartUploadResult><UploadId>one</UploadId></InitiateMultipartUploadResult>"
            .into_response();
    }
    if let Some(number) = query.get("partNumber") {
        let etag = hex::encode(md5(&body));
        bucket.parts.insert(number.parse().unwrap(), body.to_vec());
        return [("etag", format!("\"{etag}\""))].into_response();
    }
    let object = if query.contains_key("uploadId") {
        let parts = std::mem::take(&mut bucket.parts);
        let sums: Vec<u8> = parts.values().flat_map(|part| md5(part)).collect();
        Object {
            etag: Some(format!("{}-{}", hex::encode(md5(&sums)), parts.len())),
            content: parts.into_values().flatten().collect(),
            content_type: bucket.parts_type.clone(),
        }
    } else {
        Object {
            etag: Some(hex::encode(md5(&body))),
            content: body.to_vec(),
            content_type,
        }
    };
    let etag = object.etag.clone().unwrap();
    bucket.objects.insert(key, object);
    (
        [("etag", format!("\"{etag}\""))],
        format!("<CompleteMultipartUploadResult><ETag>\"{etag}\"</ETag></CompleteMultipartUploadResult>"),
    )
        .into_response()
}

struct Setup {
    bucket: Shared,
    storage: StorageConfig,
    source: TempDir,
}

impl Setup {
    async fn new() -> Self {
        let bucket = Shared::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .fallback(s3)
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(bucket.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let storage = StorageConfig {
            providers: vec![StorageProviderConfig {
                scheme: "s3".to_string(),
                endpoint,
                bucket: "assets".to_string(),
                region: Some("test".to_string()),
                access_key: Some("key".to_string()),
                secret_key: Some("secret".to_string()),
                path_style: true,
                ..StorageProviderConfig::default()
            }],
        };
        Self {
            bucket,
            storage,
            source: tempdir().unwrap(),
        }
    }

    fn file(&self, name: &str, content: &[u8]) -> PathBuf {
        let path = self.source.path().join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    /// The counts of an upload, and its requests.
    async fn upload(&self, files: &[PathBuf], skip: bool, remove: bool) -> (usize, usize, String) {
        self.bucket.lock().unwrap().requests.clear();
        let retry = RetryConfig {
            attempts: 1,
            initial_backoff_ms: 1,
            max_backoff_ms: 1,
        };
        let options = StorageUploadOptions {
            selected_providers: &[],
            public_read_include: &[],
            public_read_exclude: &[],
            remove_local: remove,
            skip_unchanged: skip,
            concurrency: 1,
            retry: &retry,
        };
        let UploadSummary {
            uploaded,
            unchanged,
        } = upload_to_all_storages(&self.storage, "jp", self.source.path(), files, options)
            .await
            .unwrap();
        let requests = self.bucket.lock().unwrap().requests.join(", ");
        (uploaded, unchanged, requests)
    }

    fn change(&self, key: &str, change: impl FnOnce(&mut Object)) {
        change(self.bucket.lock().unwrap().objects.get_mut(key).unwrap());
    }

    fn content(&self, key: &str) -> Vec<u8> {
        self.bucket.lock().unwrap().objects[key].content.clone()
    }
}

/// A reader that never fills the buffer, like a slow disk.
struct Slow<'a>(&'a [u8]);

impl Read for Slow<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let len = self.0.len().min(buffer.len()).min(3);
        buffer[..len].copy_from_slice(&self.0[..len]);
        self.0 = &self.0[len..];
        Ok(len)
    }
}

#[test]
fn content_etag_is_that_of_s3() {
    let etag = |content: &[u8], part_size| content_etag(Slow(content), part_size).unwrap();
    assert_eq!(etag(b"", None), "d41d8cd98f00b204e9800998ecf8427e");
    assert_eq!(etag(b"hello", None), "5d41402abc4b2a76b9719d911017c592");
    for (content, part_size, count) in [
        (&b"hello world!"[..], 4, 3),
        (b"hello world", 4, 3),
        (b"hello", 8, 1),
    ] {
        let sums: Vec<u8> = content.chunks(part_size).flat_map(md5).collect();
        let want = format!("{}-{count}", hex::encode(md5(&sums)));
        assert_eq!(etag(content, Some(part_size)), want);
    }
}

#[tokio::test]
async fn only_changed_files_are_uploaded() {
    let setup = Setup::new().await;
    let mut large = vec![7u8; 2 * UPLOAD_STREAM_CHUNK_SIZE + 1];
    let files = [
        setup.file("a.json", b"{}"),
        setup.file("large.mp4", &large),
        setup.file("one-part.mp4", &large[..2 * 1024 * 1024]),
    ];
    let (uploaded, unchanged, _) = setup.upload(&files, true, false).await;
    assert_eq!((uploaded, unchanged), (3, 0));
    let etag = |key: &str| setup.bucket.lock().unwrap().objects[key].etag.clone();
    assert!(etag("large.mp4").unwrap().ends_with("-3"));
    assert!(!etag("one-part.mp4").unwrap().contains('-'));

    let heads = "HEAD a.json, HEAD large.mp4, HEAD one-part.mp4";
    let again = setup.upload(&files, true, false).await;
    assert_eq!(again, (0, 3, heads.to_string()));

    // One byte in the last part.
    *large.last_mut().unwrap() = 8;
    setup.file("large.mp4", &large);
    let (uploaded, unchanged, _) = setup.upload(&files, true, false).await;
    assert_eq!((uploaded, unchanged), (1, 2));
    assert!(setup.content("large.mp4") == large);

    // Without the option nothing is asked.
    let plain = setup.upload(&files[..1], false, false).await;
    assert_eq!(plain, (1, 0, "PUT a.json".to_string()));

    // A file that needed no upload is deleted like the others.
    let last = setup.upload(&files, true, true).await;
    assert_eq!(last, (0, 3, heads.to_string()));
    assert!(files.iter().all(|file| !file.exists()));
}

#[tokio::test]
async fn what_cannot_be_compared_is_uploaded() {
    let setup = Setup::new().await;
    let files = [setup.file("a.json", b"new")];
    let both = "HEAD a.json, PUT a.json".to_string();
    assert_eq!(
        setup.upload(&files, true, false).await,
        (1, 0, both.clone())
    );
    let changes: [fn(&mut Object); 4] = [
        |object| object.etag = Some(hex::encode(md5(b"old"))),
        |object| object.etag = None,
        |object| object.content_type = "text/plain".to_string(),
        |object| object.content = b"longer".to_vec(),
    ];
    for change in changes {
        setup.change("a.json", change);
        let result = setup.upload(&files, true, false).await;
        assert_eq!(result, (1, 0, both.clone()));
        let result = setup.upload(&files, true, false).await;
        assert_eq!(result, (0, 1, "HEAD a.json".to_string()));
    }
    setup.bucket.lock().unwrap().refuse_head = true;
    assert_eq!(setup.upload(&files, true, false).await, (1, 0, both));
}

#[tokio::test]
async fn a_missing_file_or_a_directory_provider_is_not_unchanged() {
    let setup = Setup::new().await;
    let file = setup.file("a.json", b"new");
    setup.upload(std::slice::from_ref(&file), true, false).await;
    let targets = super::super::build_storage_operator_targets(&setup.storage, "jp", &[]).unwrap();
    let compare = |path: PathBuf| {
        let operator = targets[0].operator.clone();
        async move { is_unchanged(&operator, "a.json", &path, 3, "application/json", 8).await }
    };
    assert!(compare(file).await);
    assert!(!compare(Path::new("/nowhere/a.json").to_path_buf()).await);

    // A directory has no hash to compare.
    let remote = tempdir().unwrap();
    let setup = Setup {
        storage: StorageConfig {
            providers: vec![StorageProviderConfig {
                scheme: "fs".to_string(),
                root: Some(remote.path().to_string_lossy().into_owned()),
                ..StorageProviderConfig::default()
            }],
        },
        ..setup
    };
    let files = [setup.file("a.json", b"new")];
    for _ in 0..2 {
        let (uploaded, unchanged, _) = setup.upload(&files, true, false).await;
        assert_eq!((uploaded, unchanged), (1, 0));
    }
}
