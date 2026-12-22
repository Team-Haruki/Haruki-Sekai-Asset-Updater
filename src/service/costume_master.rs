//! Keeps the master data files of a costume viewer up to date.
//!
//! The master registry names each region's current tables by digest. When one
//! that matters changed, it is downloaded, and every region whose files depend
//! on it is cut again (see `core::costume_master`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::StreamExt;
use reqwest::header::{ACCEPT_ENCODING, CONTENT_ENCODING, ETAG, IF_NONE_MATCH};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::core::config::AppConfig;
use crate::core::costume_master::{
    cut_character_files, depends_on, is_compared, tables, MasterTables, RegionCostumes,
    REFERENCE_REGION, RULES_VERSION,
};
use crate::core::download_records::{load_record, save_record};
use crate::core::published_files::{publish_file, replace_file, update_current};
use crate::service::app_versions::registry_client;

/// The registry can be a lossy long-distance path away.
const ATTEMPTS: u32 = 3;
const PARALLEL_DOWNLOADS: usize = 4;

/// What the registry says a region's master data is.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    app_version: Option<String>,
    app_hash: Option<String>,
    data_version: String,
    git_commit: Option<String>,
    files: Vec<ManifestFile>,
}

#[derive(Debug, Clone, Deserialize)]
struct ManifestFile {
    name: String,
    size: u64,
    sha256: String,
}

impl Manifest {
    /// The listed tables that costume files are cut from.
    fn tables(&self, region: &str) -> Result<BTreeMap<&'static str, &ManifestFile>, String> {
        let files: BTreeMap<_, _> = self
            .files
            .iter()
            .map(|file| (file.name.as_str(), file))
            .collect();
        let mut found = BTreeMap::new();
        for (table, required) in tables() {
            match files.get(format!("{table}.json").as_str()) {
                // The digest names a file in the cache.
                Some(file) if file.sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) => {
                    found.insert(table, *file);
                }
                Some(_) => return Err(format!("{region}: `{table}` has an invalid digest")),
                None if required => return Err(format!("{region}: the registry has no `{table}`")),
                None => {}
            }
        }
        Ok(found)
    }
}

type Manifests = BTreeMap<String, Manifest>;

/// The `/healthz` summary, for alerting.
#[derive(Debug, Clone, Default, Serialize)]
pub struct CostumeMasterHealth {
    pub consecutive_failures: u32,
    pub last_success_at: Option<DateTime<Utc>>,
    /// The master data version of each region's published files.
    pub data_versions: BTreeMap<String, String>,
}

#[derive(Default)]
struct State {
    /// With the ETag it came with. Kept over a failed poll.
    manifests: BTreeMap<String, (Option<String>, Manifest)>,
}

#[derive(Clone)]
pub struct CostumeMasterSync {
    config: Arc<AppConfig>,
    client: reqwest::Client,
    /// Before the second attempt; the third waits twice as long.
    retry_delay: Duration,
    state: Arc<Mutex<State>>,
    health: Arc<Mutex<CostumeMasterHealth>>,
}

impl CostumeMasterSync {
    pub fn new(config: Arc<AppConfig>) -> Self {
        let timeout = Duration::from_secs(config.costume_master.request_timeout_secs.max(1));
        Self {
            config,
            client: registry_client(timeout),
            retry_delay: Duration::from_secs(1),
            state: Arc::default(),
            health: Arc::default(),
        }
    }

    pub async fn health(&self) -> Option<CostumeMasterHealth> {
        if !self.config.costume_master.enabled {
            return None;
        }
        Some(self.health.lock().await.clone())
    }

    /// Starts the poller when `costume_master.enabled`.
    pub fn spawn_poller(&self) -> Option<JoinHandle<()>> {
        if !self.config.costume_master.enabled {
            return None;
        }
        let sync = self.clone();
        let interval = Duration::from_secs(self.config.costume_master.interval_secs.max(1));
        info!(
            interval_secs = interval.as_secs(),
            "costume master sync enabled"
        );
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                sync.poll_once().await;
            }
        }))
    }

    /// Polls every region and publishes what changed. A region the registry does
    /// not answer for keeps its last known tables.
    pub async fn poll_once(&self) {
        let mut state = self.state.lock().await;
        let (manifests, mut errors) = self.refresh(&mut state).await;
        let mut versions = None;
        if let Some(manifests) = manifests {
            match self.publish(&Arc::new(manifests)).await {
                Ok(published) => versions = Some(published),
                Err(error) => errors.push(error),
            }
        }
        let mut health = self.health.lock().await;
        if let Some(versions) = versions {
            health.data_versions = versions;
        }
        if errors.is_empty() {
            health.consecutive_failures = 0;
            health.last_success_at = Some(Utc::now());
        } else {
            health.consecutive_failures += 1;
            for error in errors {
                warn!(error = %error, "costume master sync failed");
            }
        }
    }

    /// Returns every region's tables once all are known.
    async fn refresh(&self, state: &mut State) -> (Option<Manifests>, Vec<String>) {
        let regions: Vec<_> = self
            .config
            .catalog_dirs()
            .map(|(region, _)| region)
            .collect();
        let mut answers = Vec::new();
        for region in &regions {
            let known = state.manifests.get(*region);
            let etag = known.and_then(|(etag, _)| etag.as_deref());
            answers.push(self.fetch_manifest(region, etag));
        }
        let answers = futures_util::future::join_all(answers).await;
        let mut errors = Vec::new();
        for (region, answer) in regions.iter().zip(answers) {
            match answer {
                Ok(Some(manifest)) => {
                    state.manifests.insert((*region).to_string(), manifest);
                }
                Ok(None) => {}
                Err(error) => errors.push(error),
            }
        }
        let complete = regions
            .iter()
            .all(|region| state.manifests.contains_key(*region));
        let manifests = complete.then(|| {
            let manifests = state.manifests.iter();
            manifests
                .map(|(region, (_, manifest))| (region.clone(), manifest.clone()))
                .collect()
        });
        (manifests, errors)
    }

    /// `None` when the region's tables are still the ones with this ETag.
    async fn fetch_manifest(
        &self,
        region: &str,
        etag: Option<&str>,
    ) -> Result<Option<(Option<String>, Manifest)>, String> {
        let url = format!("{}/v1/master/{region}/current", self.registry_url());
        let Some((etag, body)) = self.get(&url, etag).await? else {
            return Ok(None);
        };
        let manifest: Manifest = sonic_rs::from_slice(&body)
            .map_err(|error| format!("GET {url}: invalid manifest: {error}"))?;
        manifest.tables(region)?;
        Ok(Some((etag, manifest)))
    }

    fn registry_url(&self) -> &str {
        self.config
            .costume_master
            .registry_url
            .trim_end_matches('/')
    }

    /// Returns the body and its ETag, or `None` for an unchanged one.
    async fn get(
        &self,
        url: &str,
        etag: Option<&str>,
    ) -> Result<Option<(Option<String>, Vec<u8>)>, String> {
        let mut attempt = 1;
        loop {
            let error = match self.get_once(url, etag).await {
                Ok(answer) => return Ok(answer),
                Err(error) => error,
            };
            if attempt == ATTEMPTS {
                return Err(format!("GET {url}: {error}"));
            }
            tokio::time::sleep(self.retry_delay * attempt).await;
            attempt += 1;
        }
    }

    async fn get_once(
        &self,
        url: &str,
        etag: Option<&str>,
    ) -> Result<Option<(Option<String>, Vec<u8>)>, String> {
        let mut request = self.client.get(url).header(ACCEPT_ENCODING, "gzip");
        if let Some(etag) = etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        let response = request.send().await.map_err(|error| error.to_string())?;
        if response.status() == StatusCode::NOT_MODIFIED {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(format!("status {}", response.status().as_u16()));
        }
        let header = |name| {
            let value = response.headers().get(name)?;
            value.to_str().ok().map(str::to_string)
        };
        let etag = header(ETAG);
        let is_gzip = header(CONTENT_ENCODING).as_deref() == Some("gzip");
        let body = response.bytes().await.map_err(|error| error.to_string())?;
        if !is_gzip {
            return Ok(Some((etag, body.to_vec())));
        }
        let mut plain = Vec::new();
        GzDecoder::new(body.as_ref())
            .read_to_end(&mut plain)
            .map_err(|error| error.to_string())?;
        Ok(Some((etag, plain)))
    }

    /// Cuts the files of every region whose tables changed. Returns the data
    /// version of each region.
    async fn publish(
        &self,
        manifests: &Arc<Manifests>,
    ) -> Result<BTreeMap<String, String>, String> {
        let state_path = self.cache_dir().join("state.json");
        let done: BTreeMap<String, String> =
            load_record(&state_path).map_err(|error| error.to_string())?;
        let mut wanted = BTreeMap::new();
        let mut stale = Vec::new();
        for (region, dir) in self.config.catalog_dirs() {
            let fingerprint = fingerprint(region, dir, manifests)?;
            let is_there = dir.join(CHARACTERS_DIR).is_dir() && dir.join(COMPACT_DIR).is_dir();
            if done.get(region) != Some(&fingerprint) || !is_there {
                stale.push((region.to_string(), dir.to_path_buf()));
            }
            wanted.insert(region.to_string(), fingerprint);
        }
        if !stale.is_empty() {
            self.download_tables(manifests).await?;
            let (cache_dir, tables) = (self.cache_dir().to_path_buf(), manifests.clone());
            let cut = move || cut_regions(&cache_dir, &tables, &stale);
            tokio::task::spawn_blocking(cut)
                .await
                .map_err(|error| error.to_string())??;
            save_record(&state_path, &wanted).map_err(|error| error.to_string())?;
            self.prune_cache(manifests)?;
        }
        for (region, dir) in self.config.catalog_dirs() {
            publish_versions(region, dir, &manifests[region], &self.config)?;
        }
        let versions = manifests
            .iter()
            .map(|(region, manifest)| (region.clone(), manifest.data_version.clone()));
        Ok(versions.collect())
    }

    fn cache_dir(&self) -> &Path {
        Path::new(&self.config.costume_master.cache_dir)
    }

    async fn download_tables(&self, manifests: &Manifests) -> Result<(), String> {
        let mut missing = Vec::new();
        for (region, manifest) in manifests {
            for file in manifest.tables(region)?.into_values() {
                if !cached_table(self.cache_dir(), file).exists() {
                    missing.push(self.download_table(region, manifest, file));
                }
            }
        }
        let count = missing.len();
        let mut downloads =
            futures_util::stream::iter(missing).buffer_unordered(PARALLEL_DOWNLOADS);
        while let Some(downloaded) = downloads.next().await {
            downloaded?;
        }
        info!(tables = count, "downloaded costume master tables");
        Ok(())
    }

    async fn download_table(
        &self,
        region: &str,
        manifest: &Manifest,
        file: &ManifestFile,
    ) -> Result<(), String> {
        let template = self.config.costume_master.table_urls.get(region);
        // A URL with a commit is of no use without one.
        let mirror = template.and_then(|url| match &manifest.git_commit {
            Some(commit) => Some(url.replace("{commit}", commit)),
            None => (!url.contains("{commit}")).then(|| url.clone()),
        });
        let blob = format!(
            "{}/v1/master/{region}/blob/{}",
            self.registry_url(),
            file.sha256
        );
        let urls = mirror.map(|url| url.replace("{name}", &file.name));
        let mut error = String::new();
        for url in urls.into_iter().chain([blob]) {
            match self.get(&url, None).await {
                Ok(Some((_, body))) if matches(&body, file) => {
                    let path = cached_table(self.cache_dir(), file);
                    return tokio::task::spawn_blocking(move || save_table(&path, &body))
                        .await
                        .map_err(|error| error.to_string())?;
                }
                Ok(_) => error = format!("GET {url}: not the file the registry names"),
                Err(failure) => error = failure,
            }
            warn!(region, table = %file.name, error = %error, "costume master table not downloaded");
        }
        Err(error)
    }

    /// Deletes the tables that no region uses any more.
    fn prune_cache(&self, manifests: &Manifests) -> Result<(), String> {
        let mut used = BTreeSet::new();
        for (region, manifest) in manifests {
            let files = manifest.tables(region)?.into_values();
            used.extend(files.map(|file| cached_table(self.cache_dir(), file)));
        }
        let entries = std::fs::read_dir(self.cache_dir()).map_err(|error| error.to_string())?;
        for path in entries.flatten().map(|entry| entry.path()) {
            let is_table = path.to_string_lossy().ends_with(TABLE_SUFFIX);
            if is_table && !used.contains(&path) {
                let _ = std::fs::remove_file(path);
            }
        }
        Ok(())
    }
}

const TABLE_SUFFIX: &str = ".table.gz";

fn cached_table(cache_dir: &Path, file: &ManifestFile) -> PathBuf {
    cache_dir.join(format!("{}{TABLE_SUFFIX}", file.sha256))
}

fn matches(body: &[u8], file: &ManifestFile) -> bool {
    body.len() as u64 == file.size && hex::encode(Sha256::digest(body)) == file.sha256
}

fn save_table(path: &Path, body: &[u8]) -> Result<(), String> {
    replace_file(path, |temporary| {
        let file = std::fs::File::create(temporary)?;
        let mut encoder = GzEncoder::new(file, Compression::fast());
        encoder.write_all(body)?;
        encoder.finish().map(|_| ())
    })
    .map_err(|error| error.to_string())
}

/// In a region's catalogue directory: a file per character.
const CHARACTERS_DIR: &str = "master/characters/";
/// The same in columns, which `current.json` points to.
const COMPACT_DIR: &str = "master/compact/";

/// Everything a region's files are made from.
fn fingerprint(region: &str, dir: &Path, manifests: &Manifests) -> Result<String, String> {
    let mut hasher = Sha256::new();
    let version = &manifests[region].data_version;
    hasher.update(format!("{RULES_VERSION}\n{}\n{version}\n", dir.display()));
    for (other, manifest) in manifests {
        for (table, file) in manifest.tables(other)? {
            if depends_on(region, other, table) {
                hasher.update(format!("{other}/{table} {}\n", file.sha256));
            }
        }
    }
    Ok(hex::encode(hasher.finalize()))
}

fn read_tables(
    cache_dir: &Path,
    region: &str,
    manifest: &Manifest,
    is_needed: impl Fn(&str) -> bool,
) -> Result<MasterTables, String> {
    let mut tables = MasterTables::default();
    for (table, file) in manifest.tables(region)? {
        if !is_needed(table) {
            continue;
        }
        let path = cached_table(cache_dir, file);
        let mut json = Vec::new();
        std::fs::File::open(&path)
            .and_then(|file| GzDecoder::new(file).read_to_end(&mut json))
            .map_err(|error| format!("{}: {error}", path.display()))?;
        tables.insert(table, &json);
    }
    Ok(tables)
}

/// One region's tables are in memory at a time: they are several hundred
/// megabytes.
fn cut_regions(
    cache_dir: &Path,
    manifests: &Manifests,
    stale: &[(String, PathBuf)],
) -> Result<(), String> {
    let mut regions = BTreeMap::new();
    if stale.iter().any(|(region, _)| region != REFERENCE_REGION) {
        for (region, manifest) in manifests {
            let needed = |table: &str| is_compared(region, table);
            let tables = read_tables(cache_dir, region, manifest, needed)?;
            let costumes = RegionCostumes::read(region, &tables)
                .map_err(|error| format!("{region}: {error}"))?;
            regions.insert(region.clone(), costumes);
        }
    }
    for (region, dir) in stale {
        let manifest = &manifests[region];
        let tables = read_tables(cache_dir, region, manifest, |_| true)?;
        let now = Utc::now().timestamp_millis();
        let files = cut_character_files(region, &manifest.data_version, &tables, &regions, now)
            .map_err(|error| format!("{region}: {error}"))?;
        let count = files.len();
        for (character, file) in files {
            let name = format!("{character}.json");
            for (folder, bytes) in [(CHARACTERS_DIR, file.rows), (COMPACT_DIR, file.compact)] {
                publish_file(&dir.join(folder).join(&name), &bytes)
                    .map_err(|error| error.to_string())?;
            }
        }
        info!(
            region = %region,
            data_version = %manifest.data_version,
            characters = count,
            "published costume master files"
        );
    }
    Ok(())
}

/// Puts the master data's versions into `current.json`, if there is one.
fn publish_versions(
    region: &str,
    dir: &Path,
    manifest: &Manifest,
    config: &AppConfig,
) -> Result<(), String> {
    if !dir.join("current.json").exists() {
        return Ok(());
    }
    // A Nuverse catalogue belongs to the app version its URL names.
    let is_nuverse = config
        .regions
        .get(region)
        .is_some_and(|region| crate::core::app_versions::configured_app_version(region).is_some());
    update_current(dir, |current| {
        current.data_version = Some(manifest.data_version.clone());
        current.app_hash = manifest.app_hash.clone();
        current.compact_master = Some(COMPACT_DIR.to_string());
        if !is_nuverse {
            current.app_version = manifest.app_version.clone();
        }
    })
    .map(|_| ())
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;

    use axum::extract::State as AxumState;
    use axum::http::{HeaderMap, Uri};
    use axum::response::IntoResponse;
    use tempfile::{tempdir, TempDir};

    use crate::core::app_versions::test_support::nuverse_region;
    use crate::core::config::{CostumeMasterConfig, RawBundleExportConfig, RegionConfig};
    use crate::core::download_records::load_record;
    use crate::core::published_files::{gzip_path, PublishedCatalog};

    /// Answers by path: the registry under `/v1`, the mirror under `/mirror`.
    #[derive(Default)]
    struct Server {
        bodies: HashMap<String, Vec<u8>>,
        /// Requests that got a body.
        served: Vec<String>,
    }

    type Shared = Arc<StdMutex<Server>>;

    fn gzip(body: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(body).unwrap();
        encoder.finish().unwrap()
    }

    async fn answer(
        AxumState(server): AxumState<Shared>,
        uri: Uri,
        headers: HeaderMap,
    ) -> axum::response::Response {
        let mut server = server.lock().unwrap();
        let path = uri.path().to_string();
        let Some(body) = server.bodies.get(&path).cloned() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let etag = format!("\"{}\"", hex::encode(Sha256::digest(&body)));
        if headers
            .get(IF_NONE_MATCH)
            .is_some_and(|known| *known == etag)
        {
            return StatusCode::NOT_MODIFIED.into_response();
        }
        server.served.push(path);
        (
            [(ETAG, etag), (CONTENT_ENCODING, "gzip".to_string())],
            gzip(&body),
        )
            .into_response()
    }

    struct Fixture {
        sync: CostumeMasterSync,
        server: Shared,
        dir: TempDir,
    }

    /// `jp` has a mirror of its tables; `tw`, a Nuverse region, does not.
    async fn fixture() -> Fixture {
        let server = Shared::default();
        let app = axum::Router::new()
            .fallback(answer)
            .with_state(server.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = tempdir().unwrap();
        let path = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        let region = |name: &str, mut region: RegionConfig| {
            region.enabled = true;
            region.export.raw_bundles = Some(RawBundleExportConfig {
                catalog_dir: Some(path(name)),
                ..RawBundleExportConfig::default()
            });
            (name.to_string(), region)
        };
        let config = AppConfig {
            costume_master: CostumeMasterConfig {
                enabled: true,
                registry_url: format!("{base}/"),
                table_urls: BTreeMap::from([(
                    "jp".to_string(),
                    format!("{base}/mirror/{{commit}}/{{name}}"),
                )]),
                cache_dir: path("cache"),
                ..CostumeMasterConfig::default()
            },
            regions: BTreeMap::from([
                region("jp", RegionConfig::default()),
                region("tw", nuverse_region(&base, "6.4.0")),
            ]),
            ..AppConfig::default()
        };
        for region in ["jp", "tw"] {
            let current = PublishedCatalog {
                asset_version: "1".to_string(),
                app_version: Some("6.4.0".to_string()),
                ..PublishedCatalog::default()
            };
            save_record(&dir.path().join(region).join("current.json"), &current).unwrap();
        }
        let mut sync = CostumeMasterSync::new(Arc::new(config));
        sync.retry_delay = Duration::ZERO;
        Fixture { sync, server, dir }
    }

    impl Fixture {
        fn set(&self, path: &str, body: &str) {
            let mut server = self.server.lock().unwrap();
            server.bodies.insert(path.to_string(), body.into());
        }

        /// Publishes master data whose only costume has this name.
        fn release(&self, region: &str, version: &str, costume: &str) {
            let mut files = Vec::new();
            for (table, required) in tables() {
                let body = match table {
                    "gameCharacters" => r#"[{"id":1}]"#.to_string(),
                    "costume3ds" => {
                        format!(r#"[{{"id":1,"characterId":1,"name":"{costume}"}}]"#)
                    }
                    _ if required => "[]".to_string(),
                    _ => continue,
                };
                let sha256 = hex::encode(Sha256::digest(&body));
                files.push(format!(
                    r#"{{"name":"{table}.json","size":{},"sha256":"{sha256}"}}"#,
                    body.len()
                ));
                self.set(&format!("/v1/master/{region}/blob/{sha256}"), &body);
                self.set(&format!("/mirror/commit-{version}/{table}.json"), &body);
            }
            let manifest = format!(
                r#"{{"appVersion":"7.0.0","appHash":"app-hash","dataVersion":"{version}","gitCommit":"commit-{version}","files":[{}]}}"#,
                files.join(",")
            );
            self.set(&format!("/v1/master/{region}/current"), &manifest);
        }

        /// Polls once and returns the paths that were downloaded.
        async fn poll(&self) -> Vec<String> {
            self.server.lock().unwrap().served.clear();
            self.sync.poll_once().await;
            let mut served = std::mem::take(&mut self.server.lock().unwrap().served);
            served.sort();
            served
        }

        fn costume_name(&self, region: &str) -> String {
            let path = self
                .dir
                .path()
                .join(region)
                .join("master/characters/1.json");
            let json = std::fs::read(&path).unwrap();
            let copy = std::fs::File::open(gzip_path(&path)).unwrap();
            let mut unzipped = Vec::new();
            GzDecoder::new(copy).read_to_end(&mut unzipped).unwrap();
            assert_eq!(unzipped, json);
            let file: sonic_rs::Value = sonic_rs::from_slice(&json).unwrap();
            let name = sonic_rs::JsonValueTrait::as_str(&file["costume3ds"][0]["name"]).unwrap();
            let compact = self.dir.path().join(region).join("master/compact/1.json");
            let compact = std::fs::read_to_string(compact).unwrap();
            assert!(compact.contains(&format!(r#""name":["{name}"]"#)));
            name.to_string()
        }

        fn current(&self, region: &str) -> PublishedCatalog {
            load_record(&self.dir.path().join(region).join("current.json")).unwrap()
        }

        fn cached_tables(&self) -> usize {
            let files = std::fs::read_dir(self.dir.path().join("cache")).unwrap();
            files
                .filter(|file| {
                    let name = file.as_ref().unwrap().file_name();
                    name.to_string_lossy().ends_with(TABLE_SUFFIX)
                })
                .count()
        }

        async fn failures(&self) -> u32 {
            self.sync.health().await.unwrap().consecutive_failures
        }
    }

    #[tokio::test]
    async fn new_master_data_is_published_once() {
        let fx = fixture().await;
        fx.release("jp", "1", "first");
        fx.release("tw", "2", "other");

        let served = fx.poll().await;

        assert_eq!(fx.failures().await, 0);
        // The empty table is one file, whichever region downloads it.
        assert!(served
            .iter()
            .any(|path| path.starts_with("/mirror/commit-1/")));
        assert!(served
            .iter()
            .any(|path| path.starts_with("/v1/master/tw/blob/")));
        assert!(!served
            .iter()
            .any(|path| path.starts_with("/v1/master/jp/blob/")));
        assert_eq!(fx.costume_name("jp"), "first");
        assert_eq!(fx.costume_name("tw"), "other");
        assert_eq!(fx.cached_tables(), 4);
        let jp = fx.current("jp");
        assert_eq!(jp.data_version.as_deref(), Some("1"));
        assert_eq!(jp.app_hash.as_deref(), Some("app-hash"));
        assert_eq!(jp.app_version.as_deref(), Some("7.0.0"));
        assert_eq!(jp.asset_version, "1");
        assert_eq!(jp.compact_master.as_deref(), Some("master/compact/"));
        // A Nuverse catalogue keeps the app version it was fetched with.
        let tw = fx.current("tw");
        assert_eq!(tw.data_version.as_deref(), Some("2"));
        assert_eq!(tw.app_version.as_deref(), Some("6.4.0"));

        assert!(fx.poll().await.is_empty(), "nothing changed");

        // Only the changed table, and the old one leaves the cache.
        fx.release("jp", "3", "second");
        let served = fx.poll().await;
        assert_eq!(
            served,
            ["/mirror/commit-3/costume3ds.json", "/v1/master/jp/current"]
        );
        assert_eq!(fx.costume_name("jp"), "second");
        assert_eq!(fx.cached_tables(), 4);
        let health = fx.sync.health().await.unwrap();
        assert_eq!(health.data_versions["jp"], "3");
        assert!(health.last_success_at.is_some());

        // A deleted directory is filled again without a download.
        std::fs::remove_dir_all(fx.dir.path().join("jp/master")).unwrap();
        assert!(fx.poll().await.is_empty());
        assert_eq!(fx.costume_name("jp"), "second");
    }

    #[tokio::test]
    async fn a_table_that_is_not_the_named_one_is_not_used() {
        let fx = fixture().await;
        fx.release("jp", "1", "first");
        fx.release("tw", "2", "other");
        // The registry has it when the mirror is behind.
        fx.set("/mirror/commit-1/costume3ds.json", "[]");
        fx.poll().await;
        assert_eq!(fx.failures().await, 0);
        assert_eq!(fx.costume_name("jp"), "first");

        fx.release("jp", "3", "second");
        fx.server.lock().unwrap().bodies.retain(|path, body| {
            let is_table = path.contains("/blob/") || path.starts_with("/mirror/");
            !is_table || body.len() < 10
        });
        fx.poll().await;
        fx.poll().await;
        assert_eq!(fx.failures().await, 2);
        assert_eq!(fx.costume_name("jp"), "first");
        assert_eq!(fx.current("jp").data_version.as_deref(), Some("1"));
    }

    #[tokio::test]
    async fn a_region_the_registry_has_no_answer_for_keeps_its_tables() {
        let fx = fixture().await;
        fx.release("jp", "1", "first");
        fx.poll().await;
        assert_eq!(fx.failures().await, 1);
        assert!(
            !fx.dir.path().join("jp/master").exists(),
            "tw is not known yet"
        );

        fx.release("tw", "2", "other");
        fx.poll().await;
        assert_eq!(fx.failures().await, 0);

        fx.set("/v1/master/tw/current", r#"{"dataVersion":"4","files":[]}"#);
        fx.release("jp", "3", "second");
        fx.poll().await;
        assert_eq!(fx.failures().await, 1);
        assert_eq!(fx.costume_name("jp"), "second");
        assert_eq!(fx.current("tw").data_version.as_deref(), Some("2"));

        for broken in [
            "not json".to_string(),
            r#"{"dataVersion":"4","files":[{"name":"cards.json","size":1,"sha256":"../x"}]}"#
                .to_string(),
        ] {
            fx.set("/v1/master/tw/current", &broken);
            fx.poll().await;
        }
        assert_eq!(fx.failures().await, 3);
        assert_eq!(fx.current("tw").data_version.as_deref(), Some("2"));
    }

    #[tokio::test]
    async fn the_poller_runs_only_when_enabled() {
        let off = CostumeMasterSync::new(Arc::new(AppConfig::default()));
        assert!(off.spawn_poller().is_none());
        assert!(off.health().await.is_none());

        let fx = fixture().await;
        fx.release("jp", "1", "first");
        fx.release("tw", "2", "other");
        let poller = fx.sync.spawn_poller().unwrap();
        while fx.sync.health().await.unwrap().last_success_at.is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        poller.abort();
        assert_eq!(fx.costume_name("tw"), "other");
    }
}
