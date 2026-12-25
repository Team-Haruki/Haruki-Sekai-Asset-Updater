> [!Caution]
> This project was rewritten in Rust.  
> Go edition is not maintained anymore.   
> If you want to use Go edition, please go to [old go branch](https://github.com/Team-Haruki/Haruki-Sekai-Asset-Updater/tree/old-go).

# Haruki Sekai Asset Updater
**Haruki Sekai Asset Updater** is a companion project for [HarukiBot](https://github.com/Team-Haruki), it's a high performance game asset extractor and exporter of the game `Project Sekai`.

## Scope

- Loads v3 YAML config
- Exposes `GET /healthz`
- Exposes `POST /v2/assets/update`
- Exposes `GET /v2/jobs`
- Exposes `GET /v2/jobs/{id}`
- Exposes `POST /v2/jobs/{id}/cancel`
- Exposes `GET /v2/regions` and `PUT`/`DELETE /v2/regions/{region}/app-version`
  (runtime app/Unity versions, see [Runtime app versions](#runtime-app-versions))
- Uses [`cridecoder`](https://crates.io/crates/cridecoder) as the codec backend
- Supports bundle download, deobfuscation, export post-processing, S3-compatible upload, and Git CLI chart sync
- Uses the Rust image backend for PNG/JPG/WebP output from AssetStudio RGBA payloads
- Uses the published [`unity-rs-core`](https://crates.io/crates/unity-rs-core)
  library directly. FFmpeg/rsmpeg FFI handles media;
  FFmpeg CLI remains available as a fallback where FFI is unavailable.

## CRI block-sequence audio

When ACB and HCA decoding are enabled, block-sequence cues (`ReferenceType=8`)
also produce `<cue>.sequence/sequence.json` and content-addressed audio beside
ordinary audio outputs. The descriptor preserves block order, finite/infinite
loops, end/division/immediate transition timing, note offsets, synth gain and the
one-voice groups `IM_001`–`IM_008` (all capped at one voice in the game ACF).
Sequence-level layer volumes are folded into each note's gain; a 0% layer keeps its
notes at gain 0, as they still take their voice-limit slot. Optional fields appear only
when a cue uses them, so other descriptors stay unchanged:

- `blocks[].transitionMode: 1` — a beat transition out of this block (transition 1)
  that crosses beat boundary *k* enters the destination at its own beat *k* when the
  destination is also beat-synchronised with more than *k* divisions; notes already
  sounding there continue from that point. Otherwise the destination starts at 0.
- `blocks[].next` — a jump block: when it ends, playback continues at this block index
  instead of the following one. Blocks with several run-time destinations are unsupported.
- `aisac: [{ "control", "value" }]` — layer AISAC volumes were evaluated at these default
  control values (the only ones the JP scenarios set); a player must not reuse the
  gains after a scenario sets a different value. Flat MP3/FLAC/WAV exports remain
available; consumers must read the descriptor to reproduce interactive music.
Sidecars use MP3 when MP3 is among the configured audio formats, through the
existing media backend and bitrate; otherwise they use lossless WAV. Descriptor
durations and sample counts always refer to the original decoded PCM, so codec
frame padding must not change block timing.

The Rust pipeline reads the original ACB before cleanup. It supports embedded
HCA waveforms and the verified sequential block/track commands. Unsupported
controls or external AWB references in a block cue retain the original ACB as
`source-<hash>.acb.raw` with an `unsupported.json` diagnostic, and continue the
legacy audio export. No playable descriptor is advertised for those cues. A
malformed cue or failed write still fails the bundle. New waveform filenames include their content
hash, and `sequence.json` is written atomically after all its waveforms. These
files participate in the normal generated-artifact/upload list for both file and
in-memory exports.

A CDN consumer should publish waveforms before descriptors and update its discovery
index last, and must honor `unsupported.json` or `retired.json` over any older
descriptor for the same cue. A previously exported block cue that becomes an ordinary
cue gets a `retired.json` tombstone; discovery indexes must remove that cue so players
can fall back to ordinary audio. Retirement is scoped to named cues in the current
ACB and existing sidecar directories, never unrelated sibling exports.

The native storage uploader waits for dependencies on all targets before uploading
playable descriptors. Diagnostics invalidate remote descriptors; successful playable
exports clear obsolete remote diagnostics only after descriptor upload. Providers
therefore need delete permission for the descriptor and diagnostic keys in
`*.sequence/`. Failed uploads or cleanup retain local files for retry, including when
`remove_local_after_upload` is enabled. This repository does not embed a particular player's CDN paths or
credentials. Previously recorded, unchanged bundles need a controlled re-export
after upgrading; do not clear the entire download ledger to backfill a few cues.

For lossless inspection of an original ACB kept outside the repository (the example
uses WAV by default, or MP3 with `--mp3`; update jobs honor the configured format):

```sh
cargo run -p sekai-asset-pipeline --example export_acb_blocks -- input.acb output/ --mp3
```

Local block-sequence artifacts retain private file permissions (owner read/write
on Unix). The exporting account can upload them; deployments serving files under
a different account must grant access through their own publication policy.

## Layout

- `crates/sekai-asset-pipeline/`: reusable, transport-neutral single-bundle pipeline
- `crates/sekai-asset-client/`: provider-aware release, manifest, cookie, and bundle HTTP client
- `src/`: HTTP service, batch scheduling, progress, publishing, and Git synchronization
- `tests/`: integration tests
- `docs/migration/v2-api.md`: current HTTP API notes

The pipeline crate owns the serializable provider/release contracts, manifest
types and crypto primitives, Unity export, CRI decoding, media conversion, path
validation, and the deterministic artifact contract. Its `process_bundle` API
accepts one resolved, already-downloaded and deobfuscated bundle and returns an
`ArtifactManifest` containing relative paths, sizes, and SHA-256 digests.

The client crate owns provider URL templates, release resolution, cookie
bootstrap, bounded manifest requests, and atomic streaming bundle downloads.
It keeps cookies, AES keys, proxy configuration, and request headers out of
`BundleRequest`. Haruki and queue workers can therefore share transport logic
without importing the long-running service.

Application concerns deliberately remain in the root package: Axum, job state,
batch concurrency, cancellation, download records, storage publication,
and Git synchronization. A queue worker such as AWS Lambda can depend
on the two shared crates without importing those long-running service concerns. See
[`crates/sekai-asset-client/README.md`](crates/sekai-asset-client/README.md) and
[`crates/sekai-asset-pipeline/README.md`](crates/sekai-asset-pipeline/README.md)
for the boundary and API example.

## Secret Config

- Sensitive config fields support `${env:VAR_NAME}` references instead of checked-in plaintext.
- The main service only accepts the current v3 config shape. Use
  `haruki-asset-configs.example.yaml` as the current config template.
- The loader resolves this syntax for:
  `server.auth.bearer_token`,
  `storage.providers[].access_key`,
  `storage.providers[].secret_key`,
  `git_sync.chart_hashes.password`,
  `regions.*.crypto.aes_key_hex`,
  `regions.*.crypto.aes_iv_hex`.
- `.env.example` and `docker-compose.yml` provide the AES variables
  `HARUKI_SHARED_AES_KEY_HEX`, `HARUKI_SHARED_AES_IV_HEX`,
  `HARUKI_EN_AES_KEY_HEX` and `HARUKI_EN_AES_IV_HEX`; reference them from
  `regions.*.crypto` in your local config with `${env:VAR_NAME}`.
- Tuning variables such as `HARUKI_MEDIA_BACKEND`,
  `HARUKI_ASSET_STUDIO_READ_BATCH_SIZE`, `HARUKI_ASSET_STUDIO_IMAGE_FORMAT`,
  `HARUKI_ASSET_HTTP_VERSION` and `HARUKI_CPU_BUDGET_*` are not template
  references: the loader reads them directly and they override the matching
  config keys (see [Runtime Tuning](#runtime-tuning)).

## Run locally

1. Copy the example config:

```bash
cp haruki-asset-configs.example.yaml haruki-asset-configs.yaml
```

2. Fill the environment values used by your local config:

```bash
cp .env.example .env
export HARUKI_MEDIA_BACKEND=ffi
export HARUKI_SHARED_AES_KEY_HEX=...
export HARUKI_SHARED_AES_IV_HEX=...
export HARUKI_EN_AES_KEY_HEX=...
export HARUKI_EN_AES_IV_HEX=...
```

3. Start the service:

```bash
cargo run --features media-ffi
```

Or run it with Docker Compose:

```bash
docker compose up --build
```

4. Check health:

```bash
curl http://127.0.0.1:8080/healthz
```

5. Submit a dry-run job:

```bash
curl -X POST http://127.0.0.1:8080/v2/assets/update \
  -H 'Content-Type: application/json' \
  -H 'User-Agent: HarukiInternal/1.0' \
  -H 'Authorization: Bearer change-me' \
  -d '{"region":"jp","asset_version":"6.0.0","asset_hash":"deadbeef","dry_run":true}'
```

### unity-rs Engine

The asset engine is the published [`unity-rs-core`](https://crates.io/crates/unity-rs-core)
crate from [`seiunx-dev/unity-rs`](https://github.com/seiunx-dev/unity-rs), a Rust
implementation of AssetStudio. Cargo resolves it from crates.io and `Cargo.lock`
pins the exact release. The `sekai-asset-pipeline` crate calls
`unity_rs_core::studio::Studio` and `StudioObject` directly from blocking Rust
tasks. The engine is compiled into the `haruki-sekai-asset-updater` binary and
remains the only asset-unpacking path.

Set both `regions.<name>.filters.start_app` and `on_demand` to `[".*"]` to
include every bundle in those categories. Bundles in any other catalogue
category (Japanese and English servers: `AdditionalVoice` for area-conversation
and system voices, `MysekaiVoice`, `Tutorial`) are downloaded only when they
match `filters.other`, which is empty by default. Their exports keep the game's
resource folder, e.g. `additionalvoice/sound/actionset/voice/<scenario>/` and
`tutorial/sound/scenario/part_voice/<character>/`. `asset_studio_types: [all]` makes the
direct engine attempt every serialized object: known types use their specialized
unity-rs reader, while other types fall back from TypeTree JSON to raw bytes.

### Live2D motions

Project Sekai stores each character's Live2D motions as Unity `AnimationClip`
objects (`live2d/motion/<character>_motion_base`, plus the clips some model
bundles carry). With `AnimationClip` in `asset_studio_types` and the `motion3`
read kind, every clip that drives Cubism parameters or parts is written as
`<clip>.motion3.json` next to the motion's meta JSON; clips without a Cubism
curve (UI and 3D animations) are skipped. `motion3` is the default read kind for
`AnimationClip`, but an `all` entry in `read_kinds` takes precedence over it, so
name the type explicitly:

```yaml
backends:
  asset_studio:
    read_kinds:
      AnimationClip: motion3
regions:
  jp:
    filters:
      priority:
        - "^live2d/model/.*" # models before the motions that use their ids
        - ".*"
    export:
      asset_studio_types: [monoBehaviour, textAsset, AnimationClip]
```

A clip binds its curves by the CRC32 of `Parameters/<id>` or `Parts/<id>`, so the
ids come from the models' MOC3 files: those already exported under the region's
`live2d/model` directory, plus any MOC3 the same job exports before the clip.
Bindings no known model has are dropped and counted in a warning. Segments are
written as Unity evaluates them, so a segment with flat tangents becomes the
equivalent Bezier rather than a line, and `Meta.FadeInTime`/`FadeOutTime` come
from the motion's `Live2DBuildMotionMetaData` object.

### Reusable AssetBundle cache

Set `execution.asset_bundle_cache_dir` (for example
`./Data/asset-bundle-cache`) to keep deobfuscated bundles below
`<cache>/<region>/<bundle path>`. Normal update jobs consult this cache before
the CDN, and cache misses are downloaded and persisted for later runs. A bundle
that only the raw bundle export below wants is not kept there. Existing
deobfuscated caches without hash sidecars remain readable when their size
matches current asset info.

With a cache directory configured, `mode: "prefetch_raw_bundles"` prefetches
every StartApp/OnDemand bundle selected by the region filters into that cache.
Without one it runs the raw bundle export below and nothing else.

### One copy of the files regions have in common

Most of what the regions export is the same to the last byte: cards without text,
songs, voices, videos. With

```yaml
regions:
  tw:
    export:
      share_with: ["jp", "en"]
```

every file that tw exports is compared with the same file of jp, then en, and becomes
a hard link to the first one with the same bytes. A localized file differs and stays a
file of its own. It is also found when the other region delivers it in another of the
directories `startapp`, `ondemand`, `additionalvoice`, `mysekaivoice` and `tutorial`.
Each region's directory stays complete, so readers need not know what is shared. The
regions must be on one filesystem, and a copy of the directories needs hard links
preserved (`rsync -H`) to stay small.

Name all the other regions in each region's `share_with`. Then it does not matter
which one exports a file first.

A job with `mode: "share_files"` goes through everything the region has exported, and
downloads nothing. It finds the same content under any name, not only the same one:
the texture that five bundles bring along, the voice line that is in two of them. That
also works for a region without `share_with`, among its own files. The job reads every
file that is as long as another, and its events report how much was linked and freed.
A file that several regions have frees its space when the last of them has shared, so
run it for each region, one after another: once after setting `share_with`, and then
from time to time, for what the exports since have brought.

Exported files are replaced, never written into, and one that comes out the same is
left alone. That is what keeps a region's new export from changing the others. A
release before 7.12.0 writes into the existing file, and so must not export into
directories that share files. Copy each region's directory without `-H` first, or
download again into an empty one. The same goes for any other program that changes
files there in place.

### Raw bundle export

`regions.<region>.export.raw_bundles` writes original bundles, deobfuscated but
not unpacked, to `<output_dir>/<bundle path>.bundle` (default `output_dir`:
`<asset_save_dir>/AssetBundles`). Both job modes run it.

- `include` and `exclude` are regular expressions over bundle paths; an empty
  `include` selects every bundle. The region's `filters` do not apply, so a
  bundle skipped there can still be exported raw.
- Everything a selected bundle depends on is exported with it, including
  bundles that `exclude` matches.
- `superseded` leaves a match out when the catalogue also has the bundle that
  replaces it.
- Exported revisions are kept next to the region's download record, in
  `<record name>.raw_bundles.json` (`.raw_bundles.android.json` for Android). A
  bundle is fetched again when its catalogue row changes or its file is missing or
  altered.
- The CDN can rebuild a bundle under an unchanged row. The first job of a new
  asset version therefore compares every bundle's `ETag` (one HEAD request each)
  and fetches the ones that differ. A `prefetch_raw_bundles` job does so every
  time. A bundle shared from another region is checked by that region's jobs.
- Files are replaced in one step, and bundles that leave the catalogue are kept.

The bundles are those of the region's `platform`, `ios` (the default) or
`android`, which replaces `{platform}` in the provider's `asset_version_url`,
`asset_info_url_template` and `asset_bundle_url_template`. A template that spells
the platform out keeps working and is not changed by the setting.
`raw_bundles.platform` exports the other platform's bundles while images, audio and
everything else still come from the region's. It needs `{platform}` in the
templates, and a tree of its own:

```yaml
regions:
  tw:
    platform: ios
    provider:
      kind: nuverse
      asset_version_url: "https://cdn.example/{app_version}/Release/online/{platform}/version"
      asset_info_url_template: "https://cdn.example/{app_version}/Release/online/{platform}{asset_version}/AssetBundleInfoNew.json"
      asset_bundle_url_template: "https://cdn.example/{app_version}/Release/online/{bundle_path}"
    export:
      raw_bundles:
        platform: android
        output_dir: "./Data/raw-bundles/tw/android/bundles"
        catalog_dir: "./Data/raw-bundles/tw/android"
```

Such a job reads both platforms' catalogues, and a Nuverse region's `current.json`
names the release that platform is at. If the other platform's catalogue cannot be
fetched, the ordinary export is finished first and the job then fails.

Which platform to choose depends on the reader. The bundles have the same names on
both, nearly the same dependencies, and take up about the same space. The main
difference is the shaders: iOS bundles carry only Metal programs, Android ones Vulkan
and OpenGL ES. Some textures and meshes are also stored in another format. A Unity
player built for one of the two platforms loads only its own.

Several regions can share one copy of what they have in common. A region with
`share_with: ["jp"]` hard-links every bundle that jp has already exported with the
same content, and downloads only the rest. `share_by_name` extends this to
bundles whose builds differ but are interchangeable, such as costume models; do
not use it for localized ones. It applies to the first region of `share_with`
only, since the others can have a costume of their own under the same name in
another colour or an unfinished build. It also leaves out a bundle whose size is
off by more than 1% and 4 KB: there the region has changed the model. Each region's directory stays complete, so readers
need not know which files are shared. The regions must be on one filesystem and
export the same platform, and a copy of the tree needs hard links preserved
(`rsync -H`) to stay small. Run the shared
region first; a copy made before it has the bundle is replaced by a link on the
next job.

With `catalog_dir` set, a job that leaves every selected bundle on disk publishes
the decrypted catalogue as `catalogs/<asset version>.msgpack` and names it in
`current.json`. The catalogue before it is kept, older ones are deleted. While a
selected bundle could not be downloaded, both stay as they were; a failure in the
ordinary export does not hold them back. A catalogue can name a bundle that the
CDN does not have. When the CDN refuses a bundle with 403 or 404 but still serves
another one, the catalogue is published without it. `missing` in `current.json`
names it if it is not on disk, and every job asks for it again. The directory holds one version of
each bundle, not a snapshot per catalogue, so during a job some files are already
newer than the published catalogue.

`link_dirs` names directories of other files in the tree, such as `ui`, that a
region takes over from its `share_with` regions: every job hard-links the files
in them into its own `catalog_dir`. The updater does not create or change the
originals.

Do not run a release before 7.7.0 on a shared directory with `raw_bundles` still
set: it writes into the existing file and so changes it for every region.

### Files for a costume viewer

A browser cannot load a whole catalogue or a region's costume tables. Two settings
add what a costume viewer reads instead:

- `raw_bundles.costume_catalog` lists patterns for the bundles the viewer uses.
  They, and what they depend on, go into
  `catalogs/<asset version>-<digest>.costume.msgpack` with only the CRC, size and
  dependencies of each. `hash` is always empty, because it would take up a third of
  the compressed file: tell two builds of a bundle apart by CRC and size.
  `costumeCatalog` in `current.json` names the file. The name changes with the
  content, so it can be cached for long.
- `costume_master` cuts the master data into `master/characters/<id>.json`, one
  file per game character, in every enabled region with a `catalog_dir`. A file has
  the character's rows of the costume tables and `costume3dSources`: how each
  costume was first given out (card, shop, gacha, pass, pack, event or from the
  start), the year, and which regions have it if `jp` does not.
- `packed_bundles` keeps a brotli copy of every bundle in a costume catalogue,
  `packed/<bundle>-<crc>-<file size>.bundle.br`, with the values from the catalogue.
  `packedBundles` in `current.json` names the directory.
- `master/compact/<id>.json` has the same rows for a client that downloads them
  over the internet, in a tenth of the size. `compactMaster` in `current.json` names
  the directory. A file changes only when the character's rows do: it does not
  contain the data version.

In a compact file a table is `{"<column>": [cells]}`, or `[]` without rows. Three
more keys say how to read the cells:

- `__ENUM__` (always there) has `{"<column>": [values]}`: the cells are indexes into
  the values. A `null` cell stays `null`.
- `__OPTIONAL__` has `{"<column>": true}`: a `null` cell means that the row does not
  have the field. A field that is `null` in some rows and missing in others counts as
  missing in all of them.
- `__DELTA__` has `{"<column>": true}`: every cell after the first is the difference
  from the one before it. Such a column has only integers that JavaScript represents
  exactly.

`costume3ds` and `costume3dModels` have only the fields a viewer reads there. A client
should ignore keys and columns it does not know, and fall back to
`master/characters/` if there is no `compactMaster`.

`costume_master` is independent of the asset jobs. Every `interval_secs` it asks
`{registry_url}/v1/master/{region}/current` for the region's tables, downloads
those with a new SHA-256 and rewrites the files of the regions they matter to. The
other regions' costumes are compared with `jp`, so `jp` has to be enabled.
`table_urls` can name a faster place to download a region's tables from, with
`{commit}` and `{name}` filled in from the registry's answer; a file that does not
have the SHA-256 the registry names is fetched from the registry instead. While a
region cannot be read, its last files stay. Cutting all five regions takes a few
seconds and up to 2 GB of memory.

It also keeps `dataVersion`, `appHash` and, outside Nuverse regions, `appVersion` in
`current.json` up to date. `/healthz` reports it as `costume_master`, with the
number of consecutive failed polls.

`packed_bundles` is independent of the asset jobs, too. A bundle's own compression is
removed before it is packed, which makes the copy smaller; what a browser gets is a
UnityFS bundle with the same content and stored blocks. This has these consequences:

- The web server has to send the `.br` files with `Content-Encoding: br` and
  `Content-Type: application/octet-stream`, and must not compress them again.
- A client that finds no copy (404) has to load the bundle itself. New bundles are
  published at once and their copies follow, and `packedBundles` stays in `current.json`
  in the meantime.
- The name follows the catalogue row, not the file. When the CDN rebuilds a bundle
  under an unchanged row, or the region a bundle is shared from replaces it, the copy
  is made again under the same name. Let caches keep it for a day at most, and a 404
  only briefly.
- Regions that share a bundle as hard links share the copy as well. Copies of bundles
  that left the catalogue are deleted.
- The first run takes hours of CPU time. `concurrency` limits how many cores it uses.
  Interrupting it loses only the bundles in progress. `/healthz` reports the
  bundles left as `packed_bundles.pending`.

The catalogues and the character files have a gzip copy next to them (`.gz`) for web
servers that serve precompressed files.

## Image rules

`export.images.formats` applies to every image of a region. `export.images.rules`
encodes some of them differently, for example to give a web page small thumbnails and
keep the PNG files for everyone else:

```yaml
regions:
  jp:
    export:
      images:
        formats: ["png"]
        rules:
          - pattern: "^(startapp/)?thumbnail/costume/"
            formats: ["png", "webp"]
            webp_quality: 85
          - pattern: "^(startapp/)?character/member/"
            formats: ["webp"]
            webp_lossless: true
```

- `pattern` is matched against the image's path below the region's directory, with
  `/` and without the extension. With `by_category: true` it starts with the
  category, such as `startapp/`. The first rule that matches decides.
- `formats` replaces the region's formats; without it they stay.
- `webp_quality` (1 to 100) makes the WebP file lossy. The alpha channel stays
  lossless, but the colour of fully transparent pixels is not kept. Without it,
  `webp_lossless` decides, and without that the setting in `backends.image`.

As an example, 60 costume thumbnails of 128x128 take 20.0 KB each as PNG, 13.1 KB as
lossless WebP and 3.1 KB at quality 85.

A rule applies to images exported from then on. To apply it to those already there,
remove their bundles from the region's download record while no job is running, and
start an update: it downloads and exports just those again.

### Copies for web pages

A rule puts the WebP file beside the PNG file, among the exports, where every program
that reads the exports finds it. `export.images.web` makes lossy WebP copies in a
directory of their own instead, for each region that sets it:

```yaml
regions:
  jp:
    paths:
      asset_save_dir: ./Data/jp-assets
    export:
      images:
        formats: ["png"]
        web:
          dir: ./Data/webp/jp-assets
          include:
            - "^(startapp/)?music/jacket/"
            - "^((startapp|ondemand)/)?character/member/.*/card_(normal|after_training)$"
          quality: 85
          # upload_providers: ["garage-webp"]
```

- `include` is matched like the `pattern` of a rule. `startapp/music/jacket/a/a.png`
  gets the copy `<dir>/startapp/music/jacket/a/a.webp`.
- `dir` must be outside every region's `asset_save_dir` and every other `web.dir`.
- `quality` (1 to 100) defaults to `backends.image.webp_quality`.
- An export makes the copies of its images right away. Regions that share files
  (`share_with`) also share the copies.
- `upload_providers` names the storage providers that get them. Without it they stay on
  disk, also when the exports are uploaded. Give them a provider with a prefix of its own,
  such as `webp/{region}-assets`, or they end up beside the exports.

A job with `mode: "web_images"` makes the copies that are missing or older than their
image from the PNG files on disk, and deletes those whose image is gone or no longer
included. It downloads and uploads nothing. Run it once after setting `web`, and after
changing `include`. After changing `quality`, delete `dir` first: a copy does not tell
how it was made. A region that deletes its images after the upload cannot run it.

## Video quality

An exported MP4 is encoded with a constant quality instead of a fixed bitrate. Set it
per region with `export.video.crf` (H.264, 1 to 51, default 18); a lower number means
better quality and a larger file. An FFmpeg build whose H.264 encoder has no such mode
uses 4 Mbps instead:

```yaml
regions:
  jp:
    export:
      video:
        formats: ["mp4"]
        crf: 18
```

Six 2D music videos (576x328, MPEG-1 of about 1.4 Mbps in the game), 20 seconds of each,
compared with the original:

| Setting | Average bitrate | VMAF, average | VMAF, lowest |
|---|---|---|---|
| 4 Mbps (`ffi` backend up to 7.13.0) | 4041 kbps | 98.8 | 97.6 |
| `crf: 18` | 1370 kbps | 97.4 | 96.0 |
| `crf: 20` | 1083 kbps | 96.6 | 94.9 |
| `crf: 22` | 839 kbps | 95.5 | 93.7 |

A new value applies to the videos that are exported from then on. To encode the existing
ones again, remove their bundles from the region's download record and run an update.

## Runtime app versions

Nuverse regions put `provider.app_version` into their CDN URLs, and every region
sends `runtime.unity_version` as `X-Unity-Version` and uses it for Unity export.
Both can change at runtime without a restart. The YAML values are the starting
point; runtime overrides live in `app_version_sync.state_file` (default
`./Data/runtime-versions.json`, written atomically) and survive restarts. A job
takes the values current when it is created and keeps them for its whole run.

An app-version candidate is adopted only when it parses (`x.y.z` or
`x.y.z.w`), is newer than the current value, and the region's version URL
answers it with a numeric asset version. Older candidates are refused and a
failed probe keeps the current value. `force: true` skips the probe and the
downgrade check.

Nuverse keys its CDN by the bundle version, which stays `x.y.0` when a store
republishes the client as `x.y.z` without new assets. When the version URL
answers 404 for an `x.y.z` candidate with a non-zero patch, the probe is
repeated for `x.y.0`. If `x.y.0` answers and is the current value, the region
is up to date (no failure is counted); if it answers and is newer, it is
adopted as `x.y.0`.
Any other probe failure, or a 404 for `x.y.0` too, keeps the current value as
before. Candidates come from:

- the registry poller (`app_version_sync.enabled`), which reads `appVersion` from
  `{registry_url}/v1/master/{region}/current` for every enabled Nuverse region
  each `interval_secs`. Regions are polled independently, so one region's
  registry or CDN failure never holds back another. After adopting a version it
  submits an update job when `auto_submit` is on, waiting until the region has
  no active job;
- `PUT /v2/regions/{region}/app-version` with
  `{"app_version": "...", "unity_version": "...", "force": false}` (either
  field; `unity_version` works for every region, `app_version` only for Nuverse);
- the optional `app_version` of `POST /v2/assets/update`. It never fails the
  request: the response's `app_version` field says whether it was adopted, and
  regions without an app version ignore it.

Precedence: the newest value wins. A manual override stays until the registry
reports a newer version; the poller never replaces it with an older one. A
forced override is a pin (for example a rollback away from a broken build):
the poller and update requests leave it alone until another `PUT` replaces it
or `DELETE` reverts it.
`DELETE /v2/regions/{region}/app-version` (optionally `?field=app_version` or
`?field=unity_version`) reverts to the YAML values; the poller may then adopt
the registry version again on its next run. At startup an app-version override
the YAML has caught up with is dropped unless it was forced.

`GET /v2/regions` lists the effective, configured and overridden values and,
while the poller is on, its per-region status. `/healthz` adds an
`app_version_sync` block with `max_consecutive_probe_failures` and
`max_consecutive_registry_failures` (plus per-region counters) for alerting.

```yaml
app_version_sync:
  enabled: true
  registry_url: "http://registry.example:8080"
  interval_secs: 60
  auto_submit: true
  request_timeout_secs: 15
  state_file: "./Data/runtime-versions.json"
```

## Skipping unchanged uploads

A changed bundle is exported as a whole, so most of its files are the same as
before. With `regions.<region>.upload.skip_unchanged: true` the updater asks the
storage for each object first (`HEAD`) and uploads only files whose size,
content type or content differ. The content is compared through the `ETag` of S3:
the MD5 of the object, or for an upload in parts of 8 MiB the MD5 of their MD5s.

- When an object cannot be compared, the file is uploaded: no read permission, no
  `ETag`, encryption with other `ETag`s, parts of another size, an `fs` provider.
- Access rights are not compared. After a change of `public_read`, turn the option
  off for the next export of the files.
- `GET /v2/jobs/{id}` counts `progress.uploaded_files` and
  `progress.unchanged_files`, once per provider. A failed upload counts nothing,
  its bundle is exported again.

## Cloud asset inventory publication

Set `regions.<region>.upload.publish_asset_index: true` to publish a complete
inventory after an update finishes with no failed bundle downloads, exports or
uploads. Raw bundle prefetch jobs never publish. Publication runs while the
JobManager holds the same region lock as asset writes and remains inside the
job timeout. Cancelled and partially failed updates leave the previous pointer.

The upload provider root must end in `<region>-assets` (for example,
`root: "{region}-assets"` in the shared Garage bucket). The publisher opens the
parent namespace so inventory keys retain `jp-assets/...`, while the pointer is
`indexes/assets/v1/jp/current.json`. An empty S3 root is supported when canonical
`<region>-assets/` object keys already exist. Other layouts are rejected;
publication never renames existing assets or invents a prefix for a partial list.

The publisher streams the full region listing, writes deterministic immutable
JSON shards addressed by SHA-256, and checks the full listing again before
advancing the pointer. It refuses empty regions, invalid keys, changed assets,
corrupt shards, more than 500,000 objects, or shards over 64 MiB. JSON uses
`sonic-rs`; the manifest revision hashes sorted `prefix + NUL + shard SHA256 + LF`
records, making it independent of JSON formatting in Cloud or other producers.
The current pointer is written only after every selected provider has prepared
and verified its inventory. Pointer writes across providers are not atomic;
if one write fails, a previously promoted provider still contains a complete,
verified inventory and rerunning the job repairs the remaining destinations.
Other processes writing the same region must use the same publication protocol
and external serialization; the in-process lock does not coordinate services.

Publication also generates the BPM index from both `startapp` and `ondemand`
chart prefixes. An unreadable or malformed chart fails the entire publication;
it never publishes an index that silently omits that chart. A verified BPM blob
is reused when the resource revision has not changed.

Publication failures make the update job fail even when asset uploads already
finished. `GET /v2/jobs/{id}` exposes `status: "failed"` and the error in both
`message` and `failure.message`; the existing `job failed` error log includes
the same message, job ID and region. Publication errors identify the provider
and a fixed stage: `inventory_prepare`, `bpm_index`, `inventory_verify` or
`pointer_publish`. Preparation, BPM generation and verification failures leave
every existing `current.json` unchanged. Pointer-write failures preserve each
provider's last complete pointer, subject to the cross-provider limitation
above. Correct the failed asset or storage operation and rerun the update;
successful uploads are not rolled back.

## Runtime Tuning

- AssetStudio exports directly call the linked `unity-rs-core` library.
  `HARUKI_ASSET_STUDIO_READ_BATCH_SIZE` controls object-read chunking; the
  existing CPU budget controls concurrent blocking export work.
- The container image sets `MALLOC_ARENA_MAX=32`. Export and encode workers
  allocate heavily, and a small arena cap makes them wait on glibc's arena
  locks: on a 48-core host, with the bundles already cached, the image rule
  took 8.0 s with 4 arenas and 5.8 s with 32, the `music/short` rule 27.4 s
  and 20.5 s. A job that downloads its bundles is bound by the download, and
  there the larger cap saves about a tenth of the CPU time. Resident memory
  after a job grows from about 0.5 GiB to 1 GiB. Lower it on a
  memory-constrained host; removing the cap is slightly faster again and
  holds about 2 GiB.
- `resources.memory.max_in_flight_bundle_bytes` is a soft memory guard. The default
  `0` disables it. On small Linux hosts, set it to the amount of bundle work the
  process may keep in memory, for example
  `HARUKI_MAX_IN_FLIGHT_BUNDLE_BYTES=4294967296`. The same process-wide ceiling
  also bounds estimated image decode/encode scratch memory across concurrent
  regions and jobs; an individual oversized image runs alone.
- `resources.cpu.budget_auto` and `resources.cpu.budget_ratio` size the
  CPU-heavy tasks. The default uses the available CPU budget for
  full-throughput export runs; lower it on shared or memory-constrained hosts.
- `resources.cpu.throttle.enabled` is optional and defaults to `false`. Enable
  it only when the process should actively wait based on sampled process-tree
  CPU usage; leave it disabled for full-throughput export runs.
- `backends.image` controls Rust-side image encoding. Keep
  `png_compression: fast` for high-throughput exports unless smaller PNG output
  is more important than CPU time. `oxipng` makes the smallest files, about a fifth
  smaller than `fast`, but takes roughly a hundred times its CPU time. All settings
  are lossless and keep the four channels. WebP is lossless with `webp_lossless: true` (the
  default), else lossy with `webp_quality` (85). See
  [Image rules](#image-rules) to choose it for some images only.
- `concurrency.post_process` limits bundle post-processing. Keep it near the
  CPU budget for production full exports, and raise `concurrency.images` for
  image-heavy paths such as `character/member`.
- `concurrency.media_encode` is the legacy aggregate FFmpeg/rsmpeg cap, while
  `concurrency.audio_encode` and `concurrency.video_encode` split audio and
  video encode pressure. Keep video encoding lower on memory-constrained hosts
  because x264 keeps per-encoder frame queues; audio encoding can usually run
  much wider.
- `concurrency.auto_tune` (default `false`) sizes the CPU-bound pools for the
  host instead of taking the configured numbers literally. **Enable it on hosts
  wider than the roughly 10 cores the shipped defaults were tuned for.** With it
  off, `audio_encode: 12` means twelve busy cores whether the machine has ten or
  sixty-four: on a 64-core EPYC 7B13 that held the `music/long` rule to 12 cores
  and 290 s, where widening finished the identical work in 74 s. Auto-tuning
  treats each configured value as a floor, raises it to a core-count-derived
  width (`usm` to `cpus / 2`, `video_encode` to `cpus / 4` since each x264
  instance is already several threads, the rest — `post_process` included — to
  the CPU budget), then applies the existing caps. `download` and `upload` are
  left alone because the remote endpoint bounds them. Note that
  `concurrency.post_process` caps every other CPU pool in practice, since audio
  and image work runs inside a bundle's post-process slot: setting it below the
  budget holds the whole pipeline there no matter how wide the other pools are.
- Leave `auto_tune` off when you need to hand-hold a pool. A floor overrides
  that intent, and on a narrow host enabling it can also *narrow* one pool:
  `video_encode` follows `cpus / 4` in both directions, so an 8-core host
  resolves the shipped `4` down to `2`. Compared with earlier releases of
  auto-tuning the widening is inert at or below 12 cores, but "inert" is
  relative to auto-tuning, not to leaving it off.
- Normal progress logging emits bundle-level start/completion/failure lines.
  Use debug logging for detailed download, unity-rs, export, and post-process
  phase traces.
## Benchmark Snapshot

Four generations of this service on two machines. `main` is measured after the
image pipeline moved its encode to where the texture is decoded; the generations
it is compared against are unchanged.

| Version | Unity engine |
| --- | --- |
| Rust v7 | `unity-rs` compiled into the binary (current `main`) |
| Rust v6.0.5 | AssetStudio FFI via a resident NativeAOT worker |
| Rust v5.2.2 | AssetStudioModCLI, one subprocess per bundle |
| Go v4.0.1-dev | AssetStudioModCLI, one subprocess per bundle |

In both environments `cridecoder` is pinned to 0.3.5 in every Rust version, so
the audio and video rules compare pipelines rather than decoder revisions, and
the corpus is served to every version over one local HTTP server — v5, v6 and
the Go build have no local-cache option, so this is the only way to put all four
on the same footing. Export settings are matched: PNG only, MP3 audio, and video
via USM to m2v to ffmpeg. Wall clock comes from each service's own clock, CPU
from the container cgroup, and peak RSS from sampling the process tree.

### Environment A — 48 cores, JP corpus

`Haruki-JP01-YHM01`, EPYC 7B12 pinned to 48 cores, Debian trixie container,
ffmpeg 7.1, `unity-rs-core` 0.5.1. JP corpus, `asset_version 6.8.0.10`. **Span**
is the instrumented bundle phase — first bundle starting to last one finishing,
excluding asset-info planning and record persistence.

#### `image` — 12 image-bearing trees, 16 844 bundles → 36 GB out

| Version | Wall | CPU | Cores | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| **Rust v7** | **36.6 s** | **1 258 s** | 34.5 | **7.4 GB** |
| Rust v6 | 58.6 s | 2 152 s | 36.7 | 16.9 GB |
| Rust v5 | 421.2 s | 19 876 s | 47.2 | 13.2 GB |
| Go v4 | 422.6 s | 19 619 s | 46.4 | 11.6 GB |

#### `music/short` — 1 779 bundles · `movie/gacha` — 547 bundles

| Version | `music/short` | | | `movie/gacha` | | |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| | Wall | CPU | RSS | Wall | CPU | RSS |
| Rust v7 | 16.9 s | 764 s | 0.9 GB | 98.6 s | 4 658 s | 5.9 GB |
| Rust v6 | 17.1 s | 769 s | 1.6 GB | 99.2 s | 4 682 s | 6.9 GB |
| Rust v5 | 32.4 s | 1 452 s | 3.1 GB | 97.5 s | 4 626 s | 12.5 GB |
| Go v4 | 73.1 s | 1 612 s | 1.3 GB | 642.3 s | 7 592 s | 12.7 GB |

### Environment B — 10 cores, CN corpus

`Haruki-JP02-NRT01`, Ryzen 9 3950X pinned to 10 cores, Debian trixie container,
ffmpeg 7.1, `unity-rs-core` 0.5.1. CN corpus, `asset_version 39`.

| Rule | Version | Wall | CPU | Cores | Peak RSS | Output |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `^character/member/` | **Rust v7** | **22.4 s** | **208 s** | 9.3 | **555 MB** | 6 922 |
| 1250 bundles | Rust v6 | 34.9 s | 309 s | 8.9 | 2 337 MB | 4 479 |
| | Rust v5 | 268.7 s | 2 655 s | 9.9 | 1 743 MB | 4 478 |
| | Go v4 | 273.3 s | 2 657 s | 9.7 | 1 562 MB | 4 478 |
| `^music/short` | Rust v7 | 60.7 s | 594 s | 9.8 | **262 MB** | 6 226 |
| 1555 bundles | Rust v6 | 61.3 s | 598 s | 9.8 | 478 MB | 3 116 |
| | Rust v5 | 119.0 s | 1 065 s | 9.0 | 775 MB | 3 115 |
| | Go v4 | 129.1 s | 1 148 s | 8.9 | 600 MB | 3 115 |
| `movie/gacha` | Rust v7 | 76.3 s | 750 s | 9.8 | 2 128 MB | 400 |
| 100-bundle subset | Rust v6 | 75.9 s | 748 s | 9.9 | 2 363 MB | 202 |
| | **Rust v5** | **75.5 s** | 745 s | 9.9 | 2 686 MB | 200 |
| | Go v4 | 165.2 s | 1 208 s | 7.3 | 10 460 MB | 200 |

The v5 and Go rows here were recorded before this host was reinstalled; neither
version was touched since. Re-running v6 is what makes them usable: it came back
at +0.5%, +0.2% and −0.1% of its pre-reinstall wall clock on the three rules,
and within 1 MB of its peak RSS, so the rebuilt host is the same measuring
instrument. Had it not reproduced, those rows would have had to go too.

### Reading it

- **The AssetStudio subprocess costs less the more of the work FFmpeg does.**
  The two CLI-based generations are 11x behind on images, 2–4x on audio, and
  level on video — where v5 is in fact the fastest row on the narrow host.
  Starting a process per bundle is the whole story when AssetStudio does the
  decoding, and invisible when x264 does.
- **Saturating the cores is not the same as being efficient.** On 48 cores v5's
  image row has the highest utilisation on the board, 47.2 of 48, while taking
  eleven times as long and sixteen times the CPU. Every core is busy starting
  sixteen thousand subprocesses.
- **v7 wins the image rule on both machines** — 1.60x faster than v6 on 42% less
  CPU at 48 cores, 1.56x on 33% less at 10 — while emitting 1.5–2x as many files,
  because unity-rs dumps more MonoBehaviour typetrees.
- **v7's image memory is now a fraction of everyone else's**: 7.4 GB against
  v6's 16.9 on the wide host, 555 MB against 2 337 on the narrow one. Encoding
  where the texture is decoded, rather than queueing the decoded RGBA for a
  later stage, is what changed: an RGBA surface is 2.5–4x its encoded form, and
  the queue it used to sit in was as deep as `download + post_process * 2`
  bundles. Peak RSS fell 67% on the wide host and 71% on the narrow one.
- **On audio and video the engine barely matters** — the Rust generations land
  within 1% on video, because `cridecoder` and FFmpeg do the work and the Unity
  parser only extracts the container.
- **Go's weakness is its own pipeline, not AssetStudio.** It matches v5 on
  images (same CLI, same subprocess-per-bundle cost) but is 6.6x slower on video
  at 11.8 of 48 cores, where v5 drives the identical CLI at 47.5. Whenever the
  real work returns to its own process, it stops scaling.

### What these numbers are not

- **One run per cell**, except v7's image row on each host, which is the mean of
  two runs that agreed within 2%. Wall clock repeats to better than 1%; peak RSS
  is noisier, so treat memory differences under 10% as noise.
- **The two environments are not comparable to each other.** Different corpus,
  different rules, different core count.
- **Outputs match on the assets, not on metadata.** v7 emits 1.5–2x as many
  files as the older generations at identical PNG, MP3 and MP4 counts; the
  difference is JSON. Those configurations have no asset-type selector, so it
  cannot be configured away.
- **v7's `music/short` and `movie/gacha` rows in Environment A** were recorded
  just before the image-path change and have not been re-run at 48 cores. The
  change touches only the image write path, and Environment B measured those two
  rules across it at −0.1% and +0.2%.

Each cell also produced a JSON record -- component versions, start-of-cell
load, CPU accounting method, concurrency width -- alongside a long-form
write-up. Those live in the benchmark workspace, which is kept out of this
repository; the tables above are the published form of them.

## Verification

- Run formatting, lint, and the Rust test suite before submitting changes:

  ```bash
  cargo fmt --all -- --check
  cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
  cargo test --locked --workspace
  ```

- SonarQube CI consumes workspace LCOV and enforces 90% line coverage both
  overall and on pull-request changes. Reproduce the overall gate with:

  ```bash
  cargo llvm-cov --locked --workspace --lcov --output-path lcov.info --fail-under-lines 90
  ```

- Real codec sample baselines are opt-in. Put `0703.usm` and
  `se_0126_01.acb` in an external directory and run with
  `HARUKI_CODEC_SAMPLE_DIR=/path/to/codec-samples`; otherwise those sample
  checks skip while the rest of the suite still runs.
