use std::fmt::{Display, Formatter};
use std::path::Path;

use tokio::process::Command;

use crate::{
    remove_file_if_exists, retry_async, retry_sync, ExportPipelineError, MediaBackend, PendingFile,
    RetryOptions as RetryConfig,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameRate {
    pub numerator: i32,
    pub denominator: i32,
}

impl FrameRate {
    pub fn from_tuple((numerator, denominator): (i32, i32)) -> Self {
        Self {
            numerator,
            denominator,
        }
    }
}

impl Display for FrameRate {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        if self.denominator <= 1 {
            write!(f, "{}", self.numerator)
        } else {
            write!(f, "{}/{}", self.numerator, self.denominator)
        }
    }
}

/// Puts a converted file into place.
fn commit(converted: PendingFile, target: &Path) -> Result<(), ExportPipelineError> {
    converted
        .commit()
        .map_err(|source| ExportPipelineError::Io {
            path: target.to_path_buf(),
            source,
        })
}

pub async fn convert_usm_to_mp4_with_backend(
    usm_file: &Path,
    mp4_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    crf: u8,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(mp4_file);
    let output = pending.path();
    run_media_backend(
        backend,
        retry,
        "usm->mp4",
        || media_ffi::convert_usm_to_mp4(usm_file, output, crf),
        || async { convert_usm_to_mp4_cli(usm_file, output, ffmpeg_path, crf, retry).await },
    )
    .await?;
    commit(pending, mp4_file)
}

async fn convert_usm_to_mp4_cli(
    usm_file: &Path,
    mp4_file: &Path,
    ffmpeg_path: &str,
    crf: u8,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    retry_async(
        retry,
        "ffmpeg usm->mp4",
        |_| async {
            run_ffmpeg(
                ffmpeg_path,
                &[
                    "-i",
                    &usm_file.to_string_lossy(),
                    "-c:v",
                    "libx264",
                    "-crf",
                    &crf.to_string(),
                    "-c:a",
                    "aac",
                    "-b:a",
                    "192k",
                    "-movflags",
                    "+faststart",
                    "-y",
                    &mp4_file.to_string_lossy(),
                ],
            )
            .run_async()
            .await
        },
        is_retryable_command_error,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn convert_m2v_to_mp4_with_backend(
    m2v_file: &Path,
    mp4_file: &Path,
    delete_original: bool,
    ffmpeg_path: &str,
    backend: MediaBackend,
    frame_rate: Option<FrameRate>,
    crf: u8,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(mp4_file);
    let output = pending.path();
    run_media_backend(
        backend,
        retry,
        "m2v->mp4",
        || media_ffi::convert_m2v_to_mp4(m2v_file, output, frame_rate, crf),
        || async {
            convert_m2v_to_mp4_cli(m2v_file, output, ffmpeg_path, frame_rate, crf, retry).await
        },
    )
    .await?;
    commit(pending, mp4_file)?;
    if delete_original {
        remove_file_if_exists(m2v_file).map_err(|source| ExportPipelineError::Io {
            path: m2v_file.to_path_buf(),
            source,
        })?;
    }
    Ok(())
}

pub async fn convert_m2v_bytes_to_mp4_with_backend(
    m2v_bytes: &[u8],
    mp4_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    frame_rate: Option<FrameRate>,
    crf: u8,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(mp4_file);
    let output = pending.path();
    run_media_backend(
        backend,
        retry,
        "m2v-bytes->mp4",
        || media_ffi::convert_m2v_bytes_to_mp4(m2v_bytes, output, frame_rate, crf),
        || async {
            // `temp_path` removes the file on drop (success or error), no manual cleanup needed.
            let temp_path = write_cli_input_temp_file(".m2v", m2v_bytes)?;
            convert_m2v_to_mp4_cli(&temp_path, output, ffmpeg_path, frame_rate, crf, retry).await
        },
    )
    .await?;
    commit(pending, mp4_file)
}

async fn convert_m2v_to_mp4_cli(
    m2v_file: &Path,
    mp4_file: &Path,
    ffmpeg_path: &str,
    frame_rate: Option<FrameRate>,
    crf: u8,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let mut args = Vec::new();
    if let Some(rate) = frame_rate {
        args.push("-r".to_string());
        args.push(rate.to_string());
    }
    args.push("-i".to_string());
    args.push(m2v_file.to_string_lossy().to_string());
    args.push("-c:v".to_string());
    args.push("libx264".to_string());
    args.push("-crf".to_string());
    args.push(crf.to_string());
    if let Some(rate) = frame_rate {
        args.push("-r".to_string());
        args.push(rate.to_string());
    }
    args.push("-y".to_string());
    args.push(mp4_file.to_string_lossy().to_string());

    retry_async(
        retry,
        "ffmpeg m2v->mp4",
        |_| async {
            let refs: Vec<&str> = args.iter().map(String::as_str).collect();
            run_ffmpeg(ffmpeg_path, &refs).run_async().await
        },
        is_retryable_command_error,
    )
    .await
}

pub fn convert_wav_to_mp3_with_backend(
    wav_file: &Path,
    mp3_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(mp3_file);
    let output = pending.path();
    run_media_backend_sync(
        backend,
        retry,
        "wav->mp3",
        || media_ffi::convert_wav_to_mp3(wav_file, output),
        || convert_wav_to_mp3_cli(wav_file, output, ffmpeg_path, retry),
    )?;
    commit(pending, mp3_file)
}

pub fn convert_wav_bytes_to_mp3_with_backend(
    wav_bytes: &[u8],
    mp3_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(mp3_file);
    let output = pending.path();
    run_media_backend_sync(
        backend,
        retry,
        "wav-bytes->mp3",
        || media_ffi::convert_wav_bytes_to_mp3(wav_bytes, output),
        || convert_wav_bytes_to_mp3_cli(wav_bytes, output, ffmpeg_path, retry),
    )?;
    commit(pending, mp3_file)
}

pub fn convert_hca_bytes_to_mp3_with_backend(
    hca_bytes: &[u8],
    mp3_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(mp3_file);
    let output = pending.path();
    run_media_backend_sync(
        backend,
        retry,
        "hca-bytes->mp3",
        || media_ffi::convert_hca_bytes_to_mp3(hca_bytes, output),
        || {
            let wav_bytes = crate::codec::decode_hca_bytes_to_wav_bytes(hca_bytes)?;
            convert_wav_bytes_to_mp3_cli(&wav_bytes, output, ffmpeg_path, retry)
        },
    )?;
    commit(pending, mp3_file)
}

fn convert_wav_to_mp3_cli(
    wav_file: &Path,
    mp3_file: &Path,
    ffmpeg_path: &str,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    retry_sync(
        retry,
        "ffmpeg wav->mp3",
        |_| {
            run_ffmpeg_sync(
                ffmpeg_path,
                &[
                    "-i",
                    &wav_file.to_string_lossy(),
                    "-b:a",
                    "320k",
                    "-y",
                    &mp3_file.to_string_lossy(),
                ],
            )
        },
        is_retryable_command_error,
    )
}

fn convert_wav_bytes_to_mp3_cli(
    wav_bytes: &[u8],
    mp3_file: &Path,
    ffmpeg_path: &str,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    // `temp_path` removes the file on drop (success or error), no manual cleanup needed.
    let temp_path = write_cli_input_temp_file(".wav", wav_bytes)?;
    convert_wav_to_mp3_cli(&temp_path, mp3_file, ffmpeg_path, retry)
}

pub fn convert_wav_to_flac_with_backend(
    wav_file: &Path,
    flac_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(flac_file);
    let output = pending.path();
    run_media_backend_sync(
        backend,
        retry,
        "wav->flac",
        || media_ffi::convert_wav_to_flac(wav_file, output),
        || convert_wav_to_flac_cli(wav_file, output, ffmpeg_path, retry),
    )?;
    commit(pending, flac_file)
}

pub fn convert_wav_bytes_to_flac_with_backend(
    wav_bytes: &[u8],
    flac_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(flac_file);
    let output = pending.path();
    run_media_backend_sync(
        backend,
        retry,
        "wav-bytes->flac",
        || media_ffi::convert_wav_bytes_to_flac(wav_bytes, output),
        || convert_wav_bytes_to_flac_cli(wav_bytes, output, ffmpeg_path, retry),
    )?;
    commit(pending, flac_file)
}

pub fn convert_hca_bytes_to_flac_with_backend(
    hca_bytes: &[u8],
    flac_file: &Path,
    ffmpeg_path: &str,
    backend: MediaBackend,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    let pending = PendingFile::new(flac_file);
    let output = pending.path();
    run_media_backend_sync(
        backend,
        retry,
        "hca-bytes->flac",
        || media_ffi::convert_hca_bytes_to_flac(hca_bytes, output),
        || {
            let wav_bytes = crate::codec::decode_hca_bytes_to_wav_bytes(hca_bytes)?;
            convert_wav_bytes_to_flac_cli(&wav_bytes, output, ffmpeg_path, retry)
        },
    )?;
    commit(pending, flac_file)
}

fn convert_wav_to_flac_cli(
    wav_file: &Path,
    flac_file: &Path,
    ffmpeg_path: &str,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    retry_sync(
        retry,
        "ffmpeg wav->flac",
        |_| {
            run_ffmpeg_sync(
                ffmpeg_path,
                &[
                    "-i",
                    &wav_file.to_string_lossy(),
                    "-compression_level",
                    "12",
                    "-y",
                    &flac_file.to_string_lossy(),
                ],
            )
        },
        is_retryable_command_error,
    )
}

fn convert_wav_bytes_to_flac_cli(
    wav_bytes: &[u8],
    flac_file: &Path,
    ffmpeg_path: &str,
    retry: &RetryConfig,
) -> Result<(), ExportPipelineError> {
    // `temp_path` removes the file on drop (success or error), no manual cleanup needed.
    let temp_path = write_cli_input_temp_file(".wav", wav_bytes)?;
    convert_wav_to_flac_cli(&temp_path, flac_file, ffmpeg_path, retry)
}

/// Write `bytes` to a fresh temp file and return its [`tempfile::TempPath`] guard. The file is
/// removed when the returned guard is dropped, so it is cleaned up on BOTH the success and the
/// error path of the conversion that consumes it (previously `.keep()` detached the RAII guard and
/// leaked the file on every conversion failure).
fn write_cli_input_temp_file(
    suffix: &str,
    bytes: &[u8],
) -> Result<tempfile::TempPath, ExportPipelineError> {
    let temp_root = std::env::temp_dir();
    let mut temp_file = tempfile::Builder::new()
        .suffix(suffix)
        .tempfile_in(&temp_root)
        .map_err(|source| ExportPipelineError::Io {
            path: temp_root.clone(),
            source,
        })?;
    std::io::Write::write_all(&mut temp_file, bytes).map_err(|source| ExportPipelineError::Io {
        path: temp_file.path().to_path_buf(),
        source,
    })?;
    Ok(temp_file.into_temp_path())
}

async fn run_media_backend<Ffi, Cli, CliFuture>(
    backend: MediaBackend,
    retry: &RetryConfig,
    operation: &str,
    mut ffi: Ffi,
    cli: Cli,
) -> Result<(), ExportPipelineError>
where
    Ffi: FnMut() -> Result<(), ExportPipelineError>,
    Cli: FnOnce() -> CliFuture,
    CliFuture: std::future::Future<Output = Result<(), ExportPipelineError>>,
{
    match backend {
        MediaBackend::Cli => cli().await,
        MediaBackend::Ffi => retry_sync(
            retry,
            &format!("ffmpeg ffi {operation}"),
            |_| ffi(),
            is_retryable_command_error,
        ),
        MediaBackend::Auto => match retry_sync(
            retry,
            &format!("ffmpeg ffi {operation}"),
            |_| ffi(),
            is_retryable_command_error,
        ) {
            Ok(()) => Ok(()),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "FFmpeg FFI media backend failed; falling back to CLI"
                );
                cli().await
            }
        },
    }
}

fn run_media_backend_sync<Ffi, Cli>(
    backend: MediaBackend,
    retry: &RetryConfig,
    operation: &str,
    mut ffi: Ffi,
    cli: Cli,
) -> Result<(), ExportPipelineError>
where
    Ffi: FnMut() -> Result<(), ExportPipelineError>,
    Cli: FnOnce() -> Result<(), ExportPipelineError>,
{
    match backend {
        MediaBackend::Cli => cli(),
        MediaBackend::Ffi => retry_sync(
            retry,
            &format!("ffmpeg ffi {operation}"),
            |_| ffi(),
            is_retryable_command_error,
        ),
        MediaBackend::Auto => match retry_sync(
            retry,
            &format!("ffmpeg ffi {operation}"),
            |_| ffi(),
            is_retryable_command_error,
        ) {
            Ok(()) => Ok(()),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "FFmpeg FFI media backend failed; falling back to CLI"
                );
                cli()
            }
        },
    }
}

fn run_ffmpeg<'a>(ffmpeg_path: &'a str, args: &'a [&'a str]) -> FfmpegCommand<'a> {
    FfmpegCommand { ffmpeg_path, args }
}

fn run_ffmpeg_sync(ffmpeg_path: &str, args: &[&str]) -> Result<(), ExportPipelineError> {
    let output = std::process::Command::new(ffmpeg_path)
        .args(ffmpeg_quiet_args())
        .args(args)
        .output()
        .map_err(|source| ExportPipelineError::Spawn {
            program: ffmpeg_path.to_string(),
            source,
        })?;
    map_command_output(ffmpeg_path, output)
}

struct FfmpegCommand<'a> {
    ffmpeg_path: &'a str,
    args: &'a [&'a str],
}

impl<'a> FfmpegCommand<'a> {
    async fn run_async(self) -> Result<(), ExportPipelineError> {
        let output = Command::new(self.ffmpeg_path)
            .args(ffmpeg_quiet_args())
            .args(self.args)
            .output()
            .await
            .map_err(|source| ExportPipelineError::Spawn {
                program: self.ffmpeg_path.to_string(),
                source,
            })?;
        map_command_output(self.ffmpeg_path, output)
    }
}

fn ffmpeg_quiet_args() -> [&'static str; 3] {
    ["-hide_banner", "-loglevel", "error"]
}

fn is_retryable_command_error(err: &ExportPipelineError) -> bool {
    match err {
        ExportPipelineError::Spawn { source, .. } => is_retryable_spawn_error(source),
        // Only retry a non-zero ffmpeg exit when the output hints at a transient/resource problem.
        // Deterministic failures (corrupt/unsupported input, bad codec, invalid args) would fail
        // identically on every attempt, so retrying just wastes the encode slot and wall-clock.
        ExportPipelineError::CommandFailed { status, stderr, .. } => {
            is_transient_command_failure(status, stderr)
        }
        _ => false,
    }
}

fn is_retryable_spawn_error(source: &std::io::Error) -> bool {
    let retryable_kind = matches!(
        source.kind(),
        std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::WouldBlock
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionRefused
    );

    #[cfg(unix)]
    let executable_busy = source.raw_os_error() == Some(libc::ETXTBSY);
    #[cfg(not(unix))]
    let executable_busy = false;

    retryable_kind || executable_busy
}

fn is_transient_command_failure(status: &str, stderr: &str) -> bool {
    const TRANSIENT_MARKERS: &[&str] = &[
        "timed out",
        "timeout",
        "connection reset",
        "connection refused",
        "connection aborted",
        "temporarily unavailable",
        "broken pipe",
        "i/o error",
        "input/output error",
        "signal",
        "killed",
    ];
    let haystack = format!("{status} {stderr}").to_lowercase();
    TRANSIENT_MARKERS
        .iter()
        .any(|marker| haystack.contains(marker))
}

fn map_command_output(
    program: &str,
    output: std::process::Output,
) -> Result<(), ExportPipelineError> {
    if output.status.success() {
        Ok(())
    } else {
        Err(ExportPipelineError::CommandFailed {
            program: program.to_string(),
            status: output.status.to_string(),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        })
    }
}

#[cfg(feature = "media-ffi")]
mod ffi;
#[cfg(feature = "media-ffi")]
use ffi as media_ffi;

#[cfg(not(feature = "media-ffi"))]
mod ffi_disabled;
#[cfg(not(feature = "media-ffi"))]
use ffi_disabled as media_ffi;

#[cfg(test)]
mod tests;
