//! CryptoHFTData Parquet downloader with rate limiting, `Retry-After`
//! handling, atomic caching, and signed-redirect safety.
//!
//! Downloads redirect to temporary signed URLs. Those signed URLs must never
//! be printed, logged, or saved to disk.

use crate::parquet_reader::validate_parquet_file;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Datelike, Timelike, Utc};
use reqwest::StatusCode;
use reqwest::header::RETRY_AFTER;
use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

pub(crate) const DEFAULT_API_URL: &str = "https://api.cryptohftdata.com/download";
/// Unauthenticated limit is 60 files/min; stay comfortably below it by default.
pub(crate) const DEFAULT_RATE_LIMIT_PER_MIN: u32 = 50;
/// Maximum size of a single hourly Parquet download (512 MiB).
/// The largest measured Dec 23 BTCUSDT hourly file was 3.9 MiB compressed, so
/// 512 MiB leaves >130x headroom while bounding disk usage on runaway responses.
pub(crate) const MAX_DOWNLOAD_BYTES: u64 = 512 * 1024 * 1024;
/// Maximum sleep honored from an HTTP `Retry-After` header (5 minutes).
/// Longer waits fail immediately instead of retrying early.
pub(crate) const MAX_RETRY_AFTER: Duration = Duration::from_secs(300);
const DEFAULT_MAX_RETRIES: usize = 5;
const RATE_WINDOW: Duration = Duration::from_secs(60);

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
pub(crate) enum CryptoHftDataOrigin {
    Http {
        base_url: String,
        cache_dir: PathBuf,
        rate_limit_per_min: u32,
        max_retries: usize,
    },
    LocalDir(PathBuf),
}

impl CryptoHftDataOrigin {
    pub(crate) fn from_url(
        api_url: &str,
        cache_dir: PathBuf,
        rate_limit_per_min: u32,
    ) -> Result<Self> {
        if let Some(local) = api_url.strip_prefix("file://") {
            Ok(Self::LocalDir(PathBuf::from(local)))
        } else {
            anyhow::ensure!(
                rate_limit_per_min > 0 && rate_limit_per_min < 60,
                "CRYPTOHFTDATA_RATE_LIMIT_PER_MIN must be in 1..60 (unauthenticated limit is 60/min), got {rate_limit_per_min}"
            );
            Ok(Self::Http {
                base_url: api_url.to_owned(),
                cache_dir,
                rate_limit_per_min,
                max_retries: DEFAULT_MAX_RETRIES,
            })
        }
    }
}

struct SlidingRateLimiter {
    max_per_window: usize,
    window: Duration,
    timestamps: VecDeque<Instant>,
}

impl SlidingRateLimiter {
    fn new(max_per_window: usize, window: Duration) -> Self {
        Self {
            max_per_window: max_per_window.max(1),
            window,
            timestamps: VecDeque::new(),
        }
    }

    async fn acquire(&mut self) {
        loop {
            let now = Instant::now();
            while let Some(&oldest) = self.timestamps.front() {
                if now.duration_since(oldest) >= self.window {
                    self.timestamps.pop_front();
                } else {
                    break;
                }
            }
            if self.timestamps.len() < self.max_per_window {
                self.timestamps.push_back(now);
                return;
            }
            let oldest = *self.timestamps.front().expect("non-empty window");
            let wait = self.window.saturating_sub(now.duration_since(oldest));
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
        }
    }
}

pub(crate) struct CryptoHftDataClient {
    origin: CryptoHftDataOrigin,
    http: reqwest::Client,
    limiter: SlidingRateLimiter,
}

impl CryptoHftDataClient {
    pub(crate) fn new(origin: CryptoHftDataOrigin) -> Result<Self> {
        let rate_limit = match &origin {
            CryptoHftDataOrigin::Http {
                rate_limit_per_min, ..
            } => *rate_limit_per_min as usize,
            CryptoHftDataOrigin::LocalDir(_) => DEFAULT_RATE_LIMIT_PER_MIN as usize,
        };
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(120))
            .user_agent("monte-market-data")
            .build()
            .context("failed to build CryptoHFTData HTTP client")?;
        Ok(Self {
            origin,
            http,
            limiter: SlidingRateLimiter::new(rate_limit, RATE_WINDOW),
        })
    }

    /// Logical relative file key, e.g.
    /// `aster_futures/2026-12-23/03/BTCUSDT_orderbook.parquet`.
    pub(crate) fn file_key(
        exchange: &str,
        hour: DateTime<Utc>,
        symbol: &str,
        stream: &str,
    ) -> String {
        format!(
            "{exchange}/{:04}-{:02}-{:02}/{:02}/{symbol}_{stream}.parquet",
            hour.year(),
            hour.month(),
            hour.day(),
            hour.hour(),
        )
    }

    /// Fetch or resolve from cache the hourly Parquet file for
    /// `(exchange, hour, symbol, stream)`. Returns `Ok(None)` on HTTP 404 or
    /// missing local file.
    pub(crate) async fn fetch_parquet(
        &mut self,
        exchange: &str,
        hour: DateTime<Utc>,
        symbol: &str,
        stream: &str,
    ) -> Result<Option<PathBuf>> {
        let key = Self::file_key(exchange, hour, symbol, stream);
        match &self.origin {
            CryptoHftDataOrigin::LocalDir(root) => {
                let path = root.join(&key);
                if !path.exists() {
                    return Ok(None);
                }
                validate_parquet_file(&path)?;
                Ok(Some(path))
            }
            CryptoHftDataOrigin::Http {
                base_url,
                cache_dir,
                max_retries,
                ..
            } => {
                let cache_path = cache_dir.join(&key);
                if cache_path.exists() {
                    validate_parquet_file(&cache_path).with_context(|| {
                        format!(
                            "cached CryptoHFTData file {key} is corrupt; delete {} to re-download",
                            cache_path.display()
                        )
                    })?;
                    return Ok(Some(cache_path));
                }
                let base_url = base_url.clone();
                let max_retries = *max_retries;
                self.download_to_cache(&base_url, &key, &cache_path, max_retries)
                    .await
            }
        }
    }

    async fn download_to_cache(
        &mut self,
        base_url: &str,
        key: &str,
        cache_path: &Path,
        max_retries: usize,
    ) -> Result<Option<PathBuf>> {
        if let Some(parent) = cache_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create cache dir {}", parent.display()))?;
        }
        let mut backoff = Duration::from_secs(1);
        for attempt in 1..=max_retries {
            self.limiter.acquire().await;
            let resp = match self.http.get(base_url).query(&[("file", key)]).send().await {
                Ok(resp) => resp,
                Err(err) => {
                    // Strip any redirected signed URL before reporting errors.
                    let safe_err = err.without_url();
                    if attempt == max_retries {
                        bail!(
                            "CryptoHFTData download failed for {key} after {attempt} attempts: {safe_err}"
                        );
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    continue;
                }
            };

            let status = resp.status();
            if status == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if status == StatusCode::FORBIDDEN
                || status == StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
                || status == StatusCode::IM_A_TEAPOT
            {
                bail!(
                    "CryptoHFTData refused request for {key} with HTTP {status}; stopping without retrying"
                );
            }
            if status == StatusCode::TOO_MANY_REQUESTS {
                if attempt == max_retries {
                    bail!("CryptoHFTData rate-limited {key} (HTTP 429) after {attempt} attempts");
                }
                let wait = match parse_retry_after(resp.headers().get(RETRY_AFTER)) {
                    Some(d) if d > MAX_RETRY_AFTER => {
                        bail!(
                            "CryptoHFTData Retry-After {}s for {key} exceeds maximum wait of {}s; stopping",
                            d.as_secs(),
                            MAX_RETRY_AFTER.as_secs()
                        );
                    }
                    Some(d) => d,
                    None => backoff,
                };
                eprintln!(
                    "CryptoHFTData HTTP 429 for {key}; honoring Retry-After ({:.1}s, attempt {attempt}/{max_retries})",
                    wait.as_secs_f64()
                );
                tokio::time::sleep(wait).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
                continue;
            }
            if status.is_server_error() {
                if attempt == max_retries {
                    bail!(
                        "CryptoHFTData server error for {key}: HTTP {status} after {attempt} attempts"
                    );
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
            if !status.is_success() {
                bail!("CryptoHFTData request for {key} returned HTTP {status}");
            }

            let tmp_path = temp_path_for(cache_path);
            let write_result =
                stream_response_to_temp(resp, &tmp_path, key, MAX_DOWNLOAD_BYTES).await;
            match write_result {
                Ok(()) => {
                    if let Err(err) = validate_parquet_file(&tmp_path) {
                        let _ = fs::remove_file(&tmp_path);
                        if attempt == max_retries {
                            return Err(err).with_context(|| {
                                format!("CryptoHFTData file {key} failed Parquet validation after {attempt} attempts")
                            });
                        }
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(30));
                        continue;
                    }
                    fs::rename(&tmp_path, cache_path).with_context(|| {
                        format!(
                            "failed to move validated CryptoHFTData file into cache {}",
                            cache_path.display()
                        )
                    })?;
                    return Ok(Some(cache_path.to_path_buf()));
                }
                Err(DownloadStreamError::Oversized(err)) => {
                    let _ = fs::remove_file(&tmp_path);
                    return Err(err);
                }
                Err(DownloadStreamError::Transient(err)) => {
                    let _ = fs::remove_file(&tmp_path);
                    if attempt == max_retries {
                        return Err(err);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
        }
        unreachable!()
    }
}

fn temp_path_for(dest: &Path) -> PathBuf {
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = dest
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("download.parquet");
    dest.with_file_name(format!(".{file_name}.tmp.{}.{seq}", std::process::id()))
}

pub(crate) enum DownloadStreamError {
    Oversized(anyhow::Error),
    Transient(anyhow::Error),
}

pub(crate) async fn stream_response_to_temp(
    mut resp: reqwest::Response,
    tmp_path: &Path,
    key: &str,
    max_bytes: u64,
) -> std::result::Result<(), DownloadStreamError> {
    if let Some(len) = resp.content_length()
        && len > max_bytes
    {
        return Err(DownloadStreamError::Oversized(anyhow::anyhow!(
            "CryptoHFTData file {key} Content-Length {len} bytes exceeds limit of {max_bytes} bytes"
        )));
    }
    let mut file = File::create(tmp_path)
        .with_context(|| format!("failed to create temp file {}", tmp_path.display()))
        .map_err(DownloadStreamError::Transient)?;
    let mut written: u64 = 0;
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                written = written.saturating_add(chunk.len() as u64);
                if written > max_bytes {
                    return Err(DownloadStreamError::Oversized(anyhow::anyhow!(
                        "CryptoHFTData download for {key} exceeded size limit of {max_bytes} bytes"
                    )));
                }
                file.write_all(&chunk)
                    .with_context(|| format!("failed writing temp file for {key}"))
                    .map_err(DownloadStreamError::Transient)?;
            }
            Ok(None) => break,
            Err(err) => {
                let safe_err = err.without_url();
                return Err(DownloadStreamError::Transient(anyhow::anyhow!(
                    "truncated download stream for {key}: {safe_err}"
                )));
            }
        }
    }
    file.flush()
        .with_context(|| format!("failed flushing temp file for {key}"))
        .map_err(DownloadStreamError::Transient)?;
    Ok(())
}

pub(crate) fn parse_retry_after(value: Option<&reqwest::header::HeaderValue>) -> Option<Duration> {
    let raw = value?.to_str().ok()?.trim();
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    if let Ok(dt) = DateTime::parse_from_rfc2822(raw) {
        let now = Utc::now();
        let diff = dt.with_timezone(&Utc).signed_duration_since(now);
        let secs = diff.num_seconds().max(0) as u64;
        return Some(Duration::from_secs(secs));
    }
    None
}
