//! HTTP and local-directory client for Bullet's public archive (`https://data.bullet.xyz`).

use anyhow::{Context, Result, bail, ensure};
use chrono::NaiveDate;
use reqwest::StatusCode;
use reqwest::header::RETRY_AFTER;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub(crate) const DEFAULT_ARCHIVE_URL: &str = "https://data.bullet.xyz";
/// Maximum size of `v1/markets.json` and `v1/manifest.json` (16 MiB).
pub(crate) const MAX_METADATA_JSON_BYTES: u64 = 16 * 1024 * 1024;
/// Maximum size of a single daily Parquet download (1 GiB).
/// Full-day `v1/l2` files for BTC/ZEC reach ~200-350 MiB compressed.
pub(crate) const MAX_DOWNLOAD_BYTES: u64 = 1024 * 1024 * 1024;
/// Maximum `Retry-After` sleep honored before failing fast (5 minutes).
pub(crate) const MAX_RETRY_AFTER: Duration = Duration::from_secs(300);
const DEFAULT_MAX_RETRIES: usize = 5;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchiveMarket {
    pub market_id: u64,
    pub symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub tick_size: String,
    pub step_size: String,
}

#[derive(Deserialize)]
struct MarketsFile {
    markets: Vec<ArchiveMarket>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ArchiveManifest {
    pub datasets: HashMap<String, HashSet<String>>,
}

impl ArchiveManifest {
    pub(crate) fn has_date(&self, dataset: &str, date: NaiveDate) -> bool {
        let key = date.format("%Y-%m-%d").to_string();
        self.datasets
            .get(dataset)
            .is_some_and(|dates| dates.contains(&key))
    }
}

#[derive(Deserialize)]
struct RawManifestFile {
    datasets: HashMap<String, Vec<String>>,
}

#[derive(Clone, Debug)]
pub(crate) enum BulletArchiveOrigin {
    Http {
        base_url: String,
        cache_dir: PathBuf,
        max_retries: usize,
    },
    LocalDir(PathBuf),
}

impl BulletArchiveOrigin {
    pub(crate) fn from_url(url: &str, cache_dir: PathBuf) -> Result<Self> {
        if let Some(local) = url.strip_prefix("file://") {
            Ok(Self::LocalDir(PathBuf::from(local)))
        } else {
            Ok(Self::Http {
                base_url: url.trim_end_matches('/').to_owned(),
                cache_dir,
                max_retries: DEFAULT_MAX_RETRIES,
            })
        }
    }
}

pub(crate) struct BulletArchiveClient {
    origin: BulletArchiveOrigin,
    http: reqwest::Client,
}

impl BulletArchiveClient {
    pub(crate) fn new(origin: BulletArchiveOrigin) -> Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(120))
            .user_agent("monte-market-data")
            .build()
            .context("failed to build Bullet archive HTTP client")?;
        Ok(Self { origin, http })
    }

    pub(crate) fn daily_key(dataset: &str, symbol: &str, date: NaiveDate) -> String {
        format!(
            "v1/{dataset}/symbol={symbol}/date={}.parquet",
            date.format("%Y-%m-%d")
        )
    }

    async fn fetch_metadata_json(&self, rel_path: &str) -> Result<Vec<u8>> {
        match &self.origin {
            BulletArchiveOrigin::LocalDir(root) => {
                let path = root.join(rel_path);
                let meta = fs::metadata(&path)
                    .with_context(|| format!("failed stating {}", path.display()))?;
                ensure!(
                    meta.len() <= MAX_METADATA_JSON_BYTES,
                    "Bullet {rel_path} {} exceeds {MAX_METADATA_JSON_BYTES}-byte cap",
                    path.display()
                );
                fs::read(&path).with_context(|| format!("failed reading {}", path.display()))
            }
            BulletArchiveOrigin::Http { base_url, .. } => {
                let url = format!("{base_url}/{rel_path}");
                fetch_capped_bytes(&self.http, &url, MAX_METADATA_JSON_BYTES).await
            }
        }
    }

    pub(crate) async fn fetch_markets(&self) -> Result<Vec<ArchiveMarket>> {
        let bytes = self.fetch_metadata_json("v1/markets.json").await?;
        let parsed: MarketsFile =
            serde_json::from_slice(&bytes).context("failed parsing Bullet v1/markets.json")?;
        Ok(parsed.markets)
    }

    pub(crate) async fn fetch_manifest(&self) -> Result<ArchiveManifest> {
        let bytes = self.fetch_metadata_json("v1/manifest.json").await?;
        let parsed: RawManifestFile =
            serde_json::from_slice(&bytes).context("failed parsing Bullet v1/manifest.json")?;
        let datasets = parsed
            .datasets
            .into_iter()
            .map(|(k, v)| (k, v.into_iter().collect()))
            .collect();
        Ok(ArchiveManifest { datasets })
    }

    /// Fetch or resolve from cache `v1/{dataset}/symbol={symbol}/date={YYYY-MM-DD}.parquet`.
    /// Returns `Ok(None)` on HTTP 404 or missing local file.
    pub(crate) async fn fetch_daily_parquet(
        &self,
        dataset: &str,
        symbol: &str,
        date: NaiveDate,
    ) -> Result<Option<PathBuf>> {
        let key = Self::daily_key(dataset, symbol, date);
        match &self.origin {
            BulletArchiveOrigin::LocalDir(root) => {
                let path = root.join(&key);
                if !path.exists() {
                    return Ok(None);
                }
                Ok(Some(path))
            }
            BulletArchiveOrigin::Http {
                base_url,
                cache_dir,
                max_retries,
            } => {
                let cache_path = cache_dir.join(&key);
                if cache_path.exists() {
                    return Ok(Some(cache_path));
                }
                let url = format!("{base_url}/{key}");
                self.download_to_cache(&url, &cache_path, *max_retries)
                    .await
            }
        }
    }

    async fn download_to_cache(
        &self,
        url: &str,
        cache_path: &Path,
        max_retries: usize,
    ) -> Result<Option<PathBuf>> {
        if let Some(parent) = cache_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed creating cache dir {}", parent.display()))?;
        }
        for attempt in 0..=max_retries {
            let mut resp = match self.http.get(url).send().await {
                Ok(r) => r,
                Err(err) if attempt < max_retries => {
                    tokio::time::sleep(backoff(attempt)).await;
                    let _ = err;
                    continue;
                }
                Err(err) => return Err(err).with_context(|| format!("request failed for {url}")),
            };
            let status = resp.status();
            if status == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                if attempt >= max_retries {
                    bail!("Bullet archive {url} returned HTTP {status} after retries");
                }
                let wait = parse_retry_after(resp.headers().get(RETRY_AFTER))?
                    .unwrap_or_else(|| backoff(attempt));
                tokio::time::sleep(wait).await;
                continue;
            }
            ensure!(
                status.is_success(),
                "Bullet archive {url} returned HTTP {status}"
            );
            if let Some(len) = resp.content_length() {
                ensure!(
                    len <= MAX_DOWNLOAD_BYTES,
                    "Bullet archive {url} Content-Length {len} exceeds {MAX_DOWNLOAD_BYTES}-byte cap"
                );
            }
            let tmp = cache_path.with_extension(format!(
                "tmp.{}.{}",
                std::process::id(),
                TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            let mut file = File::create(&tmp)
                .with_context(|| format!("failed creating temp file {}", tmp.display()))?;
            let mut written: u64 = 0;
            let write_res: Result<()> = async {
                while let Some(chunk) = resp
                    .chunk()
                    .await
                    .with_context(|| format!("failed reading chunk from {url}"))?
                {
                    written = written.saturating_add(chunk.len() as u64);
                    ensure!(
                        written <= MAX_DOWNLOAD_BYTES,
                        "Bullet archive {url} body exceeds {MAX_DOWNLOAD_BYTES}-byte cap"
                    );
                    file.write_all(&chunk)?;
                }
                file.flush()?;
                Ok(())
            }
            .await;
            drop(file);
            if let Err(err) = write_res {
                let _ = fs::remove_file(&tmp);
                return Err(err);
            }
            fs::rename(&tmp, cache_path).with_context(|| {
                format!(
                    "failed renaming {} to {}",
                    tmp.display(),
                    cache_path.display()
                )
            })?;
            return Ok(Some(cache_path.to_path_buf()));
        }
        bail!("Bullet archive download exhausted retries for {url}")
    }
}

pub(crate) async fn fetch_capped_bytes(
    http: &reqwest::Client,
    url: &str,
    max_bytes: u64,
) -> Result<Vec<u8>> {
    let mut resp = http
        .get(url)
        .send()
        .await
        .with_context(|| format!("request failed for {url}"))?;
    let status = resp.status();
    ensure!(status.is_success(), "{url} returned HTTP {status}");
    if let Some(len) = resp.content_length() {
        ensure!(
            len <= max_bytes,
            "{url} Content-Length {len} exceeds {max_bytes}-byte cap"
        );
    }
    let mut out = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .with_context(|| format!("failed reading body from {url}"))?
    {
        let next = (out.len() as u64).saturating_add(chunk.len() as u64);
        ensure!(next <= max_bytes, "{url} body exceeds {max_bytes}-byte cap");
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn backoff(attempt: usize) -> Duration {
    Duration::from_millis(500u64.saturating_mul(1u64 << attempt.min(5)))
}

pub(crate) fn parse_retry_after(
    header: Option<&reqwest::header::HeaderValue>,
) -> Result<Option<Duration>> {
    let Some(val) = header else {
        return Ok(None);
    };
    let s = val.to_str().unwrap_or("").trim();
    let Ok(secs) = s.parse::<u64>() else {
        return Ok(None);
    };
    let dur = Duration::from_secs(secs);
    ensure!(
        dur <= MAX_RETRY_AFTER,
        "Retry-After {secs}s exceeds maximum allowed wait ({}s)",
        MAX_RETRY_AFTER.as_secs()
    );
    Ok(Some(dur))
}
