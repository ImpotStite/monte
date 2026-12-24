//! Plain-HTTP (`reqwest`) and local-directory client for Phoenix's flat
//! `history/v1/` Parquet export contract.

use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::NaiveDate;
use monte_venues::phoenix::HistoryMarketsIndex;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

pub const HISTORY_SCHEMA_VERSION: &str = "1.0.0";
pub const TRADES_SCHEMA_FINGERPRINT: &str =
    "dbeadcf48bf0c3019031bde597674a2b601c900feaf189e48fdd1715a7d52c25";
pub const L2_BOOK_SCHEMA_FINGERPRINT: &str =
    "17b072a86e5bec15e5a4be84b2828cc6353d583e565b57cfecd7dc49afc12db5";

#[derive(Clone, Debug)]
pub(crate) enum HistoryOrigin {
    Http {
        base_url: String,
        cache_dir: Option<PathBuf>,
    },
    Local(PathBuf),
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct DailyFileEntry {
    pub dataset: String,
    pub schema_version: String,
    pub schema_fingerprint: String,
    pub path: String,
    pub rows: u64,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct DailyManifest {
    pub schema_version: String,
    pub date: NaiveDate,
    pub revision: u16,
    pub files: Vec<DailyFileEntry>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct CorrectionEntry {
    pub date: NaiveDate,
    pub revision: u16,
    pub manifest_path: String,
    pub manifest_sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
struct CorrectionsCatalog {
    schema_version: String,
    #[serde(default)]
    corrections: Vec<CorrectionEntry>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct BookFileEntry {
    pub dataset: String,
    pub schema_fingerprint: String,
    pub hour: u8,
    #[serde(default)]
    pub asset_id: Option<u32>,
    pub path: String,
    pub rows: u64,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct BookDayManifest {
    pub schema_version: String,
    pub date: NaiveDate,
    pub closing_snapshot_verified: bool,
    #[serde(default)]
    pub drift_warnings: Vec<serde_json::Value>,
    pub files: Vec<BookFileEntry>,
}

#[derive(Clone)]
pub(crate) struct HistoryClient {
    origin: HistoryOrigin,
    http: reqwest::Client,
}

impl HistoryClient {
    pub fn new(origin: HistoryOrigin) -> Result<Self> {
        let origin = match origin {
            HistoryOrigin::Http {
                base_url,
                cache_dir,
            } => {
                let base_url = base_url.trim().trim_end_matches('/').to_owned();
                ensure!(
                    base_url.starts_with("http://") || base_url.starts_with("https://"),
                    "PHOENIX_HISTORY_BASE_URL must start with http:// or https://, got {base_url:?}"
                );
                HistoryOrigin::Http {
                    base_url,
                    cache_dir,
                }
            }
            local => local,
        };
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(60))
            .build()
            .context("failed to build reqwest client for Phoenix history")?;
        Ok(Self { origin, http })
    }

    pub async fn fetch_markets_index(&self) -> Result<HistoryMarketsIndex> {
        let bytes = self.fetch_bytes("markets.json", None).await?;
        let index: HistoryMarketsIndex = serde_json::from_slice(&bytes)
            .context("failed to parse Phoenix history/v1/markets.json")?;
        ensure!(
            index.schema_version == HISTORY_SCHEMA_VERSION,
            "unsupported Phoenix markets.json schema_version {:?}",
            index.schema_version
        );
        Ok(index)
    }

    /// Required over HTTP; optional only for local dry-run directories.
    pub async fn fetch_corrections(&self) -> Result<HashMap<NaiveDate, CorrectionEntry>> {
        if let HistoryOrigin::Local(root) = &self.origin
            && !root.join("corrections.json").exists()
        {
            return Ok(HashMap::new());
        }
        let bytes = self.fetch_bytes("corrections.json", None).await?;
        let catalog: CorrectionsCatalog = serde_json::from_slice(&bytes)
            .context("failed to parse Phoenix history/v1/corrections.json")?;
        ensure!(
            catalog.schema_version == HISTORY_SCHEMA_VERSION,
            "unsupported Phoenix corrections.json schema_version {:?}",
            catalog.schema_version
        );
        Ok(catalog
            .corrections
            .into_iter()
            .map(|entry| (entry.date, entry))
            .collect())
    }

    pub async fn fetch_daily_manifest(
        &self,
        date: NaiveDate,
        corrections: &HashMap<NaiveDate, CorrectionEntry>,
    ) -> Result<DailyManifest> {
        let (rel_path, expected_sha, expected_rev) = match corrections.get(&date) {
            Some(corr) => (
                corr.manifest_path.clone(),
                Some(corr.manifest_sha256.as_str()),
                corr.revision,
            ),
            None => (format!("manifests/daily/{date}.json"), None, 1),
        };
        let bytes = self.fetch_bytes(&rel_path, expected_sha).await?;
        let manifest: DailyManifest = serde_json::from_slice(&bytes)
            .with_context(|| format!("failed to parse daily manifest {rel_path}"))?;
        ensure!(
            manifest.schema_version == HISTORY_SCHEMA_VERSION
                && manifest.date == date
                && manifest.revision == expected_rev,
            "invalid daily manifest header for {date}: version={:?}, date={}, rev={} (expected {expected_rev})",
            manifest.schema_version,
            manifest.date,
            manifest.revision
        );
        Ok(manifest)
    }

    pub async fn fetch_book_manifest(&self, date: NaiveDate) -> Result<BookDayManifest> {
        let rel_path = format!("manifests/book/{date}.json");
        let bytes = self.fetch_bytes(&rel_path, None).await?;
        let manifest: BookDayManifest = serde_json::from_slice(&bytes)
            .with_context(|| format!("failed to parse book manifest {rel_path}"))?;
        ensure!(
            manifest.schema_version == HISTORY_SCHEMA_VERSION && manifest.date == date,
            "invalid book manifest header for {date}: version={:?}, date={}",
            manifest.schema_version,
            manifest.date
        );
        Ok(manifest)
    }

    /// Fetch and verify a Parquet object whose `rel_path` is relative to `history/v1/`.
    pub async fn fetch_verified_object(
        &self,
        rel_path: &str,
        expected_sha256: &str,
        expected_bytes: u64,
    ) -> Result<Vec<u8>> {
        let bytes = self.fetch_bytes(rel_path, Some(expected_sha256)).await?;
        ensure!(
            bytes.len() as u64 == expected_bytes,
            "size mismatch for {rel_path}: got {} bytes, manifest says {expected_bytes}",
            bytes.len()
        );
        Ok(bytes)
    }

    async fn fetch_bytes(&self, rel_path: &str, expected_sha256: Option<&str>) -> Result<Vec<u8>> {
        validate_relative_path(rel_path)?;
        match &self.origin {
            HistoryOrigin::Local(root) => {
                let path = root.join(rel_path);
                let bytes = fs::read(&path)
                    .with_context(|| format!("failed to read {}", path.display()))?;
                verify_sha256(rel_path, &bytes, expected_sha256)?;
                Ok(bytes)
            }
            HistoryOrigin::Http {
                base_url,
                cache_dir,
            } => {
                if let (Some(cache), Some(sha)) = (cache_dir.as_deref(), expected_sha256) {
                    let cached = cache.join(rel_path);
                    if cached.exists()
                        && let Ok(bytes) = fs::read(&cached)
                        && verify_sha256(rel_path, &bytes, Some(sha)).is_ok()
                    {
                        return Ok(bytes);
                    }
                }
                let url = format!("{base_url}/{rel_path}");
                let bytes = self.http_get_with_retry(&url, expected_sha256).await?;
                if let (Some(cache), Some(_)) = (cache_dir.as_deref(), expected_sha256) {
                    let cached = cache.join(rel_path);
                    if let Some(parent) = cached.parent() {
                        let _ = fs::create_dir_all(parent);
                    }
                    let tmp = cached.with_extension(format!("tmp.{}", std::process::id()));
                    if fs::write(&tmp, &bytes).is_ok() {
                        let _ = fs::rename(&tmp, &cached);
                    }
                }
                Ok(bytes)
            }
        }
    }

    async fn http_get_with_retry(
        &self,
        url: &str,
        expected_sha256: Option<&str>,
    ) -> Result<Vec<u8>> {
        const MAX_ATTEMPTS: u32 = 5;
        let mut backoff = Duration::from_millis(250);
        for attempt in 1..=MAX_ATTEMPTS {
            let result = match self.http.get(url).send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        match resp.bytes().await {
                            Ok(b) => {
                                let bytes = b.to_vec();
                                verify_sha256(url, &bytes, expected_sha256).map(|()| bytes)
                            }
                            Err(err) => {
                                Err(err).with_context(|| format!("failed to read body from {url}"))
                            }
                        }
                    } else if matches!(status.as_u16(), 408 | 429 | 500..=599) {
                        Err(anyhow!("HTTP GET {url} returned retryable status {status}"))
                    } else {
                        return Err(anyhow!("HTTP GET {url} returned status {status}"));
                    }
                }
                Err(err) => Err(err).with_context(|| format!("HTTP GET {url} failed")),
            };
            match result {
                Ok(bytes) => return Ok(bytes),
                Err(_) if attempt < MAX_ATTEMPTS => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(8));
                }
                Err(err) => return Err(err),
            }
        }
        bail!("HTTP GET {url} exhausted retries")
    }
}

fn validate_relative_path(path: &str) -> Result<()> {
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\\')
        || path.contains('?')
        || path.contains('#')
        || Path::new(path).components().any(|c| {
            matches!(
                c,
                Component::ParentDir
                    | Component::CurDir
                    | Component::RootDir
                    | Component::Prefix(_)
            )
        })
    {
        bail!("unsafe relative history path: {path:?}");
    }
    Ok(())
}

fn verify_sha256(label: &str, bytes: &[u8], expected: Option<&str>) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let actual = hex::encode(Sha256::digest(bytes));
    if !actual.eq_ignore_ascii_case(expected) {
        return Err(anyhow!(
            "SHA-256 mismatch for {label}: expected {expected}, got {actual}"
        ));
    }
    Ok(())
}
