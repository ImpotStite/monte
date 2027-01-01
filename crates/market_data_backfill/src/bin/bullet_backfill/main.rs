//! Bullet public archive (`https://data.bullet.xyz`, `v1/l2` + `v1/trades`) -> Monte Avro backfill.
//!
//! Conflates full-depth `v1/l2` changes onto Bullet's 100 ms `@depth100`
//! schedule (at most 100 levels per side, with periodic >= 8 s full snapshots
//! and 1-minute quiet-period images) and merges `v1/trades` prints.
//!
//! Because the Bullet archive contains only exchange chain timestamps (`ts_event`)
//! and no WebSocket receive timestamps, this importer assigns a documented fixed
//! synthetic receive delay (`BULLET_BACKFILL_DELAY_MS`, default 106 ms from our
//! live recordings) and never presents it as a measured receive time.

mod backfill;
mod client;
mod parquet_reader;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, bail, ensure};
use apache_avro::Codec;
use backfill::{BackfillConfig, DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS, run_backfill};
use client::{BulletArchiveClient, BulletArchiveOrigin, DEFAULT_ARCHIVE_URL};
use serde::Deserialize;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedInstrument {
    symbol: String,
}

#[derive(Deserialize)]
struct RecordedInstrumentsFile {
    instruments: Vec<serde_json::Value>,
}

/// Match `monte_market_data::recorded_instruments::load_recorded`: allow an optional
/// string `"comment"` on each entry, reject non-string comments and unknown fields.
pub(crate) fn parse_recorded_instruments(raw: &str) -> Result<Vec<String>> {
    let parsed: RecordedInstrumentsFile = serde_json::from_str(raw)?;
    ensure!(
        !parsed.instruments.is_empty(),
        "MARKET_DATA_RECORDED_INSTRUMENTS must list at least one Bullet symbol"
    );
    let mut symbols = Vec::with_capacity(parsed.instruments.len());
    for mut entry in parsed.instruments {
        if let Some(obj) = entry.as_object_mut() {
            if let Some(comment) = obj.remove("comment") {
                ensure!(
                    comment.is_string(),
                    "instrument entry `comment` must be a string"
                );
            }
        }
        let inst: RecordedInstrument = serde_json::from_value(entry)?;
        symbols.push(inst.symbol);
    }
    Ok(symbols)
}

fn env_non_empty(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn parse_required_i64_env(name: &str) -> Result<i64> {
    let raw = env_non_empty(name)
        .with_context(|| format!("{name} must be set (UTC Unix timestamp in nanoseconds)"))?;
    raw.parse::<i64>()
        .with_context(|| format!("invalid {name} value {raw:?}"))
}

fn parse_codec_env() -> Result<Codec> {
    match env_non_empty("AVRO_CODEC")
        .or_else(|| env_non_empty("MARKET_DATA_AVRO_CODEC"))
        .unwrap_or_else(|| "zstandard".to_owned())
        .to_ascii_lowercase()
        .as_str()
    {
        "zstandard" | "zstd" => Ok(Codec::Zstandard(Default::default())),
        "deflate" => Ok(Codec::Deflate),
        "null" | "none" => Ok(Codec::Null),
        other => bail!("unsupported AVRO_CODEC {other:?}"),
    }
}

fn default_cache_dir(market_data_root: &Path) -> PathBuf {
    market_data_root
        .join(".backfill_cache")
        .join("bullet_archive")
}

#[tokio::main]
async fn main() -> Result<()> {
    monte_core::logging::init();
    dotenvy::dotenv().ok();

    let instruments_path = env_non_empty("MARKET_DATA_RECORDED_INSTRUMENTS")
        .context("MARKET_DATA_RECORDED_INSTRUMENTS must be set")?;
    let raw = fs::read_to_string(&instruments_path)
        .with_context(|| format!("failed reading {instruments_path}"))?;
    let symbols = parse_recorded_instruments(&raw)
        .with_context(|| format!("failed parsing {instruments_path}"))?;

    let write_start_ns = parse_required_i64_env("WRITE_START_NS")?;
    let write_end_ns = parse_required_i64_env("WRITE_END_NS")?;
    ensure!(
        write_start_ns < write_end_ns,
        "WRITE_START_NS ({write_start_ns}) must be before WRITE_END_NS ({write_end_ns})"
    );

    let market_data_root = PathBuf::from(
        env_non_empty("MARKET_DATA_ROOT").unwrap_or_else(|| "data/market_data".to_owned()),
    );
    let segment_seconds = match env_non_empty("SEGMENT_SECONDS") {
        Some(raw) => raw
            .parse::<u64>()
            .with_context(|| format!("invalid SEGMENT_SECONDS {raw:?}"))?,
        None => 900,
    };
    ensure!(segment_seconds > 0, "SEGMENT_SECONDS must be positive");
    let codec = parse_codec_env()?;
    let archive_url =
        env_non_empty("BULLET_ARCHIVE_URL").unwrap_or_else(|| DEFAULT_ARCHIVE_URL.to_owned());
    let cache_dir = env_non_empty("BULLET_ARCHIVE_CACHE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| default_cache_dir(&market_data_root));
    let synthetic_delay_ms = match env_non_empty("BULLET_BACKFILL_DELAY_MS") {
        Some(raw) => raw
            .parse::<u64>()
            .with_context(|| format!("invalid BULLET_BACKFILL_DELAY_MS {raw:?}"))?,
        None => DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS,
    };
    let overwrite = env_non_empty("BULLET_BACKFILL_OVERWRITE")
        .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));

    let origin = BulletArchiveOrigin::from_url(&archive_url, cache_dir)?;
    let mut client = BulletArchiveClient::new(origin)?;

    let cfg = BackfillConfig {
        market_data_root,
        symbols,
        write_start_ns,
        write_end_ns,
        segment_duration: Duration::from_secs(segment_seconds),
        codec,
        synthetic_delay_ms,
        overwrite,
    };

    let summary = run_backfill(&mut client, &cfg).await?;
    let missing_dates = if summary.missing_l2_dates.is_empty() {
        "none".to_owned()
    } else {
        summary
            .missing_l2_dates
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    };
    eprintln!(
        "bullet_backfill complete: markets={} segments={} snapshots={} l2_updates={} trades={} holes={} hole_seconds={:.1} trailing_holes={} missing_l2_dates={} hourly_snaps_checked={} hourly_snap_mismatches={} hourly_snap_top100_mismatches={}",
        summary.markets_written,
        summary.segments_written,
        summary.snapshots_written,
        summary.l2_updates_written,
        summary.trades_written,
        summary.holes,
        summary.hole_total_ns as f64 / 1e9,
        summary.trailing_holes,
        missing_dates,
        summary.hourly_snapshots_checked,
        summary.hourly_snapshot_mismatches,
        summary.hourly_snapshot_top100_mismatches,
    );
    Ok(())
}
