//! CryptoHFTData historical Parquet backfill (`cryptohftdata_backfill`).
//!
//! Downloads hourly CryptoHFTData Parquet files for Aster USD-M perpetuals and
//! writes Monte's existing Aster archive format (`aster_market_event.avsc`)
//! into a separate archive root (e.g. colo `chft`) with 15-minute segments and
//! 1-minute book images.

mod backfill;
mod client;
mod parquet_reader;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, ensure};
use backfill::{BackfillConfig, RecordedInstrument, SupportedExchange, backfill_aster_market};
use client::{
    CryptoHftDataClient, CryptoHftDataOrigin, DEFAULT_API_URL, DEFAULT_RATE_LIMIT_PER_MIN,
};
use monte_market_data::avro_files::require_segment_spool;
use monte_market_data::recorded_instruments::load_recorded;
use monte_market_data::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env,
};
use monte_venues::aster::{self, MarketId as AsterMarketId};
use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

fn parse_required_i64_env(name: &str) -> Result<i64> {
    let raw = env::var(name).with_context(|| format!("{name} environment variable is required"))?;
    raw.trim()
        .parse::<i64>()
        .with_context(|| format!("invalid {name} value {raw:?}"))
}

fn default_cache_dir(market_data_root: &std::path::Path) -> PathBuf {
    if let Ok(xdg) = env::var("XDG_CACHE_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg).join("monte").join("cryptohftdata");
    }
    if let Ok(home) = env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home)
            .join(".cache")
            .join("monte")
            .join("cryptohftdata");
    }
    market_data_root
        .parent()
        .unwrap_or(market_data_root)
        .join(".cryptohftdata-cache")
}

/// Maximum size of the Aster `exchangeInfo` HTTP response (16 MiB).
/// Real responses are ~100 KiB, so 16 MiB leaves >150x headroom while bounding
/// memory use on runaway responses.
pub(crate) const MAX_EXCHANGE_INFO_BYTES: u64 = 16 * 1024 * 1024;

pub(crate) async fn fetch_exchange_info_from_url(url: &str, max_bytes: u64) -> Result<Vec<u8>> {
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(60))
        .user_agent("monte-market-data")
        .build()
        .context("failed to build Aster exchangeInfo HTTP client")?;
    let mut resp = http
        .get(url)
        .send()
        .await
        .with_context(|| format!("failed requesting Aster exchangeInfo from {url}"))?;
    let status = resp.status();
    ensure!(
        status.is_success(),
        "Aster exchangeInfo {url} returned HTTP {status}"
    );
    if let Some(len) = resp.content_length() {
        ensure!(
            len <= max_bytes,
            "Aster exchangeInfo {url} Content-Length {len} exceeds {max_bytes}-byte cap"
        );
    }
    let mut body = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .with_context(|| format!("failed reading Aster exchangeInfo body from {url}"))?
    {
        let next_len = (body.len() as u64).saturating_add(chunk.len() as u64);
        ensure!(
            next_len <= max_bytes,
            "Aster exchangeInfo {url} body exceeds {max_bytes}-byte cap"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

async fn fetch_aster_exchange_info() -> Result<Vec<u8>> {
    if let Some(path) = env_var_any(&["CRYPTOHFTDATA_EXCHANGE_INFO_PATH"]) {
        return fs::read(&path)
            .with_context(|| format!("failed reading CRYPTOHFTDATA_EXCHANGE_INFO_PATH {path}"));
    }
    let rest =
        env_var_any(&["ASTER_REST_URL"]).unwrap_or_else(|| aster::DEFAULT_REST_URL.to_owned());
    let url = format!("{}/fapi/v3/exchangeInfo", rest.trim_end_matches('/'));
    fetch_exchange_info_from_url(&url, MAX_EXCHANGE_INFO_BYTES).await
}

#[tokio::main]
async fn main() -> Result<()> {
    monte_core::logging::init();
    dotenvy::dotenv().ok();
    require_segment_spool()?;

    let instruments = load_recorded::<RecordedInstrument>()?;
    ensure!(
        !instruments.is_empty(),
        "MARKET_DATA_RECORDED_INSTRUMENTS must list at least one CryptoHFTData instrument"
    );

    let write_start_ns = parse_required_i64_env("WRITE_START_NS")?;
    let write_end_ns = parse_required_i64_env("WRITE_END_NS")?;
    ensure!(
        write_start_ns < write_end_ns,
        "WRITE_START_NS ({write_start_ns}) must be before WRITE_END_NS ({write_end_ns})"
    );

    let market_data_root = market_data_root_env();
    let segment_duration = parse_segment_duration_env()?.unwrap_or(Duration::from_secs(900));
    let codec = AvroCodecChoice::from_env()?.codec();
    let api_url =
        env_var_any(&["CRYPTOHFTDATA_API_URL"]).unwrap_or_else(|| DEFAULT_API_URL.to_owned());
    let cache_dir = env_var_any(&["CRYPTOHFTDATA_CACHE_DIR"])
        .map(PathBuf::from)
        .unwrap_or_else(|| default_cache_dir(&market_data_root));
    let rate_limit_per_min = match env_var_any(&["CRYPTOHFTDATA_RATE_LIMIT_PER_MIN"]) {
        Some(raw) => raw
            .parse::<u32>()
            .with_context(|| format!("invalid CRYPTOHFTDATA_RATE_LIMIT_PER_MIN {raw:?}"))?,
        None => DEFAULT_RATE_LIMIT_PER_MIN,
    };

    let origin = CryptoHftDataOrigin::from_url(&api_url, cache_dir, rate_limit_per_min)?;
    let config = BackfillConfig {
        market_data_root: market_data_root.clone(),
        write_start_ns,
        write_end_ns,
        segment_duration,
        codec,
    };

    let mut aster_ids = Vec::new();
    for entry in &instruments {
        match SupportedExchange::parse(&entry.exchange)? {
            SupportedExchange::AsterFutures => aster_ids.push(AsterMarketId {
                symbol: entry.symbol.clone(),
            }),
        }
    }

    let mut client = CryptoHftDataClient::new(origin)?;
    let mut summaries = Vec::new();

    if !aster_ids.is_empty() {
        monte_market_data::archive_lock::claim(&market_data_root.join("aster"))?;
        let exchange_info = fetch_aster_exchange_info().await?;
        let definitions = aster::resolve_historical_markets(&aster_ids, &exchange_info)
            .map_err(anyhow::Error::msg)?;
        for definition in &definitions {
            let summary = backfill_aster_market(&mut client, definition, &config).await?;
            eprintln!(
                "CryptoHFTData backfill {}: hours={}, ob_files={}, tr_files={}, missing_ob={}, missing_tr={}, chain_breaks={}, outages={}, total_outage_s={:.3}, crossed_books={}, clamped_book_updates={}, snapshots={}, minute_images={}, l2_updates={}, trades={}, non_market_dropped={}",
                summary.instrument,
                summary.hours_requested,
                summary.orderbook_files_loaded,
                summary.trade_files_loaded,
                summary.missing_orderbook_files.len(),
                summary.missing_trade_files.len(),
                summary.chain_breaks,
                summary.outages,
                summary.total_outage_ns as f64 / 1e9,
                summary.crossed_books,
                summary.clamped_book_updates,
                summary.snapshots_written,
                summary.minute_images_written,
                summary.l2_updates_written,
                summary.trades_written,
                summary.non_market_trades_dropped,
            );
            summaries.push(summary);
        }
    }

    println!("{}", serde_json::to_string_pretty(&summaries)?);
    Ok(())
}
