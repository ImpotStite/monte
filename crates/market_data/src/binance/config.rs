//! Configuration for the Binance market-data recorder.

use super::depth_snapshot;
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, initial_lookback_env, market_data_root_env,
    parse_segment_duration_env, run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_venues::binance;
use std::{env, path::PathBuf};
use tokio::time::Duration;

const BINANCE_DATA_DIR_NAME: &str = "binance";
const DEFAULT_SPOT_WS_URL: &str = "wss://stream.binance.com:9443";
const DEFAULT_SPOT_SBE_WS_URL: &str = "wss://stream-sbe.binance.com:9443";
const DEFAULT_USDM_WS_URL: &str = "wss://fstream.binance.com/public";
const DEFAULT_DEPTH_LEVELS: u16 = 20;
const DEFAULT_DEPTH_INTERVAL: &str = "100ms";

/// How the recorder follows a market's book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BookStream {
    /// The diff-depth stream (`<symbol>@depth@100ms`, or `<symbol>@depth` on
    /// Spot SBE) seeded by a REST snapshot: the whole book. See `diff_book`.
    Diff,
    /// The partial-depth stream (`<symbol>@depth20@100ms`, or `<symbol>@depth20`
    /// on Spot SBE): the top levels, each message a whole book.
    Partial,
}

impl BookStream {
    pub(super) fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "diff" => Ok(Self::Diff),
            "partial" => Ok(Self::Partial),
            other => bail!("unsupported Binance book stream {other}; expected diff or partial"),
        }
    }
}

fn non_empty_env(names: &[&str]) -> Option<String> {
    for &name in names {
        if let Some(raw) = env_var_any(&[name]) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

fn parse_bool_env(name: &str) -> Result<Option<bool>> {
    let Some(raw) = non_empty_env(&[name]) else {
        return Ok(None);
    };
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(Some(true)),
        "0" | "false" | "no" | "off" => Ok(Some(false)),
        other => bail!("invalid {name} value {other:?}; expected true/false or 1/0"),
    }
}

#[derive(Clone)]
pub(super) struct Config {
    pub(super) spot_ws_url: String,
    pub(super) spot_sbe_ws_url: String,
    pub(super) usdm_ws_url: String,
    pub(super) data_dir: PathBuf,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) initial_lookback: Duration,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) book_stream: BookStream,
    pub(super) depth_levels: u16,
    pub(super) depth_interval: String,
    /// Subscribe to real-time BBO (`@bookTicker` on JSON, `@bestBidAsk` on Spot
    /// SBE) and overlay it over the multi-level book. Default `true`.
    pub(super) book_ticker: bool,
    /// Subscribe to USD-M `@depth@0ms` as an arbitrated fast path alongside
    /// canonical `@depth@100ms` in `Diff` mode. Default `true`.
    pub(super) usdm_fast_depth: bool,
    /// Use Binance Spot SBE binary streams (`wss://stream-sbe.binance.com:9443`)
    /// for Spot markets. Requires an Ed25519 API key in `X-MBX-APIKEY`.
    pub(super) spot_sbe: bool,
    pub(super) sbe_api_key: Option<String>,
    pub(super) spot_rest_url: String,
    pub(super) usdm_rest_url: String,
    pub(super) snapshot_limit: u16,
    /// The one category this process records (`BINANCE_CATEGORY`), or every
    /// category when unset. Production runs one process per category, so a
    /// connection lost in one cannot hide behind the other keeping the process
    /// alive.
    pub(super) category: Option<BinanceCategory>,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every market its
    /// recorded instruments file lists, looked up on `exchangeInfo`. The
    /// config watcher re-runs this whenever that file changes.
    pub(super) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let category = env_var_any(&["BINANCE_CATEGORY"])
            .map(|value| BinanceCategory::parse(&value))
            .transpose()?;
        let recorded = recorded_markets(category)?;
        let ws_url = env_var_any(&["BINANCE_WS_URL", "WS_URL"]);
        let spot_ws_url = env_var_any(&["BINANCE_SPOT_WS_URL"])
            .or_else(|| ws_url.clone())
            .unwrap_or_else(|| DEFAULT_SPOT_WS_URL.to_string());
        let spot_sbe_ws_url = env_var_any(&["BINANCE_SPOT_SBE_WS_URL"])
            .unwrap_or_else(|| DEFAULT_SPOT_SBE_WS_URL.to_string());
        let usdm_ws_url = env_var_any(&["BINANCE_USDM_WS_URL", "BINANCE_PERP_WS_URL"])
            .or(ws_url)
            .unwrap_or_else(|| DEFAULT_USDM_WS_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(BINANCE_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let depth_levels = env::var("BINANCE_DEPTH_LEVELS")
            .ok()
            .map(|value| value.parse::<u16>().context("invalid BINANCE_DEPTH_LEVELS"))
            .transpose()?
            .unwrap_or(DEFAULT_DEPTH_LEVELS);
        let depth_interval = non_empty_env(&["BINANCE_DEPTH_INTERVAL"])
            .map(|v| v.to_ascii_lowercase())
            .unwrap_or_else(|| DEFAULT_DEPTH_INTERVAL.to_string());
        let book_stream = env_var_any(&["BINANCE_BOOK_STREAM"])
            .map(|value| BookStream::parse(&value))
            .transpose()?
            .unwrap_or(BookStream::Diff);
        let book_ticker = parse_bool_env("BINANCE_BOOK_TICKER")?.unwrap_or(true);
        let usdm_fast_depth = parse_bool_env("BINANCE_USDM_FAST_DEPTH")?.unwrap_or(true);
        let explicit_spot_sbe = parse_bool_env("BINANCE_SPOT_SBE")?;
        let dedicated_sbe_key = non_empty_env(&["BINANCE_SBE_API_KEY"]);
        let needs_spot = category != Some(BinanceCategory::Usdm);
        let (spot_sbe, sbe_api_key) = match explicit_spot_sbe {
            Some(true) if needs_spot => {
                let key = dedicated_sbe_key
                    .or_else(|| non_empty_env(&["BINANCE_API_KEY"]))
                    .ok_or_else(|| {
                        anyhow!(
                            "BINANCE_SPOT_SBE=true requires BINANCE_SBE_API_KEY (or BINANCE_API_KEY) \
                             with an Ed25519 API key"
                        )
                    })?;
                (true, Some(key))
            }
            Some(true) | Some(false) => (false, None),
            None => match dedicated_sbe_key {
                Some(key) if needs_spot => (true, Some(key)),
                _ => (false, None),
            },
        };
        let spot_rest_url = env_var_any(&["BINANCE_SPOT_REST_URL"])
            .unwrap_or_else(|| depth_snapshot::DEFAULT_SPOT_REST_URL.to_string());
        let usdm_rest_url = env_var_any(&["BINANCE_USDM_REST_URL"])
            .unwrap_or_else(|| depth_snapshot::DEFAULT_USDM_REST_URL.to_string());
        let snapshot_limit = env::var("BINANCE_DEPTH_SNAPSHOT_LIMIT")
            .ok()
            .map(|value| {
                value
                    .parse::<u16>()
                    .context("invalid BINANCE_DEPTH_SNAPSHOT_LIMIT")
            })
            .transpose()?
            .unwrap_or(depth_snapshot::DEFAULT_SNAPSHOT_LIMIT);
        let http = depth_snapshot::http_client()?;
        let markets = binance::fetch_definitions(&http, &spot_rest_url, &usdm_rest_url, &recorded)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Binance markets")?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            spot_ws_url,
            spot_sbe_ws_url,
            usdm_ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            book_stream,
            depth_levels,
            depth_interval,
            book_ticker,
            usdm_fast_depth,
            spot_sbe,
            sbe_api_key,
            spot_rest_url,
            usdm_rest_url,
            snapshot_limit,
            category,
            markets,
        })
    }

    pub(super) fn uses_sbe(&self, category: BinanceCategory) -> bool {
        category == BinanceCategory::Spot && self.spot_sbe
    }

    pub(super) fn ws_url_for<'a>(
        &self,
        category: BinanceCategory,
        symbols: impl IntoIterator<Item = &'a String>,
    ) -> Result<String> {
        let sbe = self.uses_sbe(category);
        let fast_depth = category == BinanceCategory::Usdm
            && self.usdm_fast_depth
            && self.depth_interval != "0ms";
        let streams = symbols
            .into_iter()
            .flat_map(|symbol| {
                market_streams(
                    self.book_stream,
                    self.depth_levels,
                    &self.depth_interval,
                    self.book_ticker,
                    fast_depth,
                    sbe,
                    symbol,
                )
            })
            .collect::<Vec<_>>();
        if streams.is_empty() {
            bail!("cannot build Binance websocket URL without streams");
        }
        Ok(format!(
            "{}/stream?streams={}",
            self.base_ws_url(category).trim_end_matches('/'),
            streams.join("/")
        ))
    }

    pub(super) fn base_ws_url(&self, category: BinanceCategory) -> &str {
        match category {
            BinanceCategory::Spot if self.spot_sbe => &self.spot_sbe_ws_url,
            BinanceCategory::Spot => &self.spot_ws_url,
            BinanceCategory::Usdm => &self.usdm_ws_url,
        }
    }

    pub(super) fn rest_url(&self, category: BinanceCategory) -> &str {
        match category {
            BinanceCategory::Spot => &self.spot_rest_url,
            BinanceCategory::Usdm => &self.usdm_rest_url,
        }
    }
}

/// The streams one market subscribes to.
pub(super) fn market_streams(
    book_stream: BookStream,
    depth_levels: u16,
    depth_interval: &str,
    book_ticker: bool,
    usdm_fast_depth: bool,
    spot_sbe: bool,
    symbol: &str,
) -> Vec<String> {
    let symbol = symbol.to_ascii_lowercase();
    if spot_sbe {
        let book = match book_stream {
            BookStream::Diff => format!("{symbol}@depth"),
            BookStream::Partial => format!("{symbol}@depth20"),
        };
        let mut streams = vec![book, format!("{symbol}@trade")];
        if book_ticker {
            streams.push(format!("{symbol}@bestBidAsk"));
        }
        return streams;
    }

    let book = match book_stream {
        BookStream::Diff => format!("{symbol}@depth@{depth_interval}"),
        BookStream::Partial => format!("{symbol}@depth{depth_levels}@{depth_interval}"),
    };
    let mut streams = vec![book, format!("{symbol}@trade")];
    if book_ticker {
        streams.push(format!("{symbol}@bookTicker"));
    }
    if usdm_fast_depth && book_stream == BookStream::Diff {
        streams.push(format!("{symbol}@depth@0ms"));
    }
    streams
}

/// The entries of the recorded instruments file: category and symbol, each
/// market once, all of `category` when this process records only one.
fn recorded_markets(category: Option<BinanceCategory>) -> Result<Vec<binance::MarketId>> {
    let mut markets: Vec<binance::MarketId> = Vec::new();
    for market in load_recorded::<binance::MarketId>()? {
        ensure!(
            !markets.contains(&market),
            "Binance {} {} is listed twice",
            market.category.as_str(),
            market.symbol
        );
        let kind = BinanceCategory::of(market.category);
        if let Some(category) = category {
            ensure!(
                kind == category,
                "BINANCE_CATEGORY={} records no {} market {}; list it in the {} unit's \
                 recorded instruments",
                category.as_str(),
                market.category.as_str(),
                market.symbol,
                market.category.as_str()
            );
        }
        markets.push(market);
    }
    Ok(markets)
}

#[derive(Clone)]
pub(super) struct MarketConfig {
    pub(super) category: BinanceCategory,
    pub(super) symbol: String,
    /// The part of the instrument ID after the dot: `BTCUSDTP`.
    pub(super) instrument_symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    pub(super) definition_json: String,
}

impl MarketConfig {
    fn new(definition: binance::MarketDefinition) -> Result<Self> {
        Ok(Self {
            category: BinanceCategory::of(definition.category),
            symbol: definition.symbol.clone(),
            instrument_symbol: definition.instrument_symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Binance market definition")?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum BinanceCategory {
    Spot,
    Usdm,
}

impl BinanceCategory {
    pub(super) fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "usdm" | "usd-m" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => {
                Ok(Self::Usdm)
            }
            other => bail!("unsupported Binance category {other}"),
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Usdm => "usdm",
        }
    }

    fn of(category: binance::Category) -> Self {
        match category {
            binance::Category::Spot => Self::Spot,
            binance::Category::Perp => Self::Usdm,
        }
    }
}
