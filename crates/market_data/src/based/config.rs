//! Configuration for the Based (Atlas) market-data recorder.

use crate::binance::depth_snapshot;
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, initial_lookback_env, market_data_root_env,
    parse_segment_duration_env, run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_venues::based::{self, BasedNetwork};
use std::{env, path::PathBuf};
use tokio::time::Duration;

const BASED_DATA_DIR_NAME: &str = "based";
const DEFAULT_DEPTH_LEVELS: u16 = 20;
/// Based supports real-time `@0ms` depth updates (every Atlas book update as it arrives).
const DEFAULT_DEPTH_INTERVAL: &str = "0ms";

/// How the recorder follows a market's book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BookStream {
    /// The diff-depth stream (`<symbol>@depth@0ms`) seeded by a REST snapshot:
    /// full depth (top 500 levels per side at snapshot plus every changed level).
    Diff,
    /// The partial-depth stream (`<symbol>@depth20@0ms`): top levels as a whole book.
    Partial,
}

impl BookStream {
    pub(super) fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "diff" => Ok(Self::Diff),
            "partial" => Ok(Self::Partial),
            other => bail!("unsupported Based book stream {other}; expected diff or partial"),
        }
    }
}

#[derive(Clone)]
pub(super) struct Config {
    pub(super) spot_ws_url: String,
    pub(super) perp_ws_url: String,
    pub(super) data_dir: PathBuf,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) initial_lookback: Duration,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) book_stream: BookStream,
    pub(super) depth_levels: u16,
    pub(super) depth_interval: String,
    pub(super) spot_rest_url: String,
    pub(super) perp_rest_url: String,
    pub(super) snapshot_limit: u16,
    /// The single category this process records (`BASED_CATEGORY`), or every
    /// category when unset. Production runs one process per category.
    pub(super) category: Option<based::Category>,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    pub(super) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let network = match env_var_any(&["BASED_NETWORK"])
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None | Some("mainnet") => BasedNetwork::Mainnet,
            Some("testnet") => BasedNetwork::Testnet,
            Some(other) => {
                bail!("unsupported BASED_NETWORK {other:?}; expected mainnet or testnet")
            }
        };
        let category = env_var_any(&["BASED_CATEGORY"])
            .map(|value| parse_category(&value))
            .transpose()?;
        let recorded = recorded_markets(category)?;
        let ws_url = env_var_any(&["BASED_WS_URL", "WS_URL"]);
        let spot_ws_url = env_var_any(&["BASED_SPOT_WS_URL"])
            .or_else(|| ws_url.clone())
            .unwrap_or_else(|| network.ws_url().to_string());
        let perp_ws_url = env_var_any(&["BASED_PERP_WS_URL"])
            .or(ws_url)
            .unwrap_or_else(|| network.ws_url().to_string());
        let rest_url = env_var_any(&["BASED_REST_URL"]);
        let spot_rest_url = env_var_any(&["BASED_SPOT_REST_URL"])
            .or_else(|| rest_url.clone())
            .unwrap_or_else(|| network.rest_url().to_string());
        let perp_rest_url = env_var_any(&["BASED_PERP_REST_URL"])
            .or(rest_url)
            .unwrap_or_else(|| network.rest_url().to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(BASED_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let depth_levels = env::var("BASED_DEPTH_LEVELS")
            .ok()
            .map(|value| value.parse::<u16>().context("invalid BASED_DEPTH_LEVELS"))
            .transpose()?
            .unwrap_or(DEFAULT_DEPTH_LEVELS);
        let depth_interval = env_var_any(&["BASED_DEPTH_INTERVAL"])
            .unwrap_or_else(|| DEFAULT_DEPTH_INTERVAL.to_string());
        let book_stream = env_var_any(&["BASED_BOOK_STREAM"])
            .map(|value| BookStream::parse(&value))
            .transpose()?
            .unwrap_or(BookStream::Diff);
        let snapshot_limit = env::var("BASED_DEPTH_SNAPSHOT_LIMIT")
            .ok()
            .map(|value| {
                value
                    .parse::<u16>()
                    .context("invalid BASED_DEPTH_SNAPSHOT_LIMIT")
            })
            .transpose()?
            .unwrap_or(500);
        let http = depth_snapshot::http_client_for_venue("Based")?;
        let markets = based::fetch_definitions(&http, &spot_rest_url, &perp_rest_url, &recorded)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Based markets")?
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            spot_ws_url,
            perp_ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            book_stream,
            depth_levels,
            depth_interval,
            spot_rest_url,
            perp_rest_url,
            snapshot_limit,
            category,
            markets,
        })
    }

    pub(super) fn ws_url_for<'a>(
        &self,
        category: based::Category,
        symbols: impl IntoIterator<Item = &'a String>,
    ) -> Result<String> {
        let streams = symbols
            .into_iter()
            .flat_map(|symbol| {
                market_streams(
                    self.book_stream,
                    self.depth_levels,
                    &self.depth_interval,
                    symbol,
                )
            })
            .collect::<Vec<_>>();
        if streams.is_empty() {
            bail!("cannot build Based websocket URL without streams");
        }
        Ok(format!(
            "{}/stream?streams={}",
            self.base_ws_url(category).trim_end_matches('/'),
            streams.join("/")
        ))
    }

    pub(super) fn base_ws_url(&self, category: based::Category) -> &str {
        match category {
            based::Category::Spot => &self.spot_ws_url,
            based::Category::Perp => &self.perp_ws_url,
        }
    }

    pub(super) fn rest_url(&self, category: based::Category) -> &str {
        match category {
            based::Category::Spot => &self.spot_rest_url,
            based::Category::Perp => &self.perp_rest_url,
        }
    }
}

/// The streams one market subscribes to.
pub(super) fn market_streams(
    book_stream: BookStream,
    depth_levels: u16,
    depth_interval: &str,
    symbol: &str,
) -> Vec<String> {
    let symbol = symbol.to_ascii_lowercase();
    let book = match book_stream {
        BookStream::Diff => format!("{symbol}@depth@{depth_interval}"),
        BookStream::Partial => format!("{symbol}@depth{depth_levels}@{depth_interval}"),
    };
    vec![book, format!("{symbol}@trade")]
}

fn parse_category(value: &str) -> Result<based::Category> {
    match value.trim().to_ascii_lowercase().as_str() {
        "spot" => Ok(based::Category::Spot),
        "perp" | "perpetual" | "usdm" => Ok(based::Category::Perp),
        other => bail!("unsupported BASED_CATEGORY {other:?}; expected perp or spot"),
    }
}

fn recorded_markets(category: Option<based::Category>) -> Result<Vec<based::MarketId>> {
    let mut markets: Vec<based::MarketId> = Vec::new();
    for market in load_recorded::<based::MarketId>()? {
        ensure!(
            !markets.contains(&market),
            "Based {} {} is listed twice",
            market.category.as_str(),
            market.symbol
        );
        if let Some(category) = category {
            ensure!(
                market.category == category,
                "BASED_CATEGORY={} records no {} market {}; list it in the {} unit's \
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
    pub(super) category: based::Category,
    pub(super) symbol: String,
    /// The part of the instrument ID after the dot: `BTCUSDTP`.
    pub(super) instrument_symbol: String,
    /// The market's definition, stored in each segment's `market_definition` header.
    pub(super) definition_json: String,
}

impl MarketConfig {
    pub(super) fn new(definition: based::MarketDefinition) -> Result<Self> {
        Ok(Self {
            category: definition.category,
            symbol: definition.symbol.clone(),
            instrument_symbol: definition.instrument_symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Based market definition")?,
        })
    }
}
