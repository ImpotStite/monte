//! Configuration loading and startup market resolution for `pendle_lob_recorder`.

use super::fills::{ChainFillConfig, WatchedTarget};
use crate::clmm::venue::deserialize_non_null_string;
use crate::onchain::resolve::listed_once;
use crate::pendle::run::{RecordedKind, expected_for_kind, validate_expected_fields};
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env, rest_client,
    run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_venues::evm::chains::{ChainSpec, MONAD_CHAIN_ID};
use monte_venues::evm::hex::{address_hex, parse_contract_address};
use monte_venues::pendle::definition::PendleTokenKind;
use monte_venues::pendle_lob::{
    self, DEFAULT_PRECISION_DECIMAL, DEFAULT_REST_URL, DEFAULT_WS_URL, MarketDefinition,
    MarketRequest, VENUE,
};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use tokio::time::Duration;

pub(super) const ROOT_DIR: &str = "pendlelob";
const DEFAULT_FILLS_POLL_MS: u64 = 1_000;
const MIN_FILLS_POLL_MS: u64 = 50;

fn default_precision_decimal() -> i8 {
    DEFAULT_PRECISION_DECIMAL
}

/// One entry in `MARKET_DATA_RECORDED_INSTRUMENTS` for `pendle_lob_recorder`.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordedMarket {
    pub chain_id: u64,
    pub market_address: String,
    #[serde(default)]
    pub kind: RecordedKind,
    #[serde(default = "default_precision_decimal")]
    pub precision_decimal: i8,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub expected_instrument: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub expected_pt_instrument: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub expected_yt_instrument: Option<String>,
}

#[derive(Clone, Debug)]
pub(super) struct InstrumentConfig {
    pub(super) chain_id: u64,
    pub(super) market_address: String,
    pub(super) sy_address: String,
    pub(super) yt_address: String,
    pub(super) token_kind: PendleTokenKind,
    pub(super) pt_decimals: u8,
    pub(super) precision_decimal: i8,
    pub(super) room: String,
    pub(super) instrument_symbol: String,
    pub(super) market_dir: String,
    /// Maturity in Unix nanoseconds. Pendle sends no book after it.
    pub(super) expiry_ns: i64,
    pub(super) definition_json: String,
}

#[derive(Clone, Debug)]
pub(super) struct Config {
    pub(super) data_dir: PathBuf,
    pub(super) ws_url: String,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) avro_codec: AvroCodecChoice,
    /// `PENDLE_LOB_SILENCE_SECONDS`: cap on each room's read deadline.
    pub(super) silence_limit: Duration,
    pub(super) instruments: Vec<InstrumentConfig>,
    pub(super) fill_chains: Vec<ChainFillConfig>,
}

/// `PENDLE_LOB_SILENCE_SECONDS`, defaulting to 60s in production and to the
/// recorder websocket's short test default when unset under `cfg(test)`.
pub(super) fn silence_limit_env() -> Result<Duration> {
    match crate::recorder_common::parse_env::<u64>("PENDLE_LOB_SILENCE_SECONDS")? {
        Some(0) => bail!("PENDLE_LOB_SILENCE_SECONDS must be at least 1"),
        Some(secs) => Ok(Duration::from_secs(secs)),
        None => Ok(crate::recorder_websocket::DEFAULT_SILENCE_LIMIT),
    }
}

/// Validate `entries` and expand `kind = "both"` into [`MarketRequest`]s.
pub(crate) fn expand_entries(entries: Vec<RecordedMarket>) -> Result<Vec<MarketRequest>> {
    ensure!(
        !entries.is_empty(),
        "{VENUE} recorded instruments must contain at least one market"
    );
    let mut precisions = BTreeMap::new();
    let mut keys = Vec::new();
    let mut requests = Vec::with_capacity(entries.len() * 2);
    for entry in &entries {
        pendle_lob::validate_chain(entry.chain_id).map_err(|err| anyhow!(err))?;
        pendle_lob::validate_precision(entry.precision_decimal).map_err(|err| anyhow!(err))?;
        validate_expected_fields(
            VENUE,
            &entry.market_address,
            entry.kind,
            entry.expected_instrument.as_deref(),
            entry.expected_pt_instrument.as_deref(),
            entry.expected_yt_instrument.as_deref(),
        )?;
        let addr_lower = address_hex(
            &parse_contract_address(&entry.market_address).map_err(|err| {
                anyhow!("{VENUE} market_address {:?}: {err}", entry.market_address)
            })?,
        );
        let precision = precisions
            .entry((entry.chain_id, addr_lower.clone()))
            .or_insert(entry.precision_decimal);
        ensure!(
            *precision == entry.precision_decimal,
            "{VENUE} market {}:{addr_lower} must use one precision_decimal",
            entry.chain_id
        );
        for &token_kind in entry.kind.kinds() {
            keys.push((entry.chain_id, addr_lower.clone(), token_kind));
            requests.push(MarketRequest {
                chain_id: entry.chain_id,
                market_address: addr_lower.clone(),
                token_kind,
                precision_decimal: entry.precision_decimal,
                expected_instrument: expected_for_kind(
                    token_kind,
                    entry.expected_instrument.as_deref(),
                    entry.expected_pt_instrument.as_deref(),
                    entry.expected_yt_instrument.as_deref(),
                )
                .map(str::to_owned),
            });
        }
    }
    listed_once("PENDLELOB (chain_id, market_address, kind)", keys)?;
    Ok(requests)
}

impl InstrumentConfig {
    pub(super) fn from_definition(def: &MarketDefinition) -> Result<Self> {
        let definition_json =
            serde_json::to_string(def).context("failed to serialize PENDLELOB MarketDefinition")?;
        Ok(Self {
            chain_id: def.chain_id,
            market_address: def.market_address.clone(),
            sy_address: def.sy_address.clone(),
            yt_address: def.yt_address.clone(),
            token_kind: def.token_kind,
            pt_decimals: def.pt_decimals,
            precision_decimal: def.precision_decimal,
            room: def.socket_room(),
            instrument_symbol: def.symbol().to_owned(),
            market_dir: def.market_dir(),
            expiry_ns: i64::try_from(def.expiry)
                .unwrap_or(i64::MAX)
                .saturating_mul(1_000_000_000),
            definition_json,
        })
    }
}

impl Config {
    pub(super) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(ROOT_DIR);
        let ws_url =
            env_var_any(&["PENDLE_LOB_WS_URL"]).unwrap_or_else(|| DEFAULT_WS_URL.to_owned());
        let rest_url =
            env_var_any(&["PENDLE_LOB_REST_URL"]).unwrap_or_else(|| DEFAULT_REST_URL.to_owned());
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let silence_limit = silence_limit_env()?;

        let entries: Vec<RecordedMarket> = load_recorded()?;
        let requests = expand_entries(entries)?;
        let http = rest_client(VENUE)?;
        let definitions = pendle_lob::resolve_markets(&http, &rest_url, &requests)
            .await
            .map_err(|err| anyhow!(err))?;
        let instruments = definitions
            .iter()
            .map(InstrumentConfig::from_definition)
            .collect::<Result<Vec<_>>>()?;
        let fill_chains = resolve_fill_chains(&instruments, silence_limit)?;

        Ok(Self {
            data_dir,
            ws_url,
            run_seconds,
            segment_duration,
            avro_codec,
            silence_limit,
            instruments,
            fill_chains,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FillsMode {
    Disabled,
    Auto,
    Required,
}

fn fills_mode_env() -> Result<FillsMode> {
    match env_var_any(&["PENDLE_LOB_ENABLE_FILLS"]) {
        None => Ok(FillsMode::Auto),
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "0" | "false" | "no" => Ok(FillsMode::Disabled),
            "1" | "true" | "yes" => Ok(FillsMode::Required),
            other => bail!("PENDLE_LOB_ENABLE_FILLS must be true or false; got {other:?}"),
        },
    }
}

fn fills_poll_interval_env() -> Result<Duration> {
    match crate::recorder_common::parse_env::<u64>("PENDLE_LOB_FILLS_POLL_MS")? {
        None => Ok(Duration::from_millis(DEFAULT_FILLS_POLL_MS)),
        Some(ms) if ms < MIN_FILLS_POLL_MS => {
            bail!("PENDLE_LOB_FILLS_POLL_MS must be at least {MIN_FILLS_POLL_MS}; got {ms}")
        }
        Some(ms) => Ok(Duration::from_millis(ms)),
    }
}

/// What to log for a chain that records books but no trades, because its RPC
/// is not set and nothing says that this is wanted.
pub(super) fn no_trades_warning(spec: &ChainSpec) -> String {
    format!(
        "{VENUE} chain {}: warning: {} is not set, so only books are recorded, not trades. \
         A simulation on this recording cannot fill resting orders. Set it, or set \
         PENDLE_LOB_ENABLE_FILLS=true to use public RPCs, or =false to hide this warning",
        spec.chain_id, spec.http_rpc_env
    )
}

pub(super) fn resolve_fill_chains(
    instruments: &[InstrumentConfig],
    silence_limit: Duration,
) -> Result<Vec<ChainFillConfig>> {
    let mode = fills_mode_env()?;
    if mode == FillsMode::Disabled {
        return Ok(Vec::new());
    }
    let poll_interval = fills_poll_interval_env()?;
    let router_override = match env_var_any(&["PENDLE_LOB_LIMIT_ROUTER"]) {
        Some(raw) => Some(address_hex(
            &parse_contract_address(&raw)
                .map_err(|err| anyhow!("PENDLE_LOB_LIMIT_ROUTER {raw:?}: {err}"))?,
        )),
        None => None,
    };

    let mut by_chain: BTreeMap<u64, Vec<WatchedTarget>> = BTreeMap::new();
    for (idx, inst) in instruments.iter().enumerate() {
        by_chain
            .entry(inst.chain_id)
            .or_default()
            .push(WatchedTarget {
                target_index: idx,
                sy_address: inst.sy_address.clone(),
                yt_address: inst.yt_address.clone(),
                pt_decimals: inst.pt_decimals,
                token_kind: inst.token_kind,
            });
    }

    let mut out = Vec::new();
    for (chain_id, targets) in by_chain {
        let spec = pendle_lob::validate_chain(chain_id).map_err(|err| anyhow!(err))?;
        let env_http = env_var_any(&[spec.http_rpc_env]);
        let env_ws = env_var_any(&[spec.ws_rpc_env]);
        let (http_url, ws_url) = match (mode, env_http) {
            (FillsMode::Auto, None) => {
                eprintln!("{}", no_trades_warning(spec));
                continue;
            }
            (_, Some(http)) => (http, env_ws),
            (FillsMode::Required, None) => {
                let default_http = spec.default_http_rpc.ok_or_else(|| {
                    anyhow!(
                        "{VENUE} chain {chain_id} has no default HTTP RPC; set {}",
                        spec.http_rpc_env
                    )
                })?;
                (
                    default_http.to_owned(),
                    env_ws.or_else(|| spec.default_ws_rpc.map(str::to_owned)),
                )
            }
            (FillsMode::Disabled, _) => unreachable!(),
        };
        let limit_router = router_override
            .clone()
            .or_else(|| spec.pendle_limit_router.map(str::to_owned))
            .ok_or_else(|| {
                anyhow!("{VENUE} chain {chain_id} has no configured PendleLimitRouter address")
            })?;
        let max_block_range = if chain_id == MONAD_CHAIN_ID { 100 } else { 400 };
        let ws_subscribe_timeout = Duration::from_secs(15).min(silence_limit);
        out.push(ChainFillConfig {
            chain_id,
            limit_router,
            http_url,
            ws_url,
            poll_interval,
            max_block_range,
            silence_limit,
            ws_subscribe_timeout,
            targets,
        });
    }
    Ok(out)
}
