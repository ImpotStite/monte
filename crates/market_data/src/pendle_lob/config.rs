//! Configuration loading and startup market resolution for `pendle_lob_recorder`.

use crate::clmm::venue::deserialize_non_null_string;
use crate::onchain::resolve::listed_once;
use crate::pendle::run::{RecordedKind, expected_for_kind, validate_expected_fields};
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env, rest_client,
    run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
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
    pub(super) token_kind: PendleTokenKind,
    pub(super) pt_decimals: u8,
    pub(super) precision_decimal: i8,
    pub(super) room: String,
    pub(super) instrument_symbol: String,
    pub(super) market_dir: String,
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
            token_kind: def.token_kind,
            pt_decimals: def.pt_decimals,
            precision_decimal: def.precision_decimal,
            room: def.socket_room(),
            instrument_symbol: def.symbol().to_owned(),
            market_dir: def.market_dir(),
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

        Ok(Self {
            data_dir,
            ws_url,
            run_seconds,
            segment_duration,
            avro_codec,
            silence_limit,
            instruments,
        })
    }
}
