//! Configuration and startup resolution for the Gate market-data recorder.

use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{env_var_any, rest_client};
use crate::sequenced_obu::{CommonObuEnv, MarketConfig, ObuConfig, check_contract_multipliers};
use anyhow::{Context, Result, anyhow, bail};
use monte_venues::gate::{self, Category, MarketDefinition, MarketId};

pub(crate) const GATE_DATA_DIR_NAME: &str = "gate";
pub(crate) const DEFAULT_SPOT_WS_URL: &str = "wss://api.gateio.ws/ws/v4/ws/spot/sbe";
pub(crate) const DEFAULT_PERP_WS_URL: &str = "wss://fx-ws.gateio.ws/v4/ws/usdt/sbe";
pub(crate) const DEFAULT_OBU_DEPTH: usize = 50;

pub(crate) fn parse_category(value: &str) -> Result<Category> {
    match value.trim().to_ascii_lowercase().as_str() {
        "spot" => Ok(Category::Spot),
        "perp" | "perps" | "perpetual" | "perpetuals" | "futures" | "usdt" | "linear" => {
            Ok(Category::Perp)
        }
        other => bail!("unsupported Gate category {other}"),
    }
}

pub(crate) async fn load_config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        GATE_DATA_DIR_NAME,
        &["GATE_SPOT_WS_URL", "GATE_WS_URL"],
        DEFAULT_SPOT_WS_URL,
        &["GATE_PERP_WS_URL", "GATE_WS_URL"],
        DEFAULT_PERP_WS_URL,
        "GATE_REST_URL",
        gate::DEFAULT_REST_URL,
    )?;
    let obu_depth = match env_var_any(&["GATE_OBU_DEPTH"]) {
        Some(raw) => {
            let depth: usize = raw
                .trim()
                .parse()
                .with_context(|| format!("invalid GATE_OBU_DEPTH={raw:?}"))?;
            if depth != 50 && depth != 400 {
                bail!("unsupported GATE_OBU_DEPTH={depth}; Gate OBU supports 50 or 400");
            }
            depth
        }
        None => DEFAULT_OBU_DEPTH,
    };
    let category = env_var_any(&["GATE_CATEGORY"])
        .map(|value| parse_category(&value))
        .transpose()?;

    let mut recorded: Vec<MarketId> = load_recorded()?;
    if let Some(selected) = category {
        recorded.retain(|market| market.category == selected);
    }
    if recorded.is_empty() {
        bail!("the recorded instruments list no Gate market");
    }
    let client = rest_client("Gate")?;
    let definitions = gate::fetch_definitions(&client, &common.rest_url, &recorded)
        .await
        .map_err(|err| anyhow!("{err}"))
        .with_context(|| format!("failed to resolve Gate markets from {}", common.rest_url))?;
    check_contract_values(&definitions)?;

    let markets = definitions
        .into_iter()
        .map(|def| {
            let definition_json =
                serde_json::to_string(&def).context("failed to serialize Gate definition")?;
            let instrument_symbol = def.instrument_symbol().to_string();
            Ok(MarketConfig {
                category: def.category.as_str(),
                pair: def.symbol,
                instrument_symbol,
                instrument: def.instrument,
                definition_json,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(common.into_config(
        obu_depth.to_string(),
        None,
        category.map(Category::as_str),
        markets,
    ))
}

/// Every Gate perpetual sizes in contracts, so replay and live consumption scale
/// it from `instrument-metadata.json`. Refuse to start unless each perpetual has
/// an entry matching Gate's `quanto_multiplier`.
pub(crate) fn check_contract_values(definitions: &[MarketDefinition]) -> Result<()> {
    let perps: Vec<(&str, f64)> = definitions
        .iter()
        .filter(|def| def.category == Category::Perp)
        .map(|def| {
            let multiplier = def.quantity_multiplier().map_err(|err| anyhow!("{err}"))?;
            Ok((def.instrument.as_str(), multiplier))
        })
        .collect::<Result<_>>()?;
    check_contract_multipliers("Gate", "quanto_multiplier", &perps)
}
