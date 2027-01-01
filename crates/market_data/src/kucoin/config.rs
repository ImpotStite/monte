//! Configuration and startup resolution for the KuCoin market-data recorder.

use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{env_var_any, rest_client};
use crate::sequenced_obu::{CommonObuEnv, MarketConfig, ObuConfig, check_contract_multipliers};
use anyhow::{Context, Result, anyhow, bail};
use monte_venues::kucoin::{self, Category, MarketDefinition, MarketId};

pub(crate) const KUCOIN_DATA_DIR_NAME: &str = "kucoin";
pub(crate) const DEFAULT_SPOT_WS_URL: &str = "wss://x-push-spot.kucoin.com";
pub(crate) const DEFAULT_PERP_WS_URL: &str = "wss://x-push-futures.kucoin.com";
pub(crate) const DEFAULT_OBU_DEPTH: &str = "increment@10ms";
pub(crate) const DEFAULT_FAST_OBU_DEPTH: &str = "1";

pub(crate) fn parse_category(value: &str) -> Result<Category> {
    match value.trim().to_ascii_lowercase().as_str() {
        "spot" => Ok(Category::Spot),
        "perp" | "perps" | "perpetual" | "perpetuals" | "futures" | "linear" => Ok(Category::Perp),
        other => bail!("unsupported KuCoin category {other}"),
    }
}

pub(crate) fn parse_fast_obu_depth(value: &str) -> Result<Option<String>> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("none")
        || trimmed.eq_ignore_ascii_case("off")
        || trimmed.eq_ignore_ascii_case("false")
    {
        return Ok(None);
    }
    if trimmed == "1" {
        return Ok(Some(trimmed.to_string()));
    }
    bail!(
        "unsupported KUCOIN_FAST_OBU_DEPTH={trimmed:?}; supported values are \"1\" (default) or \"none\""
    );
}

pub(crate) async fn load_config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        KUCOIN_DATA_DIR_NAME,
        &["KUCOIN_SPOT_WS_URL", "KUCOIN_WS_URL"],
        DEFAULT_SPOT_WS_URL,
        &["KUCOIN_PERP_WS_URL", "KUCOIN_WS_URL"],
        DEFAULT_PERP_WS_URL,
        "KUCOIN_REST_URL",
        kucoin::DEFAULT_REST_URL,
    )?;
    let obu_depth = match env_var_any(&["KUCOIN_OBU_DEPTH"]) {
        Some(raw) => {
            let depth = raw.trim().to_string();
            if depth != "increment@10ms" {
                bail!(
                    "unsupported KUCOIN_OBU_DEPTH={depth:?}; only \"increment@10ms\" is supported"
                );
            }
            depth
        }
        None => DEFAULT_OBU_DEPTH.to_string(),
    };
    let fast_obu_depth = match env_var_any(&["KUCOIN_FAST_OBU_DEPTH"]) {
        Some(raw) => parse_fast_obu_depth(&raw)?,
        None => Some(DEFAULT_FAST_OBU_DEPTH.to_string()),
    };
    let category = env_var_any(&["KUCOIN_CATEGORY"])
        .map(|value| parse_category(&value))
        .transpose()?;

    let mut recorded: Vec<MarketId> = load_recorded()?;
    if let Some(selected) = category {
        recorded.retain(|market| market.category == selected);
    }
    if recorded.is_empty() {
        bail!("the recorded instruments list no KuCoin market");
    }
    let client = rest_client("KuCoin")?;
    let definitions = kucoin::fetch_definitions(&client, &common.rest_url, &recorded)
        .await
        .map_err(|err| anyhow!("{err}"))
        .with_context(|| format!("failed to resolve KuCoin markets from {}", common.rest_url))?;
    check_contract_values(&definitions)?;

    let markets = definitions
        .into_iter()
        .map(|def| {
            let definition_json =
                serde_json::to_string(&def).context("failed to serialize KuCoin definition")?;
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
        obu_depth,
        fast_obu_depth,
        category.map(Category::as_str),
        markets,
    ))
}

/// Every KuCoin perpetual sizes in contracts, so replay and live consumption
/// scale it from `instrument-metadata.json`. Refuse to start unless each
/// perpetual has an entry matching KuCoin's `unitSize`.
pub(crate) fn check_contract_values(definitions: &[MarketDefinition]) -> Result<()> {
    let perps: Vec<(&str, f64)> = definitions
        .iter()
        .filter(|def| def.category == Category::Perp)
        .map(|def| {
            let multiplier = def.quantity_multiplier().map_err(|err| anyhow!("{err}"))?;
            Ok((def.instrument.as_str(), multiplier))
        })
        .collect::<Result<_>>()?;
    check_contract_multipliers("KuCoin", "unitSize", &perps)
}
