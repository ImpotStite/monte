//! Travix market definitions: what a perpetual contract is, looked up from the
//! venue's public `/api/v1/contract/pairs` REST API, and the instrument ID
//! every installation gives it.
//!
//! A host names the markets it wants by Travix's native contract symbol, e.g.
//! `BTC-USDC` or `H100-USDC`. The naming rule, keeping only ASCII letters and
//! digits, uppercased:
//!
//! - every Travix contract is a linear perpetual settled in `settle_coin`
//!   (USDC), named `<BASE><QUOTE>P`: `BTC-USDC` is `TRAVIX.BTCUSDCP`,
//!   `MON-USDC` is `TRAVIX.MONUSDCP`, `H100-USDC` is `TRAVIX.H100USDCP`.
//!
//! Every market's resolved [`MarketDefinition`] is written into each recorded
//! segment's header so replay and simulation share the exact price tick,
//! quantity step, minimum quantity, and minimum notional.

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod requests;
pub(crate) mod rest;
mod signing;
mod units;

pub use live::{TravixLiveConfig, connect_travix_live_venue};
pub use signing::wallet_address_from_private_key;

use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "TRAVIX";
/// The production REST API origin (linked from `https://www.travix.finance/`).
pub const DEFAULT_REST_URL: &str = "https://beta.perp.travix.finance";
/// The production WebSocket URL.
pub const DEFAULT_WS_URL: &str = "wss://beta.perp.travix.finance/ws";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one Travix market's recording and enforce its
/// order size rules, as `/api/v1/contract/pairs` (and `/api/v1/contract/pairs/{id}`)
/// described it when resolved. Recorders write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `TRAVIX.<symbol>`, e.g. `TRAVIX.BTCUSDCP`.
    pub instrument: String,
    /// The numeric contract pair ID used in websocket channels
    /// (`v1_orderbook/<pair_id>`, `v1_trades/<pair_id>`) and cancel queries.
    pub pair_id: i64,
    /// The market's symbol as the venue spells it: `BTC-USDC`, `H100-USDC`.
    pub venue_symbol: String,
    pub base: String,
    pub quote: String,
    /// Minimum price increment, as a decimal string (e.g. `"0.1"`).
    pub price_tick: String,
    /// Minimum quantity increment in base units, as a decimal string (e.g. `"0.0001"`).
    pub quantity_step: String,
    /// Minimum base quantity an order may be, as a decimal string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_quantity: Option<String>,
    /// Maximum base quantity an order may be, as a decimal string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_quantity: Option<String>,
    /// Minimum notional value in quote units, as a decimal string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_notional: Option<String>,
    /// Maximum leverage allowed for the contract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_leverage: Option<u32>,
    /// Default leverage configured by the venue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_leverage: Option<u32>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `BTCUSDCP`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// The market's directory under `travix/events/`: the canonical symbol,
    /// e.g. `BTCUSDCP`.
    pub fn market_dir(&self) -> String {
        self.symbol().to_owned()
    }
}

/// Optional error envelope present on Travix REST responses.
#[derive(Clone, Debug, Deserialize)]
pub struct ApiError {
    pub code: i64,
    #[serde(default)]
    pub message: String,
}

impl ApiError {
    /// Travix uses `code == 0` or `code == 1` to indicate success.
    pub fn is_ok(&self) -> bool {
        self.code == 0 || self.code == 1
    }
}

/// The `GET /api/v1/contract/pairs` response.
#[derive(Clone, Debug, Deserialize)]
pub struct ContractPairsResponse {
    #[serde(default)]
    pub error: Option<ApiError>,
    #[serde(default)]
    pub contracts: Vec<ContractPairSummary>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ContractPairSummary {
    pub id: i64,
    pub symbol: String,
    pub trade_coin: String,
    pub settle_coin: String,
    #[serde(default)]
    pub status: i32,
    pub price_tick: String,
    pub quantity_step: String,
    #[serde(default)]
    pub min_notional: Option<String>,
    #[serde(default)]
    pub max_leverage: Option<u32>,
    #[serde(default)]
    pub default_leverage: Option<u32>,
}

/// The `GET /api/v1/contract/pairs/{id}` response.
#[derive(Clone, Debug, Deserialize)]
pub struct ContractPairDetailResponse {
    #[serde(default)]
    pub error: Option<ApiError>,
    pub contract: Option<ContractPairDetail>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ContractPairDetail {
    pub id: i64,
    pub symbol: String,
    #[serde(default)]
    pub min_quantity: Option<String>,
    #[serde(default)]
    pub max_quantity: Option<String>,
}

fn check_api_error(context: &str, error: Option<&ApiError>) -> Result<(), String> {
    if let Some(err) = error
        && !err.is_ok()
    {
        return Err(format!(
            "Travix {context} returned error code {}: {}",
            err.code, err.message
        ));
    }
    Ok(())
}

fn trim_decimal_string(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty decimal string".to_string());
    }
    let parsed: f64 = trimmed
        .parse()
        .map_err(|_| format!("invalid decimal {trimmed:?}"))?;
    if !parsed.is_finite() || parsed <= 0.0 {
        return Err(format!("non-positive decimal {trimmed:?}"));
    }
    if trimmed.contains(['e', 'E']) {
        return Ok(trimmed.to_owned());
    }
    if let Some((int_part, frac_part)) = trimmed.split_once('.') {
        let frac = frac_part.trim_end_matches('0');
        if frac.is_empty() {
            Ok(int_part.to_owned())
        } else {
            Ok(format!("{int_part}.{frac}"))
        }
    } else {
        Ok(trimmed.to_owned())
    }
}

fn optional_positive_decimal(raw: Option<&str>) -> Option<String> {
    let value = raw?.trim();
    if value.is_empty() {
        return None;
    }
    trim_decimal_string(value).ok()
}

/// Canonical instrument ID for a Travix contract given its base (`trade_coin`)
/// and quote (`settle_coin`): e.g. `("BTC", "USDC")` -> `"TRAVIX.BTCUSDCP"`.
pub fn instrument_id(base: &str, quote: &str) -> Result<String, String> {
    let base_part = crate::market_rest::symbol_part("Travix", base)?;
    let quote_part = crate::market_rest::symbol_part("Travix", quote)?;
    Ok(format!("{VENUE}.{base_part}{quote_part}P"))
}

/// Resolve `venue_symbols` (e.g. `["BTC-USDC", "H100-USDC"]`) from the
/// `/api/v1/contract/pairs` listing and optional per-pair details.
pub fn resolve(
    venue_symbols: &[String],
    pairs: &ContractPairsResponse,
    details: &[ContractPairDetail],
) -> Result<Vec<MarketDefinition>, String> {
    check_api_error("contract/pairs", pairs.error.as_ref())?;
    let mut names = crate::market_rest::DistinctNames::new("Travix markets");
    venue_symbols
        .iter()
        .map(|requested| {
            let pair = pairs
                .contracts
                .iter()
                .find(|contract| contract.symbol.eq_ignore_ascii_case(requested))
                .ok_or_else(|| format!("Travix lists no contract pair {requested}"))?;
            if pair.id <= 0 {
                return Err(format!(
                    "Travix contract pair {} has invalid id {}",
                    pair.symbol, pair.id
                ));
            }
            let detail = details.iter().find(|d| d.id == pair.id);
            let instrument = instrument_id(&pair.trade_coin, &pair.settle_coin)?;
            names.insert(&instrument, &pair.symbol)?;
            let price_tick = trim_decimal_string(&pair.price_tick).map_err(|err| {
                format!("Travix contract {} invalid price_tick: {err}", pair.symbol)
            })?;
            let quantity_step = trim_decimal_string(&pair.quantity_step).map_err(|err| {
                format!(
                    "Travix contract {} invalid quantity_step: {err}",
                    pair.symbol
                )
            })?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                pair_id: pair.id,
                venue_symbol: pair.symbol.clone(),
                base: pair.trade_coin.clone(),
                quote: pair.settle_coin.clone(),
                price_tick,
                quantity_step,
                min_quantity: optional_positive_decimal(
                    detail.and_then(|d| d.min_quantity.as_deref()),
                ),
                max_quantity: optional_positive_decimal(
                    detail.and_then(|d| d.max_quantity.as_deref()),
                ),
                min_notional: optional_positive_decimal(pair.min_notional.as_deref()),
                max_leverage: pair.max_leverage,
                default_leverage: pair.default_leverage,
            })
        })
        .collect()
}

/// Look up `venue_symbols` on `/api/v1/contract/pairs` (plus per-pair detail
/// endpoints for `min_quantity`/`max_quantity`) at `rest_url`.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    venue_symbols: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let base = rest_url.trim_end_matches('/');
    let url = format!("{base}/api/v1/contract/pairs");
    let pairs: ContractPairsResponse = crate::market_rest::get_json(http, "Travix", &url).await?;
    check_api_error("contract/pairs", pairs.error.as_ref())?;

    let mut details = Vec::with_capacity(venue_symbols.len());
    for requested in venue_symbols {
        let Some(pair) = pairs
            .contracts
            .iter()
            .find(|c| c.symbol.eq_ignore_ascii_case(requested))
        else {
            return Err(format!("Travix lists no contract pair {requested}"));
        };
        let detail_url = format!("{base}/api/v1/contract/pairs/{}", pair.id);
        let resp: ContractPairDetailResponse =
            crate::market_rest::get_json(http, "Travix", &detail_url).await?;
        check_api_error("contract/pairs/{id}", resp.error.as_ref())?;
        if let Some(detail) = resp.contract {
            details.push(detail);
        }
    }
    resolve(venue_symbols, &pairs, &details)
}

/// Blocking lookup of one Travix contract pair by `venue_symbol` (e.g. `"BTC-USDC"`),
/// for live strategy startup before the venue's worker runs.
pub fn fetch_definition_blocking(
    rest_url: &str,
    venue_symbol: &str,
) -> Result<MarketDefinition, String> {
    let base = rest_url.trim_end_matches('/');
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|err| format!("Travix HTTP client: {err}"))?;
    let pairs_url = format!("{base}/api/v1/contract/pairs");
    let pairs: ContractPairsResponse = client
        .get(&pairs_url)
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|err| format!("Travix contract/pairs: {}", err.without_url()))?;
    check_api_error("contract/pairs", pairs.error.as_ref())?;

    let pair = pairs
        .contracts
        .iter()
        .find(|c| c.symbol.eq_ignore_ascii_case(venue_symbol))
        .ok_or_else(|| format!("Travix lists no contract pair {venue_symbol}"))?;
    let detail_url = format!("{base}/api/v1/contract/pairs/{}", pair.id);
    let detail_resp: ContractPairDetailResponse = client
        .get(&detail_url)
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|err| format!("Travix contract/pairs/{}: {}", pair.id, err.without_url()))?;
    check_api_error("contract/pairs/{id}", detail_resp.error.as_ref())?;
    let details = detail_resp.contract.into_iter().collect::<Vec<_>>();
    resolve(&[venue_symbol.to_owned()], &pairs, &details)?
        .pop()
        .ok_or_else(|| format!("Travix lists no contract pair {venue_symbol}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_pairs() -> ContractPairsResponse {
        serde_json::from_value(json!({
            "error": { "code": 1, "message": "", "details": {} },
            "contracts": [
                {
                    "id": 1,
                    "symbol": "BTC-USDC",
                    "trade_coin": "BTC",
                    "settle_coin": "USDC",
                    "status": 1,
                    "price_tick": "0.100000000000000000",
                    "quantity_step": "0.000100000000000000",
                    "min_notional": "50.000000000000000000",
                    "max_leverage": 100,
                    "default_leverage": 20
                },
                {
                    "id": 2,
                    "symbol": "MON-USDC",
                    "trade_coin": "MON",
                    "settle_coin": "USDC",
                    "status": 1,
                    "price_tick": "0.000010000000000000",
                    "quantity_step": "1.000000000000000000",
                    "min_notional": "15.000000000000000000",
                    "max_leverage": 20,
                    "default_leverage": 5
                },
                {
                    "id": 4,
                    "symbol": "H100-USDC",
                    "trade_coin": "H100",
                    "settle_coin": "USDC",
                    "status": 1,
                    "price_tick": "0.000100000000000000",
                    "quantity_step": "0.010000000000000000",
                    "min_notional": "10.000000000000000000",
                    "max_leverage": 10,
                    "default_leverage": 10
                }
            ]
        }))
        .unwrap()
    }

    fn sample_details() -> Vec<ContractPairDetail> {
        vec![
            ContractPairDetail {
                id: 1,
                symbol: "BTC-USDC".into(),
                min_quantity: Some("0.001000000000000000".into()),
                max_quantity: Some("15.000000000000000000".into()),
            },
            ContractPairDetail {
                id: 2,
                symbol: "MON-USDC".into(),
                min_quantity: Some("2500.000000000000000000".into()),
                max_quantity: Some("2000000.000000000000000000".into()),
            },
            ContractPairDetail {
                id: 4,
                symbol: "H100-USDC".into(),
                min_quantity: Some("0.010000000000000000".into()),
                max_quantity: Some("10000.000000000000000000".into()),
            },
        ]
    }

    #[test]
    fn resolves_known_travix_contracts_and_pins_instrument_names() {
        let defs = resolve(
            &[
                "BTC-USDC".into(),
                "MON-USDC".into(),
                "H100-USDC".into(),
            ],
            &sample_pairs(),
            &sample_details(),
        )
        .unwrap();
        assert_eq!(defs.len(), 3);
        assert_eq!(defs[0].instrument, "TRAVIX.BTCUSDCP");
        assert_eq!(defs[0].pair_id, 1);
        assert_eq!(defs[0].price_tick, "0.1");
        assert_eq!(defs[0].quantity_step, "0.0001");
        assert_eq!(defs[0].min_quantity.as_deref(), Some("0.001"));
        assert_eq!(defs[0].max_quantity.as_deref(), Some("15"));
        assert_eq!(defs[0].min_notional.as_deref(), Some("50"));
        assert_eq!(defs[0].market_dir(), "BTCUSDCP");

        assert_eq!(defs[1].instrument, "TRAVIX.MONUSDCP");
        assert_eq!(defs[1].price_tick, "0.00001");
        assert_eq!(defs[1].quantity_step, "1");
        assert_eq!(defs[1].min_quantity.as_deref(), Some("2500"));

        assert_eq!(defs[2].instrument, "TRAVIX.H100USDCP");
        assert_eq!(defs[2].pair_id, 4);
        assert_eq!(defs[2].min_notional.as_deref(), Some("10"));
    }

    #[test]
    fn rejects_unknown_pair_and_duplicate_instruments() {
        let err = resolve(&["SOL-USDC".into()], &sample_pairs(), &[]).unwrap_err();
        assert!(err.contains("SOL-USDC"), "{err}");

        let err = resolve(
            &["BTC-USDC".into(), "btc-usdc".into()],
            &sample_pairs(),
            &sample_details(),
        )
        .unwrap_err();
        assert!(err.contains("TRAVIX.BTCUSDCP"), "{err}");
    }

    #[test]
    fn rejects_non_ok_api_error_envelope() {
        let pairs = ContractPairsResponse {
            error: Some(ApiError {
                code: 5001,
                message: "backend unavailable".into(),
            }),
            contracts: vec![],
        };
        let err = resolve(&["BTC-USDC".into()], &pairs, &[]).unwrap_err();
        assert!(err.contains("5001"), "{err}");
    }

    #[test]
    fn market_definition_round_trips_json() {
        let def = resolve(&["BTC-USDC".into()], &sample_pairs(), &sample_details())
            .unwrap()
            .pop()
            .unwrap();
        let json = serde_json::to_string(&def).unwrap();
        let parsed: MarketDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, def);
    }
}
