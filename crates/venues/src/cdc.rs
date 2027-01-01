//! Crypto.com Exchange (`CDC`) market definitions: spot pairs (`CCY_PAIR`) and
//! linear perpetual swaps (`PERPETUAL_SWAP`), looked up from the Exchange v1
//! REST API (`GET /public/get-instruments`), and the instrument ID every
//! installation gives each one.
//!
//! A host names the markets it wants by Crypto.com's native instrument name:
//! `{"instrument_name": "BTC_USD"}` for spot, or
//! `{"instrument_name": "BTCUSD-PERP"}` for a perpetual swap.
//!
//! The naming rule: base and quote joined without separators, and `P` for a
//! perpetual swap: spot `BTC_USD` is `CDC.BTCUSD`, spot `BTC_USDT` is
//! `CDC.BTCUSDT`, and perpetual `BTCUSD-PERP` is `CDC.BTCUSDP`. Both base and
//! quote must be uppercase ASCII letters and digits.
//!
//! Every supported Crypto.com spot pair and perpetual swap sizes in base units
//! (`contract_size == "1"` on perpetuals; any other contract size or dated
//! `FUTURE` is refused), so `CDC` is in `BASE_UNIT_VENUES`.

use crate::market_rest::{DistinctNames, get_json, parse_positive_decimal, validate_symbol};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "CDC";
pub const DEFAULT_REST_URL: &str = "https://api.crypto.com/exchange/v1";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Supported Crypto.com market kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Spot,
    Perp,
}

impl MarketKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Perp => "perp",
        }
    }
}

/// A market as a host lists it: one entry of a CDC recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    /// Native Crypto.com instrument name, e.g. `BTC_USD` or `BTCUSD-PERP`.
    pub instrument_name: String,
}

/// Everything needed to read one Crypto.com market's recording, as the
/// Exchange v1 REST API described it when the market was resolved. Recorders
/// write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `CDC.<BASE><QUOTE>` (spot) or `CDC.<BASE><QUOTE>P` (perp).
    pub instrument: String,
    pub kind: MarketKind,
    /// Native Crypto.com instrument name, e.g. `BTC_USD` or `BTCUSD-PERP`.
    pub instrument_name: String,
    pub base: String,
    pub quote: String,
    /// Price tick size as a decimal string (`price_tick_size`).
    pub tick_size: String,
    /// Order size step as a decimal string (`qty_tick_size`).
    pub qty_step: String,
    /// Decimal places for order price (`quote_decimals`).
    pub price_decimals: u32,
    /// Decimal places for order quantity (`quantity_decimals`).
    pub qty_decimals: u32,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// Whether `instrument_name` is safe to use as an archive market directory
/// name: non-empty ASCII alphanumerics, `_`, or `-`.
pub fn is_valid_instrument_name(instrument_name: &str) -> bool {
    !instrument_name.is_empty()
        && instrument_name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(kind: MarketKind, base: &str, quote: &str) -> Result<String, String> {
    validate_symbol("CDC base", base)?;
    validate_symbol("CDC quote", quote)?;
    Ok(match kind {
        MarketKind::Spot => format!("{VENUE}.{base}{quote}"),
        MarketKind::Perp => format!("{VENUE}.{base}{quote}P"),
    })
}

/// Outer envelope of `GET /public/get-instruments`.
#[derive(Clone, Debug, Deserialize)]
pub struct InstrumentsResponse {
    pub code: i64,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub result: Option<InstrumentsResult>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct InstrumentsResult {
    pub data: Vec<InstrumentInfo>,
}

/// One entry from `GET /public/get-instruments`. Non-`symbol` fields default
/// to `None` so an unrelated future product type in the unfiltered global
/// listing cannot break startup for valid spot/perpetual markets; requested
/// markets validate every required field in [`resolve_instruments`].
#[derive(Clone, Debug, Default, Deserialize)]
pub struct InstrumentInfo {
    pub symbol: String,
    #[serde(default)]
    pub inst_type: Option<String>,
    #[serde(default)]
    pub base_ccy: Option<String>,
    #[serde(default)]
    pub quote_ccy: Option<String>,
    #[serde(default)]
    pub quote_decimals: Option<u32>,
    #[serde(default)]
    pub quantity_decimals: Option<u32>,
    #[serde(default)]
    pub price_tick_size: Option<String>,
    #[serde(default)]
    pub qty_tick_size: Option<String>,
    #[serde(default)]
    pub contract_size: Option<String>,
}

/// Resolve Crypto.com markets from a `GET /public/get-instruments` listing.
pub fn resolve_instruments(
    markets: &[MarketId],
    listed: &[InstrumentInfo],
) -> Result<Vec<MarketDefinition>, String> {
    let by_name: BTreeMap<&str, &InstrumentInfo> = listed
        .iter()
        .map(|info| (info.symbol.as_str(), info))
        .collect();
    let mut names = DistinctNames::new("CDC");
    let mut definitions = Vec::with_capacity(markets.len());
    for market in markets {
        if !is_valid_instrument_name(&market.instrument_name) {
            return Err(format!(
                "CDC instrument_name {:?} contains unsupported characters",
                market.instrument_name
            ));
        }
        let Some(info) = by_name.get(market.instrument_name.as_str()) else {
            return Err(format!(
                "CDC does not list instrument {}",
                market.instrument_name
            ));
        };
        let inst_type = info
            .inst_type
            .as_deref()
            .ok_or_else(|| format!("CDC {} is missing inst_type", market.instrument_name))?;
        let kind = match inst_type {
            "CCY_PAIR" => MarketKind::Spot,
            "PERPETUAL_SWAP" => {
                let contract_size = info.contract_size.as_deref().ok_or_else(|| {
                    format!(
                        "CDC perpetual {} is missing contract_size",
                        market.instrument_name
                    )
                })?;
                let parsed = parse_positive_decimal(contract_size).ok_or_else(|| {
                    format!(
                        "CDC perpetual {} has invalid contract_size {contract_size:?}",
                        market.instrument_name
                    )
                })?;
                if (parsed - 1.0).abs() > f64::EPSILON {
                    return Err(format!(
                        "CDC perpetual {} has unsupported contract_size {contract_size:?}; \
                         only base-unit perpetuals (contract_size == 1) are supported",
                        market.instrument_name
                    ));
                }
                MarketKind::Perp
            }
            other => {
                return Err(format!(
                    "CDC {} has unsupported inst_type {other:?}; only CCY_PAIR and PERPETUAL_SWAP are supported",
                    market.instrument_name
                ));
            }
        };
        let base_ccy = info
            .base_ccy
            .as_deref()
            .ok_or_else(|| format!("CDC {} is missing base_ccy", market.instrument_name))?;
        let quote_ccy = info
            .quote_ccy
            .as_deref()
            .ok_or_else(|| format!("CDC {} is missing quote_ccy", market.instrument_name))?;
        let price_decimals = info
            .quote_decimals
            .ok_or_else(|| format!("CDC {} is missing quote_decimals", market.instrument_name))?;
        let qty_decimals = info.quantity_decimals.ok_or_else(|| {
            format!(
                "CDC {} is missing quantity_decimals",
                market.instrument_name
            )
        })?;
        let raw_tick_size = info
            .price_tick_size
            .as_deref()
            .ok_or_else(|| format!("CDC {} is missing price_tick_size", market.instrument_name))?;
        let tick_size = raw_tick_size.trim();
        if parse_positive_decimal(tick_size).is_none() {
            return Err(format!(
                "CDC {} has invalid price_tick_size {:?}",
                market.instrument_name, raw_tick_size
            ));
        }
        let raw_qty_step = info
            .qty_tick_size
            .as_deref()
            .ok_or_else(|| format!("CDC {} is missing qty_tick_size", market.instrument_name))?;
        let qty_step = raw_qty_step.trim();
        if parse_positive_decimal(qty_step).is_none() {
            return Err(format!(
                "CDC {} has invalid qty_tick_size {:?}",
                market.instrument_name, raw_qty_step
            ));
        }
        let instrument = instrument_id(kind, base_ccy, quote_ccy)?;
        names.insert(&instrument, &market.instrument_name)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            kind,
            instrument_name: info.symbol.clone(),
            base: base_ccy.to_string(),
            quote: quote_ccy.to_string(),
            tick_size: tick_size.to_string(),
            qty_step: qty_step.to_string(),
            price_decimals,
            qty_decimals,
        });
    }
    Ok(definitions)
}

/// Fetch instrument definitions from Crypto.com Exchange v1 REST API.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let base = rest_url.trim_end_matches('/');
    let url = format!("{base}/public/get-instruments");
    let response: InstrumentsResponse = get_json(http, "CDC", &url).await?;
    if response.code != 0 {
        let msg = response.message.as_deref().unwrap_or("unknown error");
        return Err(format!(
            "CDC public/get-instruments failed with code {}: {msg}",
            response.code
        ));
    }
    let result = response
        .result
        .ok_or_else(|| "CDC public/get-instruments response missing result".to_string())?;
    resolve_instruments(markets, &result.data)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Trimmed real `GET /exchange/v1/public/get-instruments` response.
    const SAMPLE_INSTRUMENTS_JSON: &str = r#"{
        "id": -1,
        "method": "public/get-instruments",
        "code": 0,
        "result": {
            "data": [
                {
                    "symbol": "BTC_USD",
                    "inst_type": "CCY_PAIR",
                    "display_name": "BTC/USD",
                    "base_ccy": "BTC",
                    "quote_ccy": "USD",
                    "quote_decimals": 2,
                    "quantity_decimals": 5,
                    "price_tick_size": "0.01",
                    "qty_tick_size": "0.00001",
                    "max_leverage": "50",
                    "tradable": true,
                    "expiry_timestamp_ms": 0,
                    "beta_product": false,
                    "product_type": "DIGITAL_CURRENCIES",
                    "margin_buy_enabled": true,
                    "margin_sell_enabled": true
                },
                {
                    "symbol": "BTC_USDT",
                    "inst_type": "CCY_PAIR",
                    "display_name": "BTC/USDT",
                    "base_ccy": "BTC",
                    "quote_ccy": "USDT",
                    "quote_decimals": 2,
                    "quantity_decimals": 5,
                    "price_tick_size": "0.01",
                    "qty_tick_size": "0.00001",
                    "max_leverage": "50",
                    "tradable": true,
                    "expiry_timestamp_ms": 0,
                    "beta_product": false,
                    "product_type": "DIGITAL_CURRENCIES",
                    "margin_buy_enabled": true,
                    "margin_sell_enabled": true
                },
                {
                    "symbol": "BTCUSD-PERP",
                    "inst_type": "PERPETUAL_SWAP",
                    "display_name": "BTCUSD Perpetual",
                    "base_ccy": "BTC",
                    "quote_ccy": "USD",
                    "quote_decimals": 1,
                    "quantity_decimals": 4,
                    "price_tick_size": "0.1",
                    "qty_tick_size": "0.0001",
                    "max_leverage": "100",
                    "tradable": true,
                    "expiry_timestamp_ms": 0,
                    "beta_product": false,
                    "underlying_symbol": "BTCUSD-INDEX",
                    "contract_size": "1",
                    "product_type": "DIGITAL_CURRENCIES",
                    "margin_buy_enabled": false,
                    "margin_sell_enabled": false
                },
                {
                    "symbol": "MON_USD",
                    "inst_type": "CCY_PAIR",
                    "display_name": "MON/USD",
                    "base_ccy": "MON",
                    "quote_ccy": "USD",
                    "quote_decimals": 6,
                    "quantity_decimals": 0,
                    "price_tick_size": "0.000001",
                    "qty_tick_size": "10",
                    "max_leverage": "50",
                    "tradable": true,
                    "expiry_timestamp_ms": 0,
                    "beta_product": false,
                    "product_type": "DIGITAL_CURRENCIES",
                    "margin_buy_enabled": false,
                    "margin_sell_enabled": false
                },
                {
                    "symbol": "MONUSD-PERP",
                    "inst_type": "PERPETUAL_SWAP",
                    "display_name": "MONUSD Perpetual",
                    "base_ccy": "MON",
                    "quote_ccy": "USD",
                    "quote_decimals": 6,
                    "quantity_decimals": 0,
                    "price_tick_size": "0.000001",
                    "qty_tick_size": "100",
                    "max_leverage": "50",
                    "tradable": true,
                    "expiry_timestamp_ms": 0,
                    "beta_product": false,
                    "underlying_symbol": "MONUSD-INDEX",
                    "contract_size": "1",
                    "product_type": "DIGITAL_CURRENCIES",
                    "margin_buy_enabled": false,
                    "margin_sell_enabled": false
                },
                {
                    "symbol": "BTCUSD-261225",
                    "inst_type": "FUTURE",
                    "display_name": "BTCUSD Futures 20261225",
                    "base_ccy": "BTC",
                    "quote_ccy": "USD",
                    "quote_decimals": 1,
                    "quantity_decimals": 4,
                    "price_tick_size": "0.1",
                    "qty_tick_size": "0.0001",
                    "contract_size": "1"
                },
                {
                    "symbol": "SHIB_BTC@OEX_HK",
                    "inst_type": "CCY_PAIR",
                    "base_ccy": "SHIB",
                    "quote_ccy": "BTC",
                    "quote_decimals": 14,
                    "quantity_decimals": 0,
                    "price_tick_size": "0.00000000000001",
                    "qty_tick_size": "10000"
                }
            ]
        }
    }"#;

    fn sample_listed() -> Vec<InstrumentInfo> {
        let resp: InstrumentsResponse =
            serde_json::from_str(SAMPLE_INSTRUMENTS_JSON).expect("parse sample");
        assert_eq!(resp.code, 0);
        resp.result.expect("result").data
    }

    #[test]
    fn pins_canonical_names_and_definitions() {
        let listed = sample_listed();
        let cases = [
            (
                "BTC_USD",
                "CDC.BTCUSD",
                MarketKind::Spot,
                "0.01",
                "0.00001",
                2,
                5,
            ),
            (
                "BTC_USDT",
                "CDC.BTCUSDT",
                MarketKind::Spot,
                "0.01",
                "0.00001",
                2,
                5,
            ),
            (
                "BTCUSD-PERP",
                "CDC.BTCUSDP",
                MarketKind::Perp,
                "0.1",
                "0.0001",
                1,
                4,
            ),
            (
                "MON_USD",
                "CDC.MONUSD",
                MarketKind::Spot,
                "0.000001",
                "10",
                6,
                0,
            ),
            (
                "MONUSD-PERP",
                "CDC.MONUSDP",
                MarketKind::Perp,
                "0.000001",
                "100",
                6,
                0,
            ),
        ];
        let ids: Vec<MarketId> = cases
            .iter()
            .map(|(name, ..)| MarketId {
                instrument_name: (*name).to_string(),
            })
            .collect();
        let defs = resolve_instruments(&ids, &listed).expect("resolve");
        assert_eq!(defs.len(), cases.len());
        for (def, (native, expected_id, kind, tick, step, pdec, qdec)) in
            defs.iter().zip(cases.iter())
        {
            assert_eq!(def.schema_version, DEFINITION_SCHEMA_VERSION);
            assert_eq!(def.instrument, *expected_id);
            assert_eq!(def.kind, *kind);
            assert_eq!(def.instrument_name, *native);
            assert_eq!(def.tick_size, *tick);
            assert_eq!(def.qty_step, *step);
            assert_eq!(def.price_decimals, *pdec);
            assert_eq!(def.qty_decimals, *qdec);
            // Round-trip through JSON with deny_unknown_fields.
            let json = serde_json::to_string(def).expect("serialize");
            let parsed: MarketDefinition = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(&parsed, def);
        }
    }

    #[test]
    fn refuses_dated_futures_unknown_non_unit_contract_size_and_unsafe_names() {
        let listed = sample_listed();
        let err = resolve_instruments(
            &[MarketId {
                instrument_name: "BTCUSD-261225".to_string(),
            }],
            &listed,
        )
        .unwrap_err();
        assert!(err.contains("unsupported inst_type"), "{err}");

        let err = resolve_instruments(
            &[MarketId {
                instrument_name: "DOES_NOT_EXIST".to_string(),
            }],
            &listed,
        )
        .unwrap_err();
        assert!(err.contains("does not list"), "{err}");

        let err = resolve_instruments(
            &[MarketId {
                instrument_name: "SHIB_BTC@OEX_HK".to_string(),
            }],
            &listed,
        )
        .unwrap_err();
        assert!(err.contains("unsupported characters"), "{err}");

        let mut non_unit = listed.clone();
        non_unit.push(InstrumentInfo {
            symbol: "FOOUSD-PERP".to_string(),
            inst_type: Some("PERPETUAL_SWAP".to_string()),
            base_ccy: Some("FOO".to_string()),
            quote_ccy: Some("USD".to_string()),
            quote_decimals: Some(2),
            quantity_decimals: Some(0),
            price_tick_size: Some("0.01".to_string()),
            qty_tick_size: Some("1".to_string()),
            contract_size: Some("10".to_string()),
        });
        // An unrelated sparse product omitting optional fields must not break
        // resolving valid spot/perp markets.
        let sparse_json = r#"{
            "code": 0,
            "result": {
                "data": [
                    { "symbol": "FUTURE_NEW_PRODUCT" },
                    {
                        "symbol": "BTC_USD",
                        "inst_type": "CCY_PAIR",
                        "base_ccy": "BTC",
                        "quote_ccy": "USD",
                        "quote_decimals": 2,
                        "quantity_decimals": 5,
                        "price_tick_size": "0.01",
                        "qty_tick_size": "0.00001"
                    }
                ]
            }
        }"#;
        let sparse_resp: InstrumentsResponse =
            serde_json::from_str(sparse_json).expect("parse sparse");
        let resolved = resolve_instruments(
            &[MarketId {
                instrument_name: "BTC_USD".to_string(),
            }],
            &sparse_resp.result.unwrap().data,
        )
        .expect("resolve despite unrelated sparse entry");
        assert_eq!(resolved[0].instrument, "CDC.BTCUSD");

        let err = resolve_instruments(
            &[MarketId {
                instrument_name: "FOOUSD-PERP".to_string(),
            }],
            &non_unit,
        )
        .unwrap_err();
        assert!(err.contains("contract_size"), "{err}");
    }

    #[test]
    fn refuses_duplicate_resolved_names() {
        let listed = sample_listed();
        let err = resolve_instruments(
            &[
                MarketId {
                    instrument_name: "BTC_USD".to_string(),
                },
                MarketId {
                    instrument_name: "BTC_USD".to_string(),
                },
            ],
            &listed,
        )
        .unwrap_err();
        assert!(err.contains("CDC.BTCUSD"), "{err}");
    }
}
