//! Gate (gate.io) market definitions: what a spot currency pair or USDT-settled
//! linear perpetual contract is, looked up from the venue's v4 REST API, and
//! the instrument ID every installation gives it.
//!
//! A host names the markets it wants by category and Gate native pair/contract
//! name: `{"category": "spot", "symbol": "BTC_USDT"}` for spot, or
//! `{"category": "perp", "symbol": "BTC_USDT"}` for a USDT-settled perpetual.
//! Spot and perpetual markets share the same `BASE_QUOTE` spelling, so the
//! symbol alone does not name a market.
//!
//! The naming rule: base and quote joined without the underscore, and `P` for
//! a perpetual: spot `BTC_USDT` is `GATE.BTCUSDT`, the USDT perpetual
//! `BTC_USDT` is `GATE.BTCUSDTP`. Both base and quote must be uppercase ASCII
//! letters and digits.
//!
//! Perpetual sizes are in contracts, each worth [`MarketDefinition::contract_value`]
//! (`quanto_multiplier`) of the base asset, so their quantity multiplier is
//! that value. Spot sizes are in the base asset.

use crate::market_rest::{
    DistinctNames, get_json, normalize_optional_positive, parse_positive_decimal, validate_symbol,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "GATE";
pub const DEFAULT_REST_URL: &str = "https://api.gateio.ws";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Gate market category: spot or USDT-settled linear perpetual.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    Spot,
    Perp,
}

impl Category {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Perp => "perp",
        }
    }
}

/// Whether the Gate instrument `symbol` (the part of the instrument ID after
/// the dot) sizes in contracts: a perpetual's does, and the naming rule ends a
/// perpetual's symbol, and only a perpetual's, with `P`.
pub fn sizes_in_contracts(symbol: &str) -> bool {
    monte_core::is_perp_symbol(symbol)
}

/// A market as a host lists it: one entry of a Gate recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub category: Category,
    /// As Gate spells it: `BTC_USDT`.
    pub symbol: String,
}

/// Everything needed to read one Gate market's recording, as the v4 REST API
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `GATE.<BASE><QUOTE>` (spot) or `GATE.<BASE><QUOTE>P` (perp).
    pub instrument: String,
    pub category: Category,
    /// Native Gate currency pair or contract name, e.g. `BTC_USDT`.
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// Price tick size as a decimal string (`10^-precision` on spot,
    /// `order_price_round` on perp).
    pub tick_size: String,
    /// Order size step (`10^-amount_precision` in base units on spot, `"1"`
    /// contract on perp).
    pub qty_step: String,
    /// A perpetual's `quanto_multiplier`: base units per contract. `None` on
    /// spot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_value: Option<String>,
    /// Minimum order size (`min_base_amount` on spot, `order_size_min`
    /// contracts on perp) when reported by the venue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_size: Option<String>,
    /// Minimum quote notional (`min_quote_amount` on spot) when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_notional: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// What one unit of a recorded size is in the base: the contract value
    /// (`quanto_multiplier`) for a perpetual, 1 for spot.
    pub fn quantity_multiplier(&self) -> Result<f64, String> {
        let Some(value) = &self.contract_value else {
            return Ok(1.0);
        };
        parse_positive_decimal(value)
            .ok_or_else(|| format!("Gate {} has invalid contract value {value:?}", self.symbol))
    }
}

/// Split a Gate `BASE_QUOTE` pair/contract name into `(base, quote)`.
pub fn split_pair(symbol: &str) -> Result<(&str, &str), String> {
    let Some((base, quote)) = symbol.split_once('_') else {
        return Err(format!("Gate symbol {symbol:?} must be BASE_QUOTE"));
    };
    validate_symbol("Gate base", base)?;
    validate_symbol("Gate quote", quote)?;
    Ok((base, quote))
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(category: Category, base: &str, quote: &str) -> Result<String, String> {
    validate_symbol("Gate base", base)?;
    validate_symbol("Gate quote", quote)?;
    Ok(match category {
        Category::Spot => format!("{VENUE}.{base}{quote}"),
        Category::Perp => format!("{VENUE}.{base}{quote}P"),
    })
}

/// One entry from `GET /api/v4/spot/currency_pairs`.
#[derive(Clone, Debug, Deserialize)]
pub struct SpotCurrencyPair {
    pub id: String,
    pub base: String,
    pub quote: String,
    /// Decimal places for order price.
    pub precision: u32,
    /// Decimal places for order base amount.
    pub amount_precision: u32,
    #[serde(default)]
    pub min_base_amount: Option<String>,
    #[serde(default)]
    pub min_quote_amount: Option<String>,
}

/// One entry from `GET /api/v4/futures/usdt/contracts`.
#[derive(Clone, Debug, Deserialize)]
pub struct FuturesContract {
    pub name: String,
    /// `"direct"` for linear USDT-settled perpetuals, `"inverse"` otherwise.
    #[serde(rename = "type")]
    pub contract_type: String,
    pub quanto_multiplier: String,
    pub order_price_round: String,
    #[serde(default)]
    pub order_size_min: Option<u64>,
}

fn decimal_step(decimals: u32) -> Result<String, String> {
    crate::market_rest::decimal_step("Gate", decimals)
}

/// Resolve spot markets from a `GET /api/v4/spot/currency_pairs` listing.
pub fn resolve_spot(
    markets: &[MarketId],
    listed: &[SpotCurrencyPair],
) -> Result<Vec<MarketDefinition>, String> {
    let by_id: BTreeMap<&str, &SpotCurrencyPair> =
        listed.iter().map(|p| (p.id.as_str(), p)).collect();
    let mut names = DistinctNames::new("Gate spot");
    let mut definitions = Vec::with_capacity(markets.len());
    for market in markets {
        if market.category != Category::Spot {
            return Err(format!(
                "expected Gate spot market, got {:?} {}",
                market.category, market.symbol
            ));
        }
        let (expected_base, expected_quote) = split_pair(&market.symbol)?;
        let Some(info) = by_id.get(market.symbol.as_str()) else {
            return Err(format!("Gate spot does not list {}", market.symbol));
        };
        let instrument = instrument_id(Category::Spot, &info.base, &info.quote)?;
        if info.base != expected_base || info.quote != expected_quote {
            return Err(format!(
                "Gate spot {} lists base/quote {}/{}, expected {expected_base}/{expected_quote}",
                market.symbol, info.base, info.quote
            ));
        }
        names.insert(&instrument, &market.symbol)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            category: Category::Spot,
            symbol: info.id.clone(),
            base: info.base.clone(),
            quote: info.quote.clone(),
            tick_size: decimal_step(info.precision)?,
            qty_step: decimal_step(info.amount_precision)?,
            contract_value: None,
            min_size: normalize_optional_positive(info.min_base_amount.as_deref()),
            min_notional: normalize_optional_positive(info.min_quote_amount.as_deref()),
        });
    }
    Ok(definitions)
}

/// Resolve USDT-settled linear perpetual contracts from a
/// `GET /api/v4/futures/usdt/contracts` listing.
pub fn resolve_perp(
    markets: &[MarketId],
    listed: &[FuturesContract],
) -> Result<Vec<MarketDefinition>, String> {
    let by_name: BTreeMap<&str, &FuturesContract> =
        listed.iter().map(|c| (c.name.as_str(), c)).collect();
    let mut names = DistinctNames::new("Gate perp");
    let mut definitions = Vec::with_capacity(markets.len());
    for market in markets {
        if market.category != Category::Perp {
            return Err(format!(
                "expected Gate perp market, got {:?} {}",
                market.category, market.symbol
            ));
        }
        let (base, quote) = split_pair(&market.symbol)?;
        if quote != "USDT" {
            return Err(format!(
                "Gate perp {} is not USDT-settled (quote is {quote})",
                market.symbol
            ));
        }
        let Some(info) = by_name.get(market.symbol.as_str()) else {
            return Err(format!(
                "Gate USDT perpetuals do not list {}",
                market.symbol
            ));
        };
        if info.contract_type != "direct" {
            return Err(format!(
                "Gate perp {} has contract type {:?}, only direct (linear) perpetuals are supported",
                market.symbol, info.contract_type
            ));
        }
        if parse_positive_decimal(&info.quanto_multiplier).is_none() {
            return Err(format!(
                "Gate perp {} has invalid quanto_multiplier {:?}",
                market.symbol, info.quanto_multiplier
            ));
        }
        if parse_positive_decimal(&info.order_price_round).is_none() {
            return Err(format!(
                "Gate perp {} has invalid order_price_round {:?}",
                market.symbol, info.order_price_round
            ));
        }
        let instrument = instrument_id(Category::Perp, base, quote)?;
        names.insert(&instrument, &market.symbol)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            category: Category::Perp,
            symbol: info.name.clone(),
            base: base.to_string(),
            quote: quote.to_string(),
            tick_size: info.order_price_round.trim().to_string(),
            qty_step: "1".to_string(),
            contract_value: Some(info.quanto_multiplier.trim().to_string()),
            min_size: info
                .order_size_min
                .filter(|v| *v > 0)
                .map(|v| v.to_string()),
            min_notional: None,
        });
    }
    Ok(definitions)
}

/// Fetch Gate's spot currency pairs and/or USDT perpetual contracts as needed
/// and resolve every market in `markets`, preserving order.
pub async fn fetch_definitions(
    client: &reqwest::Client,
    rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let base = rest_url.trim_end_matches('/');
    let spot_ids: Vec<MarketId> = markets
        .iter()
        .filter(|m| m.category == Category::Spot)
        .cloned()
        .collect();
    let perp_ids: Vec<MarketId> = markets
        .iter()
        .filter(|m| m.category == Category::Perp)
        .cloned()
        .collect();

    let mut spot_defs = if spot_ids.is_empty() {
        Vec::new()
    } else {
        let listed: Vec<SpotCurrencyPair> = get_json(
            client,
            "Gate spot",
            &format!("{base}/api/v4/spot/currency_pairs"),
        )
        .await?;
        resolve_spot(&spot_ids, &listed)?
    };
    let mut perp_defs = if perp_ids.is_empty() {
        Vec::new()
    } else {
        let listed: Vec<FuturesContract> = get_json(
            client,
            "Gate USDT futures",
            &format!("{base}/api/v4/futures/usdt/contracts"),
        )
        .await?;
        resolve_perp(&perp_ids, &listed)?
    };

    let mut spot_iter = spot_defs.drain(..);
    let mut perp_iter = perp_defs.drain(..);
    let mut ordered = Vec::with_capacity(markets.len());
    for market in markets {
        let def = match market.category {
            Category::Spot => spot_iter.next().expect("spot def count matches"),
            Category::Perp => perp_iter.next().expect("perp def count matches"),
        };
        ordered.push(def);
    }
    Ok(ordered)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPOT_LISTING: &str = r#"[
      {
        "id": "BTC_USDT",
        "base": "BTC",
        "quote": "USDT",
        "precision": 1,
        "amount_precision": 6,
        "min_base_amount": "0.000001",
        "min_quote_amount": "3"
      },
      {
        "id": "ETH_USDT",
        "base": "ETH",
        "quote": "USDT",
        "precision": 2,
        "amount_precision": 5,
        "min_base_amount": "0.0001",
        "min_quote_amount": "3"
      }
    ]"#;

    const PERP_LISTING: &str = r#"[
      {
        "name": "BTC_USDT",
        "type": "direct",
        "quanto_multiplier": "0.0001",
        "order_price_round": "0.1",
        "order_size_min": 1
      },
      {
        "name": "ETH_USDT",
        "type": "direct",
        "quanto_multiplier": "0.01",
        "order_price_round": "0.01",
        "order_size_min": 1
      },
      {
        "name": "BTC_USD",
        "type": "inverse",
        "quanto_multiplier": "1",
        "order_price_round": "0.5",
        "order_size_min": 1
      }
    ]"#;

    #[test]
    fn invalid_listing_metadata_stays_out_of_mismatch_errors() {
        let mut rows: Vec<SpotCurrencyPair> = serde_json::from_str(SPOT_LISTING).unwrap();
        let market = MarketId {
            category: Category::Spot,
            symbol: rows[0].id.clone(),
        };
        rows[0].base = "<BTC>".into();
        let error = resolve_spot(&[market], &rows).unwrap_err();
        assert!(error.contains("Gate base"), "{error}");
        assert!(!error.contains("<BTC>"));
    }

    #[test]
    fn resolves_spot_and_perp_definitions() {
        let spot_listed: Vec<SpotCurrencyPair> = serde_json::from_str(SPOT_LISTING).unwrap();
        let spot_defs = resolve_spot(
            &[
                MarketId {
                    category: Category::Spot,
                    symbol: "BTC_USDT".into(),
                },
                MarketId {
                    category: Category::Spot,
                    symbol: "ETH_USDT".into(),
                },
            ],
            &spot_listed,
        )
        .unwrap();
        assert_eq!(spot_defs[0].instrument, "GATE.BTCUSDT");
        assert_eq!(spot_defs[0].tick_size, "0.1");
        assert_eq!(spot_defs[0].qty_step, "0.000001");
        assert_eq!(spot_defs[0].contract_value, None);
        assert_eq!(spot_defs[0].quantity_multiplier().unwrap(), 1.0);
        assert_eq!(spot_defs[0].min_size.as_deref(), Some("0.000001"));
        assert_eq!(spot_defs[0].min_notional.as_deref(), Some("3"));
        assert_eq!(spot_defs[1].instrument, "GATE.ETHUSDT");

        let perp_listed: Vec<FuturesContract> = serde_json::from_str(PERP_LISTING).unwrap();
        let perp_defs = resolve_perp(
            &[
                MarketId {
                    category: Category::Perp,
                    symbol: "BTC_USDT".into(),
                },
                MarketId {
                    category: Category::Perp,
                    symbol: "ETH_USDT".into(),
                },
            ],
            &perp_listed,
        )
        .unwrap();
        assert_eq!(perp_defs[0].instrument, "GATE.BTCUSDTP");
        assert_eq!(perp_defs[0].tick_size, "0.1");
        assert_eq!(perp_defs[0].qty_step, "1");
        assert_eq!(perp_defs[0].contract_value.as_deref(), Some("0.0001"));
        assert_eq!(perp_defs[0].quantity_multiplier().unwrap(), 0.0001);
        assert_eq!(perp_defs[0].min_size.as_deref(), Some("1"));
        assert_eq!(perp_defs[1].instrument, "GATE.ETHUSDTP");
        assert_eq!(perp_defs[1].quantity_multiplier().unwrap(), 0.01);
    }

    #[test]
    fn rejects_unlisted_inverse_and_malformed_markets() {
        let spot_listed: Vec<SpotCurrencyPair> = serde_json::from_str(SPOT_LISTING).unwrap();
        let perp_listed: Vec<FuturesContract> = serde_json::from_str(PERP_LISTING).unwrap();

        assert!(
            resolve_spot(
                &[MarketId {
                    category: Category::Spot,
                    symbol: "NOPE_USDT".into(),
                }],
                &spot_listed,
            )
            .is_err()
        );

        assert!(
            resolve_spot(
                &[MarketId {
                    category: Category::Spot,
                    symbol: "BTCUSDT".into(),
                }],
                &spot_listed,
            )
            .is_err()
        );

        assert!(
            resolve_perp(
                &[MarketId {
                    category: Category::Perp,
                    symbol: "BTC_USD".into(),
                }],
                &perp_listed,
            )
            .is_err()
        );

        assert!(
            resolve_perp(
                &[
                    MarketId {
                        category: Category::Perp,
                        symbol: "BTC_USDT".into(),
                    },
                    MarketId {
                        category: Category::Perp,
                        symbol: "BTC_USDT".into(),
                    }
                ],
                &perp_listed,
            )
            .is_err()
        );
    }

    #[test]
    fn sizes_in_contracts_distinguishes_spot_and_perp() {
        assert!(!sizes_in_contracts("BTCUSDT"));
        assert!(sizes_in_contracts("BTCUSDTP"));
        assert!(!sizes_in_contracts("ETHGBP"));
    }

    #[test]
    fn definition_round_trips_json() {
        let perp_listed: Vec<FuturesContract> = serde_json::from_str(PERP_LISTING).unwrap();
        let def = resolve_perp(
            &[MarketId {
                category: Category::Perp,
                symbol: "BTC_USDT".into(),
            }],
            &perp_listed,
        )
        .unwrap()
        .pop()
        .unwrap();
        let json = serde_json::to_string(&def).unwrap();
        let parsed: MarketDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, def);
    }
}
