//! KuCoin market definitions: what a spot currency pair or linear perpetual
//! contract is, looked up from the UTA v1 REST instrument endpoint, and the
//! instrument ID every installation gives it.
//!
//! A host names the markets it wants by category and KuCoin native symbol:
//! `{"category": "spot", "symbol": "BTC-USDT"}` for spot, or
//! `{"category": "perp", "symbol": "XBTUSDTM"}` for a linear perpetual.
//!
//! The naming rule:
//! - Spot: `BASE-QUOTE` becomes `KUCOIN.<BASE><QUOTE>` (for example `BTC-USDT`
//!   -> `KUCOIN.BTCUSDT`).
//! - Linear perpetual: `KUCOIN.<BASE><QUOTE>P`, mapping KuCoin's legacy `XBT`
//!   base currency spelling to `BTC` (for example `XBTUSDTM` ->
//!   `KUCOIN.BTCUSDTP`, `XBTUSDCM` -> `KUCOIN.BTCUSDCP`, `ETHUSDTM` ->
//!   `KUCOIN.ETHUSDTP`). Only exact `baseCurrency == "XBT"` maps to `"BTC"`;
//!   tokens such as `AIXBT` keep their spelling.
//!
//! Both base and quote must be uppercase ASCII letters and digits. Inverse
//! contracts (`isInverse: true`) and dated delivery contracts
//! (`contractType != "0"`) are refused.
//!
//! Perpetual sizes are in contracts, each worth [`MarketDefinition::contract_value`]
//! (`unitSize`) of the base asset, so their quantity multiplier is that value.
//! Spot sizes are in the base asset.

use crate::market_rest::{
    DistinctNames, get_json, normalize_optional_positive, parse_positive_decimal, validate_symbol,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "KUCOIN";
pub const DEFAULT_REST_URL: &str = "https://api.kucoin.com";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// KuCoin market category: spot or linear perpetual.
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

    pub fn uta_trade_type(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Perp => "FUTURES",
        }
    }
}

/// Whether the KuCoin instrument `symbol` (the part of the instrument ID after
/// the dot) sizes in contracts: a perpetual's does, and the naming rule ends a
/// perpetual's symbol, and only a perpetual's, with `P`.
pub fn sizes_in_contracts(symbol: &str) -> bool {
    monte_core::is_perp_symbol(symbol)
}

/// Canonicalize a KuCoin base currency (`XBT` -> `BTC`).
pub fn canonical_base(base: &str) -> &str {
    if base == "XBT" { "BTC" } else { base }
}

/// A market as a host lists it: one entry of a KuCoin recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub category: Category,
    /// Native KuCoin symbol: `BTC-USDT` on spot, `XBTUSDTM` on linear perp.
    pub symbol: String,
}

/// Everything needed to read one KuCoin market's recording, as the UTA REST API
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `KUCOIN.<BASE><QUOTE>` (spot) or `KUCOIN.<BASE><QUOTE>P` (perp).
    pub instrument: String,
    pub category: Category,
    /// Native KuCoin symbol, e.g. `BTC-USDT` or `XBTUSDTM`.
    pub symbol: String,
    /// Canonical base currency (`BTC` for `XBT`).
    pub base: String,
    pub quote: String,
    /// Price tick size as a decimal string (`tickSize`).
    pub tick_size: String,
    /// Order size step (`baseOrderStep` on spot, `lotSize` contracts on perp).
    pub qty_step: String,
    /// A perpetual's `unitSize`: base units per contract. `None` on spot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_value: Option<String>,
    /// Minimum order size (`minBaseOrderSize` on spot, `lotSize` on perp) when
    /// reported by the venue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_size: Option<String>,
    /// Minimum quote notional (`minQuoteOrderSize` / `minFunds` on spot) when
    /// reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_notional: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// What one unit of a recorded size is in the base: the contract value
    /// (`unitSize`) for a perpetual, 1 for spot.
    pub fn quantity_multiplier(&self) -> Result<f64, String> {
        let Some(value) = &self.contract_value else {
            return Ok(1.0);
        };
        parse_positive_decimal(value).ok_or_else(|| {
            format!(
                "KuCoin {} has invalid contract value {value:?}",
                self.symbol
            )
        })
    }
}

/// Split a KuCoin spot `BASE-QUOTE` symbol into `(base, quote)`.
pub fn split_spot_pair(symbol: &str) -> Result<(&str, &str), String> {
    let Some((base, quote)) = symbol.split_once('-') else {
        return Err(format!("KuCoin spot symbol {symbol:?} must be BASE-QUOTE"));
    };
    validate_symbol("KuCoin base", base)?;
    validate_symbol("KuCoin quote", quote)?;
    Ok((base, quote))
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(category: Category, base: &str, quote: &str) -> Result<String, String> {
    let base = match category {
        Category::Spot => base,
        Category::Perp => canonical_base(base),
    };
    validate_symbol("KuCoin base", base)?;
    validate_symbol("KuCoin quote", quote)?;
    Ok(match category {
        Category::Spot => format!("{VENUE}.{base}{quote}"),
        Category::Perp => format!("{VENUE}.{base}{quote}P"),
    })
}

/// Envelope returned by `GET /api/ua/v1/market/instrument`.
#[derive(Clone, Debug, Deserialize)]
struct UtaResponse<T> {
    code: String,
    #[serde(default)]
    msg: Option<String>,
    data: Option<UtaInstrumentList<T>>,
}

#[derive(Clone, Debug, Deserialize)]
struct UtaInstrumentList<T> {
    list: Vec<T>,
}

/// One entry from `GET /api/ua/v1/market/instrument?tradeType=SPOT`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotInstrument {
    pub symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub tick_size: String,
    pub base_order_step: String,
    #[serde(default)]
    pub min_base_order_size: Option<String>,
    #[serde(default)]
    pub min_quote_order_size: Option<String>,
    #[serde(default)]
    pub min_funds: Option<String>,
}

/// One entry from `GET /api/ua/v1/market/instrument?tradeType=FUTURES`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FuturesInstrument {
    pub symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub settlement_currency: String,
    /// `"0"` for perpetuals, `"1"` for dated delivery contracts.
    pub contract_type: String,
    pub is_inverse: bool,
    pub tick_size: String,
    pub lot_size: String,
    /// Base units per contract (e.g. `"0.001"` for `XBTUSDTM`).
    pub unit_size: String,
}

/// Resolve spot markets from a `GET /api/ua/v1/market/instrument?tradeType=SPOT`
/// listing.
pub fn resolve_spot(
    markets: &[MarketId],
    listed: &[SpotInstrument],
) -> Result<Vec<MarketDefinition>, String> {
    let by_symbol: BTreeMap<&str, &SpotInstrument> = listed
        .iter()
        .map(|item| (item.symbol.as_str(), item))
        .collect();
    let mut names = DistinctNames::new("KuCoin spot");
    let mut definitions = Vec::with_capacity(markets.len());
    for market in markets {
        if market.category != Category::Spot {
            return Err(format!(
                "expected KuCoin spot market, got {:?} {}",
                market.category, market.symbol
            ));
        }
        let (expected_base, expected_quote) = split_spot_pair(&market.symbol)?;
        let Some(info) = by_symbol.get(market.symbol.as_str()) else {
            return Err(format!("KuCoin spot does not list {}", market.symbol));
        };
        let instrument = instrument_id(Category::Spot, &info.base_currency, &info.quote_currency)?;
        if info.base_currency != expected_base || info.quote_currency != expected_quote {
            return Err(format!(
                "KuCoin spot {} lists base/quote {}/{}, expected {expected_base}/{expected_quote}",
                market.symbol, info.base_currency, info.quote_currency
            ));
        }
        if parse_positive_decimal(&info.tick_size).is_none() {
            return Err(format!(
                "KuCoin spot {} has invalid tickSize {:?}",
                market.symbol, info.tick_size
            ));
        }
        if parse_positive_decimal(&info.base_order_step).is_none() {
            return Err(format!(
                "KuCoin spot {} has invalid baseOrderStep {:?}",
                market.symbol, info.base_order_step
            ));
        }
        let base = info.base_currency.clone();
        names.insert(&instrument, &market.symbol)?;
        let min_notional = normalize_optional_positive(info.min_quote_order_size.as_deref())
            .or_else(|| normalize_optional_positive(info.min_funds.as_deref()));
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            category: Category::Spot,
            symbol: info.symbol.clone(),
            base,
            quote: info.quote_currency.clone(),
            tick_size: info.tick_size.trim().to_string(),
            qty_step: info.base_order_step.trim().to_string(),
            contract_value: None,
            min_size: normalize_optional_positive(info.min_base_order_size.as_deref()),
            min_notional,
        });
    }
    Ok(definitions)
}

/// Resolve linear perpetual contracts from a
/// `GET /api/ua/v1/market/instrument?tradeType=FUTURES` listing.
pub fn resolve_perp(
    markets: &[MarketId],
    listed: &[FuturesInstrument],
) -> Result<Vec<MarketDefinition>, String> {
    let by_symbol: BTreeMap<&str, &FuturesInstrument> = listed
        .iter()
        .map(|item| (item.symbol.as_str(), item))
        .collect();
    let mut names = DistinctNames::new("KuCoin perp");
    let mut definitions = Vec::with_capacity(markets.len());
    for market in markets {
        if market.category != Category::Perp {
            return Err(format!(
                "expected KuCoin perp market, got {:?} {}",
                market.category, market.symbol
            ));
        }
        let Some(info) = by_symbol.get(market.symbol.as_str()) else {
            return Err(format!("KuCoin futures does not list {}", market.symbol));
        };
        if info.is_inverse {
            return Err(format!(
                "KuCoin perp {} is an inverse contract; only linear perpetuals are supported",
                market.symbol
            ));
        }
        if info.contract_type != "0" {
            return Err(format!(
                "KuCoin perp {} has contractType {:?}; only perpetuals (contractType \"0\") are supported",
                market.symbol, info.contract_type
            ));
        }
        if info.settlement_currency != info.quote_currency {
            return Err(format!(
                "KuCoin perp {} settlement currency differs from its quote",
                market.symbol
            ));
        }
        if parse_positive_decimal(&info.unit_size).is_none() {
            return Err(format!(
                "KuCoin perp {} has invalid unitSize {:?}",
                market.symbol, info.unit_size
            ));
        }
        if parse_positive_decimal(&info.tick_size).is_none() {
            return Err(format!(
                "KuCoin perp {} has invalid tickSize {:?}",
                market.symbol, info.tick_size
            ));
        }
        if parse_positive_decimal(&info.lot_size).is_none() {
            return Err(format!(
                "KuCoin perp {} has invalid lotSize {:?}",
                market.symbol, info.lot_size
            ));
        }
        let base = canonical_base(&info.base_currency).to_string();
        let instrument = instrument_id(Category::Perp, &base, &info.quote_currency)?;
        names.insert(&instrument, &market.symbol)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            category: Category::Perp,
            symbol: info.symbol.clone(),
            base,
            quote: info.quote_currency.clone(),
            tick_size: info.tick_size.trim().to_string(),
            qty_step: info.lot_size.trim().to_string(),
            contract_value: Some(info.unit_size.trim().to_string()),
            min_size: normalize_optional_positive(Some(info.lot_size.as_str())),
            min_notional: None,
        });
    }
    Ok(definitions)
}

async fn fetch_instrument_list<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    label: &str,
    url: &str,
) -> Result<Vec<T>, String> {
    let response: UtaResponse<T> = get_json(client, label, url).await?;
    if response.code != "200000" {
        let msg = response.msg.as_deref().unwrap_or("unknown error");
        return Err(format!("{label} returned code {}: {msg}", response.code));
    }
    response
        .data
        .map(|d| d.list)
        .ok_or_else(|| format!("{label} response missing data.list"))
}

/// Fetch KuCoin's spot and/or futures UTA instrument listings as needed and
/// resolve every market in `markets`, preserving order.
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
        let listed: Vec<SpotInstrument> = fetch_instrument_list(
            client,
            "KuCoin spot",
            &format!("{base}/api/ua/v1/market/instrument?tradeType=SPOT"),
        )
        .await?;
        resolve_spot(&spot_ids, &listed)?
    };
    let mut perp_defs = if perp_ids.is_empty() {
        Vec::new()
    } else {
        let listed: Vec<FuturesInstrument> = fetch_instrument_list(
            client,
            "KuCoin futures",
            &format!("{base}/api/ua/v1/market/instrument?tradeType=FUTURES"),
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
        "symbol": "BTC-USDT",
        "baseCurrency": "BTC",
        "quoteCurrency": "USDT",
        "tickSize": "0.1",
        "baseOrderStep": "0.00000001",
        "minBaseOrderSize": "0.00001",
        "minQuoteOrderSize": "0.1",
        "minFunds": "0.1"
      },
      {
        "symbol": "ETH-USDT",
        "baseCurrency": "ETH",
        "quoteCurrency": "USDT",
        "tickSize": "0.01",
        "baseOrderStep": "0.000001",
        "minBaseOrderSize": "0.0001",
        "minQuoteOrderSize": "0.1"
      }
    ]"#;

    const PERP_LISTING: &str = r#"[
      {
        "symbol": "XBTUSDTM",
        "baseCurrency": "XBT",
        "quoteCurrency": "USDT",
        "settlementCurrency": "USDT",
        "contractType": "0",
        "isInverse": false,
        "tickSize": "0.1",
        "lotSize": "1",
        "unitSize": "0.001"
      },
      {
        "symbol": "XBTUSDCM",
        "baseCurrency": "XBT",
        "quoteCurrency": "USDC",
        "settlementCurrency": "USDC",
        "contractType": "0",
        "isInverse": false,
        "tickSize": "0.1",
        "lotSize": "1",
        "unitSize": "0.00010"
      },
      {
        "symbol": "ETHUSDTM",
        "baseCurrency": "ETH",
        "quoteCurrency": "USDT",
        "settlementCurrency": "USDT",
        "contractType": "0",
        "isInverse": false,
        "tickSize": "0.01",
        "lotSize": "1",
        "unitSize": "0.01"
      },
      {
        "symbol": "AIXBTUSDTM",
        "baseCurrency": "AIXBT",
        "quoteCurrency": "USDT",
        "settlementCurrency": "USDT",
        "contractType": "0",
        "isInverse": false,
        "tickSize": "0.00001",
        "lotSize": "1",
        "unitSize": "10.0"
      },
      {
        "symbol": "XBTUSDM",
        "baseCurrency": "XBT",
        "quoteCurrency": "USD",
        "settlementCurrency": "XBT",
        "contractType": "0",
        "isInverse": true,
        "tickSize": "1.0",
        "lotSize": "1",
        "unitSize": "1.0"
      },
      {
        "symbol": "XBTMZ26",
        "baseCurrency": "XBT",
        "quoteCurrency": "USD",
        "settlementCurrency": "XBT",
        "contractType": "1",
        "isInverse": false,
        "tickSize": "1.0",
        "lotSize": "1",
        "unitSize": "1.0"
      }
    ]"#;

    #[test]
    fn invalid_listing_metadata_stays_out_of_mismatch_errors() {
        let mut rows: Vec<SpotInstrument> = serde_json::from_str(SPOT_LISTING).unwrap();
        let market = MarketId {
            category: Category::Spot,
            symbol: rows[0].symbol.clone(),
        };
        rows[0].base_currency = "<BTC>".into();
        let error = resolve_spot(&[market], &rows).unwrap_err();
        assert!(error.contains("KuCoin base"), "{error}");
        assert!(!error.contains("<BTC>"));
    }

    #[test]
    fn resolves_spot_and_perp_definitions() {
        let spot_listed: Vec<SpotInstrument> = serde_json::from_str(SPOT_LISTING).unwrap();
        let spot_defs = resolve_spot(
            &[
                MarketId {
                    category: Category::Spot,
                    symbol: "BTC-USDT".into(),
                },
                MarketId {
                    category: Category::Spot,
                    symbol: "ETH-USDT".into(),
                },
            ],
            &spot_listed,
        )
        .unwrap();
        assert_eq!(spot_defs.len(), 2);
        assert_eq!(spot_defs[0].instrument, "KUCOIN.BTCUSDT");
        assert_eq!(spot_defs[0].tick_size, "0.1");
        assert_eq!(spot_defs[0].qty_step, "0.00000001");
        assert_eq!(spot_defs[0].contract_value, None);
        assert_eq!(spot_defs[0].quantity_multiplier().unwrap(), 1.0);
        assert_eq!(spot_defs[0].min_size.as_deref(), Some("0.00001"));
        assert_eq!(spot_defs[0].min_notional.as_deref(), Some("0.1"));
        assert_eq!(spot_defs[1].instrument, "KUCOIN.ETHUSDT");

        let perp_listed: Vec<FuturesInstrument> = serde_json::from_str(PERP_LISTING).unwrap();
        let perp_defs = resolve_perp(
            &[
                MarketId {
                    category: Category::Perp,
                    symbol: "XBTUSDTM".into(),
                },
                MarketId {
                    category: Category::Perp,
                    symbol: "XBTUSDCM".into(),
                },
                MarketId {
                    category: Category::Perp,
                    symbol: "ETHUSDTM".into(),
                },
                MarketId {
                    category: Category::Perp,
                    symbol: "AIXBTUSDTM".into(),
                },
            ],
            &perp_listed,
        )
        .unwrap();
        assert_eq!(perp_defs[0].instrument, "KUCOIN.BTCUSDTP");
        assert_eq!(perp_defs[0].base, "BTC");
        assert_eq!(perp_defs[0].contract_value.as_deref(), Some("0.001"));
        assert_eq!(perp_defs[0].quantity_multiplier().unwrap(), 0.001);
        assert_eq!(perp_defs[1].instrument, "KUCOIN.BTCUSDCP");
        assert_eq!(perp_defs[2].instrument, "KUCOIN.ETHUSDTP");
        assert_eq!(perp_defs[3].instrument, "KUCOIN.AIXBTUSDTP");
        assert_eq!(perp_defs[3].base, "AIXBT");
    }

    #[test]
    fn pins_canonical_names() {
        for (cat, base, quote, expected) in [
            (Category::Spot, "BTC", "USDT", "KUCOIN.BTCUSDT"),
            (Category::Spot, "ETH", "USDT", "KUCOIN.ETHUSDT"),
            (Category::Spot, "SOL", "USDT", "KUCOIN.SOLUSDT"),
            (Category::Spot, "XBT", "USDT", "KUCOIN.XBTUSDT"),
            (Category::Perp, "XBT", "USDT", "KUCOIN.BTCUSDTP"),
            (Category::Perp, "XBT", "USDC", "KUCOIN.BTCUSDCP"),
            (Category::Perp, "ETH", "USDT", "KUCOIN.ETHUSDTP"),
            (Category::Perp, "AIXBT", "USDT", "KUCOIN.AIXBTUSDTP"),
        ] {
            assert_eq!(instrument_id(cat, base, quote).unwrap(), expected);
        }
    }

    #[test]
    fn refuses_inverse_delivery_and_unlisted_markets() {
        let perp_listed: Vec<FuturesInstrument> = serde_json::from_str(PERP_LISTING).unwrap();
        let err = resolve_perp(
            &[MarketId {
                category: Category::Perp,
                symbol: "XBTUSDM".into(),
            }],
            &perp_listed,
        )
        .unwrap_err();
        assert!(err.contains("inverse"), "{err}");

        let err = resolve_perp(
            &[MarketId {
                category: Category::Perp,
                symbol: "XBTMZ26".into(),
            }],
            &perp_listed,
        )
        .unwrap_err();
        assert!(err.contains("contractType"), "{err}");

        let err = resolve_perp(
            &[MarketId {
                category: Category::Perp,
                symbol: "NOPEUSDTM".into(),
            }],
            &perp_listed,
        )
        .unwrap_err();
        assert!(err.contains("does not list"), "{err}");
    }

    #[test]
    fn refuses_duplicate_and_malformed_spot_pairs() {
        let spot_listed: Vec<SpotInstrument> = serde_json::from_str(SPOT_LISTING).unwrap();
        let err = resolve_spot(
            &[
                MarketId {
                    category: Category::Spot,
                    symbol: "BTC-USDT".into(),
                },
                MarketId {
                    category: Category::Spot,
                    symbol: "BTC-USDT".into(),
                },
            ],
            &spot_listed,
        )
        .unwrap_err();
        assert!(err.contains("would both be"), "{err}");

        let err = resolve_spot(
            &[MarketId {
                category: Category::Spot,
                symbol: "BTCUSDT".into(),
            }],
            &spot_listed,
        )
        .unwrap_err();
        assert!(err.contains("BASE-QUOTE"), "{err}");
    }

    #[test]
    fn sizes_in_contracts_matches_perp_suffix() {
        assert!(!sizes_in_contracts("BTCUSDT"));
        assert!(sizes_in_contracts("BTCUSDTP"));
        assert!(sizes_in_contracts("BTCUSDCP"));
        assert!(!sizes_in_contracts("BTCGBP"));
    }
}
