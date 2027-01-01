//! Based (Atlas on LayerZero's Zero chain) market definitions, signing, units,
//! and live order entry.
//!
//! The Based API (`https://api.based.trade`) exposes a Binance USD-M Futures
//! compatible REST and WebSocket interface over Atlas. A host names the markets
//! it wants by category and Based symbol: `{"category": "perp", "symbol":
//! "BTCUSDT"}` for USD-M perpetuals (primary focus, live today) or `"spot"`
//! for spot markets once listed.
//!
//! The naming rule: a spot market is its symbol, a perpetual its symbol and
//! `P`: spot `BTCUSDT` is `BASED.BTCUSDT`, the perpetual `BASED.BTCUSDTP`.
//! A symbol must be uppercase ASCII letters and digits.

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
pub(crate) mod signing;
pub(crate) mod units;

pub use live::{BasedLiveConfig, connect_based_live_venue};

use crate::market_rest::{get_json, validate_symbol};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// The instrument ID prefix.
pub const VENUE: &str = "BASED";
/// Mainnet REST base URL (`docs.based.trade`).
pub const DEFAULT_MAINNET_REST_URL: &str = "https://api.based.trade";
/// Testnet REST base URL.
pub const DEFAULT_TESTNET_REST_URL: &str = "https://api-testnet.based.trade";
/// Mainnet WebSocket base URL (`/ws`, `/stream`, `/ws/<listenKey>`).
pub const DEFAULT_MAINNET_WS_URL: &str = "wss://api.based.trade";
/// Testnet WebSocket base URL.
pub const DEFAULT_TESTNET_WS_URL: &str = "wss://api-testnet.based.trade";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// A Based API deployment: mainnet is production.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BasedNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl BasedNetwork {
    pub fn rest_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_MAINNET_REST_URL,
            Self::Testnet => DEFAULT_TESTNET_REST_URL,
        }
    }

    pub fn ws_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_MAINNET_WS_URL,
            Self::Testnet => DEFAULT_TESTNET_WS_URL,
        }
    }

    /// Base URL for the User Data Stream (`/ws/<listenKey>`).
    pub fn user_stream_url(self) -> String {
        format!("{}/ws", self.ws_url())
    }
}

/// Which Based market a symbol names: perpetual (USD-M on Atlas) or spot.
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

/// A market as a host lists it: one entry of a Based recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub category: Category,
    /// As Based API spells it (Binance convention): `BTCUSDT`.
    pub symbol: String,
}

/// Everything needed to read one Based market's recording, as `exchangeInfo`
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `BASED.<symbol>` (spot) or `BASED.<symbol>P` (perpetual).
    pub instrument: String,
    /// The market's kind; with `symbol`, its native ID.
    pub category: Category,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// The `PRICE_FILTER` tick size, as Based writes it.
    pub tick_size: String,
    /// The `LOT_SIZE` step size, in base units.
    pub step_size: String,
    /// The `LOT_SIZE` minimum quantity, as Based writes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_qty: Option<String>,
    /// The `MIN_NOTIONAL` (perp) or `NOTIONAL` (spot) minimum quote value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_notional: Option<String>,
    /// Native Atlas symbol when reported by `exchangeInfo`, e.g. `BTCUSDT-PERP`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub atlas_symbol: Option<String>,
    /// Native Atlas market id when reported by `exchangeInfo`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub atlas_market_id: Option<u64>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(market: &MarketId) -> Result<String, String> {
    validate_symbol("Based symbol", &market.symbol)?;
    Ok(match market.category {
        Category::Spot => format!("{VENUE}.{}", market.symbol),
        Category::Perp => format!("{VENUE}.{}P", market.symbol),
    })
}

/// An `exchangeInfo` response, perpetual (`/fapi/v1`) or spot (`/api/v3`).
#[derive(Clone, Debug, Deserialize)]
pub struct ExchangeInfo {
    pub symbols: Vec<SymbolInfo>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolInfo {
    pub symbol: String,
    #[serde(default)]
    pub status: Option<String>,
    pub base_asset: String,
    pub quote_asset: String,
    /// Perpetuals only: `PERPETUAL`.
    #[serde(default)]
    pub contract_type: Option<String>,
    /// Perpetuals only: `USDT`.
    #[serde(default)]
    pub margin_asset: Option<String>,
    #[serde(default)]
    pub atlas_symbol: Option<String>,
    #[serde(default)]
    pub atlas_market_id: Option<u64>,
    #[serde(default)]
    pub filters: Vec<serde_json::Value>,
}

/// The definitions of `markets`, in order, from the spot and perpetual
/// `exchangeInfo` responses. Refuses a market the venue does not list, a
/// perpetual symbol that is not a quote-margined `PERPETUAL`, and duplicate
/// instrument names.
pub fn resolve(
    markets: &[MarketId],
    spot: &ExchangeInfo,
    perp: &ExchangeInfo,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Based markets");
    markets
        .iter()
        .map(|market| {
            let instrument = instrument_id(market)?;
            let listing = match market.category {
                Category::Spot => spot,
                Category::Perp => perp,
            };
            let info = listing
                .symbols
                .iter()
                .find(|info| info.symbol == market.symbol)
                .ok_or_else(|| {
                    format!(
                        "Based lists no {} symbol {}",
                        market.category.as_str(),
                        market.symbol
                    )
                })?;
            crate::asset_symbol::validate(VENUE, &info.base_asset)?;
            crate::asset_symbol::validate(VENUE, &info.quote_asset)?;
            if market.category == Category::Perp {
                if info.contract_type.as_deref() != Some("PERPETUAL") {
                    return Err(format!(
                        "Based perpetual {} is a {:?} contract, not a perpetual",
                        market.symbol, info.contract_type
                    ));
                }
                if info.margin_asset.as_deref() != Some(info.quote_asset.as_str()) {
                    return Err(format!(
                        "Based perpetual {} margin asset differs from its quote",
                        market.symbol
                    ));
                }
            }
            names.insert(&instrument, format!("{market:?}"))?;
            use crate::binance_compat::{Listing, trading_filters};
            let listing = match market.category {
                Category::Spot => Listing::BasedSpot,
                Category::Perp => Listing::Perp,
            };
            let filters = trading_filters("Based", &info.symbol, &info.filters, listing)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                category: market.category,
                symbol: market.symbol.clone(),
                base: info.base_asset.clone(),
                quote: info.quote_asset.clone(),
                tick_size: filters.tick_size,
                step_size: filters.step_size,
                min_qty: filters.min_qty,
                min_notional: filters.min_notional,
                atlas_symbol: info.atlas_symbol.clone(),
                atlas_market_id: info.atlas_market_id,
            })
        })
        .collect()
}

/// Look `markets` up on `exchangeInfo` at the spot and perpetual REST roots
/// and resolve them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    spot_rest_url: &str,
    perp_rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    for market in markets {
        instrument_id(market)?;
    }
    let has_category = |category| markets.iter().any(|market| market.category == category);
    let empty = ExchangeInfo {
        symbols: Vec::new(),
    };
    let spot = if has_category(Category::Spot) {
        let url = format!(
            "{}/api/v3/exchangeInfo",
            spot_rest_url.trim_end_matches('/')
        );
        get_json(http, "Based", &url).await?
    } else {
        empty.clone()
    };
    let perp = if has_category(Category::Perp) {
        let url = format!(
            "{}/fapi/v1/exchangeInfo",
            perp_rest_url.trim_end_matches('/')
        );
        get_json(http, "Based", &url).await?
    } else {
        empty
    };
    resolve(markets, &spot, &perp)
}

/// Balance-read configuration for a Based perpetual (`/fapi/v2/account`) or
/// spot (`/api/v3/account`) account. Intentionally omits `Debug` so
/// `api_secret` cannot be logged.
#[derive(Clone)]
pub struct BalanceConfig {
    pub rest_url: String,
    pub category: Category,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    pub api_key: String,
    pub api_secret: String,
}

/// Build the `exchangeInfo` URL for one Based symbol.
pub(crate) fn exchange_info_url(rest_url: &str, category: Category, symbol: &str) -> String {
    match category {
        Category::Spot => format!(
            "{}/api/v3/exchangeInfo?symbol={symbol}",
            rest_url.trim_end_matches('/')
        ),
        Category::Perp => format!("{}/fapi/v1/exchangeInfo", rest_url.trim_end_matches('/')),
    }
}

/// Resolve one symbol from `exchangeInfo` and verify its status is `TRADING`.
pub(crate) fn resolve_trading_symbol(
    info: &ExchangeInfo,
    category: Category,
    symbol: &str,
) -> Result<MarketDefinition, String> {
    let market = MarketId {
        category,
        symbol: symbol.to_owned(),
    };
    let empty = ExchangeInfo {
        symbols: Vec::new(),
    };
    let mut defs = match category {
        Category::Spot => resolve(&[market], info, &empty)?,
        Category::Perp => resolve(&[market], &empty, info)?,
    };
    if let Some(sym_info) = info.symbols.iter().find(|s| s.symbol == symbol)
        && let Some(status) = sym_info.status.as_deref()
        && status != "TRADING"
    {
        return Err(format!(
            "Based {} {} status is {status:?}, not TRADING",
            category.as_str(),
            symbol
        ));
    }
    Ok(defs.remove(0))
}

/// Fetch one Based market's definition synchronously from `exchangeInfo`.
pub fn fetch_definition_blocking(
    rest_url: &str,
    category: Category,
    symbol: &str,
) -> Result<MarketDefinition, String> {
    instrument_id(&MarketId {
        category,
        symbol: symbol.to_owned(),
    })?;
    let url = exchange_info_url(rest_url, category, symbol);
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| format!("Based HTTP client: {e}"))?;
    let info: ExchangeInfo = client
        .get(&url)
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|e| format!("Based exchangeInfo: {}", e.without_url()))?;
    resolve_trading_symbol(&info, category, symbol)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn perp_info() -> ExchangeInfo {
        serde_json::from_value(json!({
            "symbols": [
                {
                    "symbol": "BTCUSDT",
                    "contractType": "PERPETUAL",
                    "status": "TRADING",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "atlasSymbol": "BTCUSDT-PERP",
                    "atlasMarketId": 1,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "1"},
                        {"filterType": "LOT_SIZE", "minQty": "0.00001", "stepSize": "0.00001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "10"}
                    ]
                },
                {
                    "symbol": "ETHUSDT",
                    "contractType": "PERPETUAL",
                    "status": "TRADING",
                    "baseAsset": "ETH",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "atlasSymbol": "ETHUSDT-PERP",
                    "atlasMarketId": 2,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                        {"filterType": "LOT_SIZE", "minQty": "0.0001", "stepSize": "0.0001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "10"}
                    ]
                },
                {
                    "symbol": "HYPEUSDT",
                    "contractType": "PERPETUAL",
                    "status": "HALT",
                    "baseAsset": "HYPE",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.001"},
                        {"filterType": "LOT_SIZE", "minQty": "0.01", "stepSize": "0.01"},
                        {"filterType": "MIN_NOTIONAL", "notional": "10"}
                    ]
                }
            ]
        }))
        .unwrap()
    }

    fn spot_info() -> ExchangeInfo {
        serde_json::from_value(json!({
            "symbols": [
                {
                    "symbol": "BTCUSDT",
                    "status": "TRADING",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                        {"filterType": "LOT_SIZE", "minQty": "0.00001", "stepSize": "0.00001"},
                        {"filterType": "NOTIONAL", "minNotional": "10"}
                    ]
                }
            ]
        }))
        .unwrap()
    }

    #[test]
    fn naming_rule_pins_perp_and_spot_names() {
        assert_eq!(
            instrument_id(&MarketId {
                category: Category::Perp,
                symbol: "BTCUSDT".into(),
            })
            .unwrap(),
            "BASED.BTCUSDTP"
        );
        assert_eq!(
            instrument_id(&MarketId {
                category: Category::Perp,
                symbol: "XAUUSDT".into(),
            })
            .unwrap(),
            "BASED.XAUUSDTP"
        );
        assert_eq!(
            instrument_id(&MarketId {
                category: Category::Spot,
                symbol: "BTCUSDT".into(),
            })
            .unwrap(),
            "BASED.BTCUSDT"
        );
        assert!(
            instrument_id(&MarketId {
                category: Category::Perp,
                symbol: "BTCUSDT-PERP".into(),
            })
            .is_err()
        );
        assert!(
            instrument_id(&MarketId {
                category: Category::Perp,
                symbol: "btcusdt".into(),
            })
            .is_err()
        );
    }

    #[test]
    fn resolves_perp_and_spot_definitions_from_exchange_info() {
        let defs = resolve(
            &[
                MarketId {
                    category: Category::Perp,
                    symbol: "BTCUSDT".into(),
                },
                MarketId {
                    category: Category::Spot,
                    symbol: "BTCUSDT".into(),
                },
            ],
            &spot_info(),
            &perp_info(),
        )
        .unwrap();
        assert_eq!(defs.len(), 2);
        assert_eq!(defs[0].instrument, "BASED.BTCUSDTP");
        assert_eq!(defs[0].tick_size, "1");
        assert_eq!(defs[0].step_size, "0.00001");
        assert_eq!(defs[0].min_qty.as_deref(), Some("0.00001"));
        assert_eq!(defs[0].min_notional.as_deref(), Some("10"));
        assert_eq!(defs[0].atlas_symbol.as_deref(), Some("BTCUSDT-PERP"));
        assert_eq!(defs[0].atlas_market_id, Some(1));
        assert_eq!(defs[1].instrument, "BASED.BTCUSDT");
        assert_eq!(defs[1].min_notional.as_deref(), Some("10"));
    }

    #[test]
    fn refuses_halted_or_unknown_or_non_perp_markets() {
        let perp = perp_info();
        assert!(resolve_trading_symbol(&perp, Category::Perp, "HYPEUSDT").is_err());
        assert!(resolve_trading_symbol(&perp, Category::Perp, "UNKNOWNUSDT").is_err());

        let non_perp: ExchangeInfo = serde_json::from_value(json!({
            "symbols": [{
                "symbol": "BTCUSDT",
                "contractType": "CURRENT_QUARTER",
                "status": "TRADING",
                "baseAsset": "BTC",
                "quoteAsset": "USDT",
                "marginAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "1"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.00001"}
                ]
            }]
        }))
        .unwrap();
        assert!(resolve_trading_symbol(&non_perp, Category::Perp, "BTCUSDT").is_err());
    }

    #[test]
    fn network_urls_match_based_docs() {
        assert_eq!(BasedNetwork::Mainnet.rest_url(), "https://api.based.trade");
        assert_eq!(BasedNetwork::Mainnet.ws_url(), "wss://api.based.trade");
        assert_eq!(
            BasedNetwork::Mainnet.user_stream_url(),
            "wss://api.based.trade/ws"
        );
        assert_eq!(
            BasedNetwork::Testnet.rest_url(),
            "https://api-testnet.based.trade"
        );
        assert_eq!(
            BasedNetwork::Testnet.ws_url(),
            "wss://api-testnet.based.trade"
        );
    }
}
