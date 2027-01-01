//! Binance market definitions and live order entry (Spot and USD-M perpetuals).
//!
//! A host names the markets it wants by category and Binance symbol:
//! `{"category": "spot", "symbol": "BTCUSDT"}`, or `"perp"` for the USD-M
//! perpetual. The symbol alone does not name a market, since spot and USD-M
//! list the same symbols.
//!
//! The naming rule: a spot market is its symbol, a perpetual its symbol and
//! `P`: spot `BTCUSDT` is `BINANCE.BTCUSDT`, the perpetual `BINANCE.BTCUSDTP`.
//! A symbol must be uppercase ASCII letters and digits. The rule has no
//! exceptions; a test pins every market already recorded.
//!
//! Order entry lives in the submodules: `live` runs the session on a worker
//! thread, `orders` holds the pure order state machine, `units` enforces
//! Binance price/lot/notional filters, and `signing` signs REST and WebSocket
//! API requests (HMAC-SHA256 or Ed25519).

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
pub(crate) mod signing;
pub(crate) mod units;

pub use live::{BinanceLiveConfig, connect_binance_live_venue};

use crate::market_rest::{get_json, validate_symbol};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// The instrument ID prefix.
pub const VENUE: &str = "BINANCE";
pub const DEFAULT_SPOT_REST_URL: &str = "https://api.binance.com";
pub const DEFAULT_USDM_REST_URL: &str = "https://fapi.binance.com";
pub const DEFAULT_SPOT_WS_API_URL: &str = "wss://ws-api.binance.com:443/ws-api/v3";
pub const DEFAULT_USDM_WS_API_URL: &str = "wss://ws-fapi.binance.com/ws-fapi/v1";
pub const DEFAULT_USDM_USER_STREAM_URL: &str = "wss://fstream.binance.com/private/ws";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 2;

/// A Binance deployment: mainnet is production.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BinanceNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl BinanceNetwork {
    pub fn spot_rest_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_SPOT_REST_URL,
            Self::Testnet => "https://testnet.binance.vision",
        }
    }

    pub fn spot_ws_api_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_SPOT_WS_API_URL,
            Self::Testnet => "wss://ws-api.testnet.binance.vision/ws-api/v3",
        }
    }

    pub fn usdm_rest_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_USDM_REST_URL,
            Self::Testnet => "https://testnet.binancefuture.com",
        }
    }

    pub fn usdm_ws_api_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_USDM_WS_API_URL,
            Self::Testnet => "wss://testnet.binancefuture.com/ws-fapi/v1",
        }
    }

    pub fn usdm_user_stream_url(self) -> &'static str {
        match self {
            Self::Mainnet => DEFAULT_USDM_USER_STREAM_URL,
            Self::Testnet => "wss://fstream.binancefuture.com/private/ws",
        }
    }

    pub fn rest_url(self, category: Category) -> &'static str {
        match category {
            Category::Spot => self.spot_rest_url(),
            Category::Perp => self.usdm_rest_url(),
        }
    }

    pub fn ws_api_url(self, category: Category) -> &'static str {
        match category {
            Category::Spot => self.spot_ws_api_url(),
            Category::Perp => self.usdm_ws_api_url(),
        }
    }
}

/// Which Binance market a symbol names: spot, or the USD-M perpetual.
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

/// A market as a host lists it: one entry of a Binance recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub category: Category,
    /// As Binance spells it: `BTCUSDT`.
    pub symbol: String,
}

/// Everything needed to read one Binance market's recording, as
/// `exchangeInfo` described it when the market was resolved. Recorders write
/// it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `BINANCE.<symbol>`.
    pub instrument: String,
    /// The market's kind; with `symbol`, its native ID.
    pub category: Category,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// The `PRICE_FILTER` tick size, as Binance writes it.
    pub tick_size: String,
    /// The `LOT_SIZE` step size, in base units on spot and USD-M alike.
    pub step_size: String,
    /// The `LOT_SIZE` minimum quantity, as Binance writes it. Absent from
    /// definitions before schema 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_qty: Option<String>,
    /// The `NOTIONAL` (spot) or `MIN_NOTIONAL` (USD-M) minimum quote value,
    /// as Binance writes it. Absent from definitions before schema 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_notional: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(market: &MarketId) -> Result<String, String> {
    validate_symbol("Binance symbol", &market.symbol)?;
    Ok(match market.category {
        Category::Spot => format!("{VENUE}.{}", market.symbol),
        Category::Perp => format!("{VENUE}.{}P", market.symbol),
    })
}

/// An `exchangeInfo` response, spot (`/api/v3`) or USD-M (`/fapi/v1`).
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
    /// USD-M only: `PERPETUAL` (`TRADIFI_PERPETUAL` for a perpetual on a
    /// traditional asset such as a US equity), or a delivery contract's
    /// quarter.
    #[serde(default)]
    pub contract_type: Option<String>,
    /// USD-M only.
    #[serde(default)]
    pub margin_asset: Option<String>,
    #[serde(default)]
    pub filters: Vec<serde_json::Value>,
}

/// The definitions of `markets`, in order, from the spot and USD-M
/// `exchangeInfo` responses. Refuses a market the venue does not list, a
/// USD-M symbol that is not a perpetual, and two markets given one name.
pub fn resolve(
    markets: &[MarketId],
    spot: &ExchangeInfo,
    perp: &ExchangeInfo,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Binance markets");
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
                        "Binance lists no {} symbol {}",
                        market.category.as_str(),
                        market.symbol
                    )
                })?;
            crate::asset_symbol::validate(VENUE, &info.base_asset)?;
            crate::asset_symbol::validate(VENUE, &info.quote_asset)?;
            if market.category == Category::Perp {
                // A perpetual on a traditional asset, such as a US equity, is
                // listed as `TRADIFI_PERPETUAL`. It margins, settles, and
                // streams like any other USD-M perpetual.
                if !matches!(
                    info.contract_type.as_deref(),
                    Some("PERPETUAL" | "TRADIFI_PERPETUAL")
                ) {
                    return Err(format!(
                        "Binance USD-M {} is a {:?} contract, not a perpetual",
                        market.symbol, info.contract_type
                    ));
                }
                if info.margin_asset.as_deref() != Some(info.quote_asset.as_str()) {
                    return Err(format!(
                        "Binance USD-M {} margin asset differs from its quote",
                        market.symbol
                    ));
                }
            }
            names.insert(&instrument, format!("{market:?}"))?;
            use crate::binance_compat::{Listing, trading_filters};
            let listing = match market.category {
                Category::Spot => Listing::Spot,
                Category::Perp => Listing::Perp,
            };
            let filters = trading_filters("Binance", &info.symbol, &info.filters, listing)?;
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
            })
        })
        .collect()
}

/// Look `markets` up on `exchangeInfo` at the spot and USD-M REST roots and
/// resolve them. Spot asks for just the listed symbols; USD-M serves only its
/// whole listing.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    spot_rest_url: &str,
    usdm_rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    for market in markets {
        instrument_id(market)?;
    }
    let symbols = |category| {
        markets
            .iter()
            .filter(move |market| market.category == category)
            .map(|market| market.symbol.as_str())
            .collect::<Vec<_>>()
    };
    let empty = ExchangeInfo {
        symbols: Vec::new(),
    };
    let spot_symbols = symbols(Category::Spot);
    let spot = if spot_symbols.is_empty() {
        empty.clone()
    } else {
        let list = spot_symbols
            .iter()
            .map(|symbol| format!("%22{symbol}%22"))
            .collect::<Vec<_>>()
            .join("%2C");
        let url = format!(
            "{}/api/v3/exchangeInfo?symbols=%5B{list}%5D",
            spot_rest_url.trim_end_matches('/')
        );
        get_json(http, "Binance", &url).await?
    };
    let perp = if symbols(Category::Perp).is_empty() {
        empty
    } else {
        let url = format!(
            "{}/fapi/v1/exchangeInfo",
            usdm_rest_url.trim_end_matches('/')
        );
        get_json(http, "Binance", &url).await?
    };
    resolve(markets, &spot, &perp)
}

/// Build the `exchangeInfo` URL for one Binance symbol.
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
            "Binance {} {} status is {status:?}, not TRADING",
            category.as_str(),
            symbol
        ));
    }
    Ok(defs.remove(0))
}

/// Parse total (`free + locked`) balance for `asset` from a Spot `/api/v3/account` JSON response.
pub(crate) fn parse_spot_asset_total(
    account: &serde_json::Value,
    asset: &str,
) -> Result<f64, String> {
    let balances = account["balances"]
        .as_array()
        .ok_or_else(|| "Binance spot balances missing".to_owned())?;
    let Some(entry) = balances.iter().find(|b| b["asset"].as_str() == Some(asset)) else {
        return Ok(0.0);
    };
    let free: f64 = entry["free"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .filter(|v: &f64| v.is_finite())
        .ok_or_else(|| format!("Binance spot {asset} free balance invalid"))?;
    let locked: f64 = entry["locked"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .filter(|v: &f64| v.is_finite())
        .ok_or_else(|| format!("Binance spot {asset} locked balance invalid"))?;
    Ok(free + locked)
}

/// Parse `positionAmt` (`positionSide == "BOTH"`) for `symbol` from a USD-M `/fapi/v2/account` JSON response.
pub(crate) fn parse_perp_position_amt<'a>(
    account: &'a serde_json::Value,
    symbol: &str,
) -> Result<&'a str, String> {
    let positions = account["positions"]
        .as_array()
        .ok_or_else(|| "Binance USD-M positions missing".to_owned())?;
    let position = positions
        .iter()
        .find(|p| {
            p["symbol"].as_str() == Some(symbol)
                && p["positionSide"].as_str().unwrap_or("BOTH") == "BOTH"
        })
        .and_then(|p| p["positionAmt"].as_str())
        .unwrap_or("0");
    if !position.parse::<f64>().is_ok_and(f64::is_finite) {
        return Err("Binance USD-M positionAmt invalid".to_owned());
    }
    Ok(position)
}

/// Fetch one Binance market's definition synchronously from `exchangeInfo`.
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
        .map_err(|e| format!("Binance HTTP client: {e}"))?;
    let info: ExchangeInfo = client
        .get(&url)
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|e| format!("Binance exchangeInfo: {}", e.without_url()))?;
    resolve_trading_symbol(&info, category, symbol)
}

/// Read the Spot account's numeric `uid` from `GET /api/v3/account` so startup
/// can lock the account itself in addition to the API key (preventing two
/// different API keys on the same Spot account from running concurrently).
/// Returns `Ok(None)` if the response omits `uid`.
pub fn fetch_spot_account_uid(
    rest_url: &str,
    api_key: &str,
    api_secret: &str,
) -> Result<Option<u64>, String> {
    let signer = signing::BinanceSigner::new(api_key.to_owned(), api_secret.to_owned())?;
    let now_ms = crate::worker::now_timestamp_ns() / 1_000_000;
    let query = signer.signed_query(&[], now_ms);
    let url = format!("{}/api/v3/account?{query}", rest_url.trim_end_matches('/'));
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| format!("Binance HTTP client: {e}"))?;
    let body: serde_json::Value = client
        .get(&url)
        .header("X-MBX-APIKEY", signer.api_key())
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|e| format!("Binance /api/v3/account: {}", e.without_url()))?;
    Ok(body["uid"].as_u64())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Live `exchangeInfo` responses (2026-11-20), trimmed to the recorded
    /// symbols and the fields resolution reads. Spot lists no `MONUSDT` or
    /// `HYPEUSDT`.
    fn spot() -> ExchangeInfo {
        serde_json::from_str(include_str!("../testdata/binance_spot_exchange_info.json")).unwrap()
    }

    fn perp() -> ExchangeInfo {
        serde_json::from_str(include_str!("../testdata/binance_usdm_exchange_info.json")).unwrap()
    }

    fn market(category: Category, symbol: &str) -> MarketId {
        MarketId {
            category,
            symbol: symbol.to_owned(),
        }
    }

    /// Each market recorded before definitions were resolved, and the name
    /// its segments carry.
    const RECORDED: &[(Category, &str, &str)] = &[
        (Category::Spot, "BTCUSDT", "BINANCE.BTCUSDT"),
        (Category::Spot, "ETHUSDT", "BINANCE.ETHUSDT"),
        (Category::Spot, "SOLUSDT", "BINANCE.SOLUSDT"),
        (Category::Spot, "USDCUSDT", "BINANCE.USDCUSDT"),
        (Category::Spot, "XAUTUSDT", "BINANCE.XAUTUSDT"),
        (Category::Perp, "BTCUSDT", "BINANCE.BTCUSDTP"),
        (Category::Perp, "ETHUSDT", "BINANCE.ETHUSDTP"),
        (Category::Perp, "HYPEUSDT", "BINANCE.HYPEUSDTP"),
        (Category::Perp, "MONUSDT", "BINANCE.MONUSDTP"),
        (Category::Perp, "SOLUSDT", "BINANCE.SOLUSDTP"),
        (Category::Perp, "XAUTUSDT", "BINANCE.XAUTUSDTP"),
    ];

    /// Every market recorded before definitions were resolved keeps the name
    /// its segments carry.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let markets: Vec<MarketId> = RECORDED
            .iter()
            .map(|(category, symbol, _)| market(*category, symbol))
            .collect();
        let instruments: Vec<String> = resolve(&markets, &spot(), &perp())
            .unwrap()
            .into_iter()
            .map(|definition| definition.instrument)
            .collect();
        let expected: Vec<String> = RECORDED
            .iter()
            .map(|(_, _, instrument)| (*instrument).to_owned())
            .collect();
        assert_eq!(instruments, expected);
    }

    #[test]
    fn a_valid_market_symbol_does_not_exempt_its_assets_from_validation() {
        let mut listing = perp();
        let market = market(Category::Perp, "MONUSDT");
        let row = listing
            .symbols
            .iter_mut()
            .find(|s| s.symbol == market.symbol)
            .unwrap();
        row.base_asset = "<MON>".into();
        let error = resolve(&[market], &spot(), &listing).unwrap_err();
        assert!(error.contains("BINANCE symbol"));
        assert!(!error.contains("<MON>"));
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let markets = [market(Category::Perp, "MONUSDT")];
        let definition = resolve(&markets, &spot(), &perp()).unwrap().remove(0);
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: 2,
                instrument: "BINANCE.MONUSDTP".to_owned(),
                category: Category::Perp,
                symbol: "MONUSDT".to_owned(),
                base: "MON".to_owned(),
                quote: "USDT".to_owned(),
                tick_size: "0.0000100".to_owned(),
                step_size: "1".to_owned(),
                min_qty: Some("1".to_owned()),
                min_notional: None,
            }
        );
        assert_eq!(definition.instrument_symbol(), "MONUSDTP");
    }

    #[test]
    fn definition_reads_min_notional_from_spot_and_perp_filters() {
        let spot_info: ExchangeInfo = serde_json::from_value(json!({
            "symbols": [{
                "symbol": "BTCUSDT",
                "status": "TRADING",
                "baseAsset": "BTC",
                "quoteAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01000000"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.00001000", "minQty": "0.00001000"},
                    {"filterType": "NOTIONAL", "minNotional": "5.00000000"}
                ]
            }]
        }))
        .unwrap();
        let perp_info: ExchangeInfo = serde_json::from_value(json!({
            "symbols": [{
                "symbol": "BTCUSDT",
                "status": "TRADING",
                "contractType": "PERPETUAL",
                "baseAsset": "BTC",
                "quoteAsset": "USDT",
                "marginAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "MIN_NOTIONAL", "notional": "100"}
                ]
            }]
        }))
        .unwrap();
        let defs = resolve(
            &[
                market(Category::Spot, "BTCUSDT"),
                market(Category::Perp, "BTCUSDT"),
            ],
            &spot_info,
            &perp_info,
        )
        .unwrap();
        assert_eq!(defs[0].min_notional.as_deref(), Some("5.00000000"));
        assert_eq!(defs[1].min_notional.as_deref(), Some("100"));
    }

    #[test]
    fn an_unlisted_market_is_refused() {
        for (category, symbol, error) in [
            (Category::Spot, "NOPEUSDT", "lists no spot symbol NOPEUSDT"),
            // Listed on spot only.
            (Category::Spot, "MONUSDT", "lists no spot symbol MONUSDT"),
            (Category::Perp, "NOPEUSDT", "lists no perp symbol NOPEUSDT"),
            (Category::Perp, "BTCUSDT_261225", "not uppercase"),
            (Category::Spot, "btcusdt", "not uppercase"),
        ] {
            let result = resolve(&[market(category, symbol)], &spot(), &perp());
            let message = result.unwrap_err();
            assert!(message.contains(error), "{symbol}: {message}");
        }
        let mut quarterly = perp();
        assert_eq!(quarterly.symbols[0].symbol, "BTCUSDT");
        quarterly.symbols[0].contract_type = Some("CURRENT_QUARTER".to_owned());
        let error = resolve(&[market(Category::Perp, "BTCUSDT")], &spot(), &quarterly).unwrap_err();
        assert!(error.contains("not a perpetual"), "{error}");
    }

    /// USD-M lists a perpetual on a traditional asset, such as a US equity,
    /// as `TRADIFI_PERPETUAL`. It resolves like any other perpetual, while a
    /// delivery contract is still refused.
    #[test]
    fn a_tradfi_perpetual_resolves_like_any_other_perpetual() {
        let mut perp_info: ExchangeInfo = serde_json::from_value(json!({
            "symbols": [{
                "symbol": "AAPLUSDT",
                "status": "TRADING",
                "contractType": "TRADIFI_PERPETUAL",
                "baseAsset": "AAPL",
                "quoteAsset": "USDT",
                "marginAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5"}
                ]
            }]
        }))
        .unwrap();
        let definition = resolve(&[market(Category::Perp, "AAPLUSDT")], &spot(), &perp_info)
            .unwrap()
            .remove(0);
        assert_eq!(definition.instrument, "BINANCE.AAPLUSDTP");
        assert_eq!(definition.category, Category::Perp);
        assert_eq!(definition.base, "AAPL");
        assert_eq!(definition.quote, "USDT");
        assert_eq!(definition.tick_size, "0.01");
        assert_eq!(definition.min_notional.as_deref(), Some("5"));

        for delivery in ["CURRENT_QUARTER", "NEXT_QUARTER"] {
            perp_info.symbols[0].contract_type = Some(delivery.to_owned());
            let error =
                resolve(&[market(Category::Perp, "AAPLUSDT")], &spot(), &perp_info).unwrap_err();
            assert!(error.contains("not a perpetual"), "{delivery}: {error}");
        }
    }

    #[test]
    fn an_entry_is_a_category_and_a_symbol() {
        let entry: MarketId =
            serde_json::from_value(json!({"category": "perp", "symbol": "BTCUSDT"})).unwrap();
        assert_eq!(entry, market(Category::Perp, "BTCUSDT"));
        for refused in [
            json!({"category": "usdm", "symbol": "BTCUSDT"}),
            json!({"symbol": "BTCUSDT"}),
            json!({"category": "spot", "symbol": "BTCUSDT", "instrument": "BINANCE.BTCUSDT"}),
        ] {
            assert!(
                serde_json::from_value::<MarketId>(refused.clone()).is_err(),
                "{refused}"
            );
        }
    }

    /// The live venue still names every market recorded before definitions
    /// as before. Binance refuses some regions (HTTP 451). Run with
    /// `cargo test -p monte-venues -- --ignored binance::tests::live_api`.
    #[tokio::test]
    #[ignore = "calls the live Binance API"]
    async fn live_api_names_recorded_markets_as_before() {
        let markets: Vec<MarketId> = RECORDED
            .iter()
            .map(|(category, symbol, _)| market(*category, symbol))
            .collect();
        let definitions = fetch_definitions(
            &reqwest::Client::new(),
            DEFAULT_SPOT_REST_URL,
            DEFAULT_USDM_REST_URL,
            &markets,
        )
        .await
        .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            assert_eq!(definition.instrument, instrument_id(market).unwrap());
            assert_eq!(
                format!("{}{}", definition.base, definition.quote),
                market.symbol
            );
        }
    }
}
