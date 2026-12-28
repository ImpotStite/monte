//! Aster USD-M perpetual futures. Native IDs and archive directories retain
//! the venue symbol. Monte appends P to distinguish perpetuals from spot.
use crate::binance_compat::{Listing, trading_filters};
use crate::market_rest::{DistinctNames, parse_positive_decimal, validate_symbol};
use serde::{Deserialize, Serialize};

pub const VENUE: &str = "ASTER";
pub const DEFAULT_REST_URL: &str = "https://fapi.asterdex.com";
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub symbol: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// e.g. ASTER.BTCUSDTP.
    pub instrument: String,
    /// Native symbol, e.g. BTCUSDT.
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// PRICE_FILTER.tickSize in quote units.
    pub tick_size: String,
    /// LOT_SIZE.stepSize in base units.
    pub qty_step: String,
}

impl MarketDefinition {
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

#[derive(Deserialize)]
struct ExchangeInfo {
    symbols: Vec<Symbol>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Symbol {
    symbol: String,
    contract_type: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    margin_asset: String,
    filters: Vec<serde_json::Value>,
}

fn resolve(
    ids: &[MarketId],
    info: &ExchangeInfo,
    require_trading: bool,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("Aster markets");
    ids.iter()
        .map(|id| {
            let symbol = &id.symbol;
            validate_symbol("Aster symbol", symbol)?;
            let mut rows = info.symbols.iter().filter(|row| row.symbol == *symbol);
            let row = rows
                .next()
                .ok_or_else(|| format!("Aster lists no {symbol}"))?;
            if rows.next().is_some() {
                return Err(format!("Aster lists {symbol} more than once"));
            }
            if (require_trading && row.status != "TRADING")
                || row.contract_type != "PERPETUAL"
                || row.margin_asset != row.quote_asset
                || row.base_asset.is_empty()
                || row.quote_asset.is_empty()
                || *symbol != format!("{}{}", row.base_asset, row.quote_asset)
            {
                return Err(format!(
                    "Aster {symbol} is not a {}linear perpetual ({}, {}, margin {})",
                    if require_trading { "trading " } else { "" },
                    row.status,
                    row.contract_type,
                    row.margin_asset
                ));
            }
            let instrument = format!("{VENUE}.{symbol}P");
            names.insert(&instrument, symbol)?;
            // Use the actual grids. pricePrecision and quantityPrecision
            // only describe decimal places.
            let filters = trading_filters(VENUE, symbol, &row.filters, Listing::Perp)?;
            if parse_positive_decimal(&filters.tick_size).is_none()
                || parse_positive_decimal(&filters.step_size).is_none()
            {
                return Err(format!("Aster {symbol} has invalid tickSize or stepSize"));
            }
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                symbol: symbol.clone(),
                base: row.base_asset.clone(),
                quote: row.quote_asset.clone(),
                tick_size: filters.tick_size,
                qty_step: filters.step_size,
            })
        })
        .collect()
}

/// Resolve the configured markets in order from a single public listing.
/// Requires `status == "TRADING"` (used by the live recorder).
pub fn resolve_markets(ids: &[MarketId], body: &[u8]) -> Result<Vec<MarketDefinition>, String> {
    let info =
        serde_json::from_slice(body).map_err(|err| format!("bad Aster exchangeInfo: {err}"))?;
    resolve(ids, &info, true)
}

/// Resolve configured markets for historical backfill, accepting perpetuals
/// whose current status is not `"TRADING"` (e.g. paused or settled) while
/// preserving all contract-type, margin-asset, symbol, and grid checks.
pub fn resolve_historical_markets(
    ids: &[MarketId],
    body: &[u8],
) -> Result<Vec<MarketDefinition>, String> {
    let info =
        serde_json::from_slice(body).map_err(|err| format!("bad Aster exchangeInfo: {err}"))?;
    resolve(ids, &info, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn listing(symbol: &str) -> (MarketId, ExchangeInfo) {
        let row = json!({
            "symbol": symbol, "contractType": "PERPETUAL", "status": "TRADING",
            "baseAsset": symbol.strip_suffix("USDT").unwrap(),
            "quoteAsset": "USDT", "marginAsset": "USDT",
            "pricePrecision": 4, "quantityPrecision": 5,
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                {"filterType": "MARKET_LOT_SIZE", "stepSize": "1"},
                {"filterType": "LOT_SIZE", "stepSize": "0.001"}
            ]
        });
        (
            MarketId {
                symbol: symbol.to_owned(),
            },
            serde_json::from_value(json!({"symbols": [row]})).unwrap(),
        )
    }

    #[test]
    fn recorded_names_and_grids() {
        for (symbol, instrument) in [
            ("BTCUSDT", "ASTER.BTCUSDTP"),
            ("ETHUSDT", "ASTER.ETHUSDTP"),
            ("HYPEUSDT", "ASTER.HYPEUSDTP"),
            ("MONUSDT", "ASTER.MONUSDTP"),
            ("XAUUSDT", "ASTER.XAUUSDTP"),
            ("QQQUSDT", "ASTER.QQQUSDTP"),
            ("SPYUSDT", "ASTER.SPYUSDTP"),
            ("EWYUSDT", "ASTER.EWYUSDTP"),
        ] {
            let (id, info) = listing(symbol);
            let market = resolve(&[id], &info, true).unwrap().remove(0);
            assert_eq!(market.instrument, instrument);
            assert!(monte_core::is_perp_instrument(instrument));
            assert_eq!(market.symbol, symbol);
            assert_eq!(market.tick_size, "0.10");
            assert_eq!(market.qty_step, "0.001");
        }
    }

    #[test]
    fn refuses_missing_duplicate_inactive_or_unsupported_markets() {
        let (id, mut info) = listing("BTCUSDT");
        assert!(resolve(&[id.clone(), id.clone()], &info, true).is_err());
        let ids = [id];
        info.symbols[0].status = "SETTLING".into();
        assert!(resolve(&ids, &info, true).is_err());
        info.symbols[0].status = "TRADING".into();
        info.symbols[0].contract_type = "CURRENT_QUARTER".into();
        assert!(resolve(&ids, &info, true).is_err());
        info.symbols[0].contract_type = "PERPETUAL".into();
        info.symbols[0].margin_asset = "BTC".into();
        assert!(resolve(&ids, &info, true).is_err());
        info.symbols[0].margin_asset = "USDT".into();
        info.symbols[0].filters[0]["tickSize"] = json!("0");
        assert!(resolve(&ids, &info, true).is_err());
        info.symbols.clear();
        assert!(resolve(&ids, &info, true).is_err());
    }

    #[test]
    fn historical_resolution_accepts_non_trading_status_only() {
        let row = json!({
            "symbol": "BTCUSDT", "contractType": "PERPETUAL", "status": "SETTLING",
            "baseAsset": "BTC", "quoteAsset": "USDT", "marginAsset": "USDT",
            "pricePrecision": 4, "quantityPrecision": 5,
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                {"filterType": "MARKET_LOT_SIZE", "stepSize": "1"},
                {"filterType": "LOT_SIZE", "stepSize": "0.001"}
            ]
        });
        let body = serde_json::to_vec(&json!({"symbols": [row]})).unwrap();
        let ids = [MarketId {
            symbol: "BTCUSDT".to_owned(),
        }];
        // Live recorder still rejects non-TRADING markets.
        assert!(resolve_markets(&ids, &body).is_err());
        // Historical backfill accepts non-TRADING perpetuals.
        let defs = resolve_historical_markets(&ids, &body).unwrap();
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].instrument, "ASTER.BTCUSDTP");
        // Historical backfill still enforces all other checks.
        let bad_contract = serde_json::to_vec(&json!({"symbols": [{
            "symbol": "BTCUSDT", "contractType": "CURRENT_QUARTER", "status": "SETTLING",
            "baseAsset": "BTC", "quoteAsset": "USDT", "marginAsset": "USDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                {"filterType": "LOT_SIZE", "stepSize": "0.001"}
            ]
        }]}))
        .unwrap();
        assert!(resolve_historical_markets(&ids, &bad_contract).is_err());
    }
}
