//! Bullet linear perpetuals. Contracts quote in USD (`quoteAsset = "USD"`) and
//! settle PnL and funding in USDC (the sole USD stablecoin collateral asset in
//! `GET /fapi/v1/exchangeInfo`), so a market's native symbol (`BTC-USD`)
//! becomes `BULLET.BTCUSDCP`.
use crate::market_rest::{DistinctNames, get_json, validate_symbol};
use serde::{Deserialize, Serialize};

pub const VENUE: &str = "BULLET";
pub const REST: &str = "https://tradingapi.bullet.xyz";
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub symbol: String,
}

#[derive(Deserialize)]
struct ExchangeInfo {
    symbols: Vec<SymbolInfo>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SymbolInfo {
    market_id: u64,
    symbol: String,
    contract_type: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    margin_asset: String,
    filters: Vec<Filter>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Filter {
    filter_type: String,
    tick_size: Option<String>,
    step_size: Option<String>,
    min_qty: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// e.g. `BULLET.BTCUSDCP`.
    pub instrument: String,
    /// Native symbol, e.g. `BTC-USD`.
    pub symbol: String,
    /// Numeric venue market ID from `GET /fapi/v1/exchangeInfo`.
    pub market_id: u64,
    /// Venue contract type, e.g. `CryptoPerp` or `RwaPerpUsEquity`.
    pub contract_type: String,
    pub base: String,
    /// Settlement currency (`USDC`; contracts quote in USD and settle in USDC).
    pub quote: String,
    /// USD per base unit (`PRICE_FILTER.tickSize`).
    pub tick_size: String,
    /// Base units (`LOT_SIZE.stepSize`).
    pub quantity_step: String,
    /// Minimum order quantity in base units (`LOT_SIZE.minQty`).
    pub min_quantity: String,
}

fn positive_decimal(symbol: &str, field: &str, raw: Option<&str>) -> Result<String, String> {
    let raw = raw.ok_or_else(|| format!("Bullet {symbol} is missing {field}"))?;
    let value: f64 = raw
        .parse()
        .map_err(|_| format!("Bullet {symbol} has invalid {field} {raw}"))?;
    if !(value.is_finite() && value > 0.0) {
        return Err(format!("Bullet {symbol} has invalid {field} {raw}"));
    }
    Ok(raw.to_owned())
}

impl SymbolInfo {
    fn definition(&self) -> Result<MarketDefinition, String> {
        let symbol = &self.symbol;
        if self.status != "TRADING" {
            return Err(format!("Bullet {symbol} is not TRADING ({})", self.status));
        }
        if !self.contract_type.contains("Perp") {
            return Err(format!(
                "Bullet {symbol} has unsupported contractType {}",
                self.contract_type
            ));
        }
        if self.quote_asset != "USD" || self.margin_asset != "USD" {
            return Err(format!(
                "Bullet {symbol} has unsupported quote/margin {}/{}",
                self.quote_asset, self.margin_asset
            ));
        }
        let base = self.base_asset.to_ascii_uppercase();
        validate_symbol("Bullet baseAsset", &base)?;
        let price_filter = self
            .filters
            .iter()
            .find(|f| f.filter_type == "PRICE_FILTER")
            .ok_or_else(|| format!("Bullet {symbol} is missing PRICE_FILTER"))?;
        let lot_size = self
            .filters
            .iter()
            .find(|f| f.filter_type == "LOT_SIZE")
            .ok_or_else(|| format!("Bullet {symbol} is missing LOT_SIZE"))?;
        let tick_size = positive_decimal(symbol, "tickSize", price_filter.tick_size.as_deref())?;
        let quantity_step = positive_decimal(symbol, "stepSize", lot_size.step_size.as_deref())?;
        let min_quantity = positive_decimal(symbol, "minQty", lot_size.min_qty.as_deref())?;
        Ok(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: format!("{VENUE}.{base}USDCP"),
            symbol: symbol.clone(),
            market_id: self.market_id,
            contract_type: self.contract_type.clone(),
            base,
            quote: "USDC".into(),
            tick_size,
            quantity_step,
            min_quantity,
        })
    }
}

fn resolve(ids: &[MarketId], markets: &[SymbolInfo]) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("Bullet markets");
    ids.iter()
        .map(|MarketId { symbol }| {
            let mut rows = markets.iter().filter(|market| market.symbol == *symbol);
            let market = rows
                .next()
                .ok_or_else(|| format!("Bullet lists no {symbol}"))?;
            if rows.next().is_some() {
                return Err(format!("Bullet lists {symbol} more than once"));
            }
            let definition = market.definition()?;
            names.insert(&definition.instrument, symbol)?;
            Ok(definition)
        })
        .collect()
}

/// Resolve the recorded markets, in order, from `GET /fapi/v1/exchangeInfo`.
pub async fn definitions(
    http: &reqwest::Client,
    url: &str,
    ids: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/fapi/v1/exchangeInfo", url.trim_end_matches('/'));
    let info = get_json::<ExchangeInfo>(http, VENUE, &url).await?;
    resolve(ids, &info.symbols)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// All 31 markets served by `GET /fapi/v1/exchangeInfo` on 2026-12-26:
    /// `(marketId, symbol, contractType, baseAsset, tickSize, stepSize)`.
    const LISTED: [(u64, &str, &str, &str, &str, &str); 31] = [
        (0, "SOL-USD", "CryptoPerp", "SOL", "0.001", "0.01"),
        (1, "BTC-USD", "CryptoPerp", "BTC", "1", "0.0001"),
        (2, "ETH-USD", "CryptoPerp", "ETH", "0.1", "0.001"),
        (4, "HYPE-USD", "CryptoPerp", "HYPE", "0.001", "0.01"),
        (5, "TAO-USD", "CryptoPerp", "TAO", "0.01", "0.001"),
        (6, "XRP-USD", "CryptoPerp", "XRP", "0.0001", "1"),
        (7, "ZEC-USD", "CryptoPerp", "ZEC", "0.01", "0.01"),
        (8, "LIT-USD", "CryptoPerp", "LIT", "0.0001", "1"),
        (9, "RAY-USD", "CryptoPerp", "RAY", "0.0001", "1"),
        (10, "UNI-USD", "CryptoPerp", "UNI", "0.0001", "1"),
        (11, "NEAR-USD", "CryptoPerp", "NEAR", "0.0001", "1"),
        (12, "ONDO-USD", "CryptoPerp", "ONDO", "0.00001", "10"),
        (13, "PUMP-USD", "CryptoPerp", "PUMP", "0.0000001", "1000"),
        (14, "DOGE-USD", "CryptoPerp", "DOGE", "0.000001", "100"),
        (15, "ENA-USD", "CryptoPerp", "ENA", "0.00001", "10"),
        (16, "TIA-USD", "CryptoPerp", "TIA", "0.00001", "10"),
        (
            20000,
            "GOLD-USD",
            "RwaPerpCommodities",
            "GOLD",
            "0.1",
            "0.001",
        ),
        (
            20001,
            "SILVER-USD",
            "RwaPerpCommodities",
            "SILVER",
            "0.001",
            "0.001",
        ),
        (
            20002,
            "WTIOIL-USD",
            "RwaPerpCommodities",
            "WTIOIL",
            "0.001",
            "0.001",
        ),
        (20003, "SPCX-USD", "RwaPerpUsEquity", "SPCX", "0.01", "0.01"),
        (20004, "MU-USD", "RwaPerpUsEquity", "MU", "0.1", "0.001"),
        (
            20005,
            "SNDK-USD",
            "RwaPerpUsEquity",
            "SNDK",
            "0.001",
            "0.001",
        ),
        (20006, "TSLA-USD", "RwaPerpUsEquity", "TSLA", "0.01", "0.01"),
        (
            20007,
            "SKHYNIX-USD",
            "RwaPerpKrEquity",
            "SKHYNIX",
            "0.1",
            "0.001",
        ),
        (
            20008,
            "BRENTOIL-USD",
            "RwaPerpCommodities",
            "BRENTOIL",
            "0.01",
            "0.01",
        ),
        (21000, "BNC-USD", "RwaPerpUsEquity", "BNC", "0.0001", "1"),
        (21001, "NVDA-USD", "RwaPerpUsEquity", "NVDA", "0.01", "0.01"),
        (21002, "ANT-USD", "RwaPerpUsEquity", "ANT", "0.01", "0.01"),
        (
            25000,
            "US100-USD",
            "RwaPerpUsEquityIndices",
            "US100",
            "1",
            "0.0001",
        ),
        (
            25001,
            "US500-USD",
            "RwaPerpUsEquityIndices",
            "US500",
            "0.01",
            "0.001",
        ),
        (
            29000,
            "UNITREE-USD",
            "RwaPerpCnEquity",
            "UNITREE",
            "0.01",
            "0.001",
        ),
    ];

    fn row(
        (market_id, symbol, contract_type, base, tick, step): (u64, &str, &str, &str, &str, &str),
    ) -> Value {
        json!({
            "marketId": market_id,
            "symbol": symbol,
            "pair": symbol,
            "contractType": contract_type,
            "status": "TRADING",
            "baseAsset": base,
            "quoteAsset": "USD",
            "marginAsset": "USD",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": tick, "minPrice": "0", "maxPrice": "0"},
                {"filterType": "LOT_SIZE", "stepSize": step, "minQty": step, "maxQty": "0"}
            ]
        })
    }

    fn id(symbol: &str) -> MarketId {
        MarketId {
            symbol: symbol.into(),
        }
    }

    fn one(row: Value) -> Result<MarketDefinition, String> {
        let symbol = row["symbol"].as_str().unwrap().to_owned();
        resolve(&[id(&symbol)], &[serde_json::from_value(row).unwrap()])
            .map(|mut found| found.remove(0))
    }

    #[test]
    fn recorded_names_and_grids() {
        let markets: Vec<SymbolInfo> = LISTED
            .map(|m| serde_json::from_value(row(m)).unwrap())
            .into();
        let ids = LISTED.map(|m| id(m.1));
        let defs = resolve(&ids, &markets).unwrap();
        assert_eq!(defs.len(), 31);
        for (def, (market_id, symbol, contract_type, base, tick, step)) in defs.iter().zip(LISTED) {
            assert!(monte_core::is_perp_instrument(&def.instrument));
            assert_eq!(def.instrument, format!("BULLET.{base}USDCP"));
            assert_eq!(def.symbol, symbol);
            assert_eq!(def.market_id, market_id);
            assert_eq!(def.contract_type, contract_type);
            assert_eq!(def.base, base);
            assert_eq!(def.quote, "USDC");
            assert_eq!(def.tick_size, tick);
            assert_eq!(def.quantity_step, step);
            assert_eq!(def.min_quantity, step);
        }
    }

    #[test]
    fn refuses_missing_duplicate_non_trading_and_invalid_markets() {
        let btc = || row(LISTED[1]);
        let error = |change: fn(&mut Value)| {
            let mut market = btc();
            change(&mut market);
            one(market).unwrap_err()
        };

        assert!(error(|m| m["status"] = json!("HALT")).contains("not TRADING (HALT)"));
        assert!(error(|m| m["contractType"] = json!("Spot")).contains("unsupported contractType"));
        assert!(error(|m| m["quoteAsset"] = json!("USDT")).contains("unsupported quote/margin"));
        assert!(error(|m| m["marginAsset"] = json!("USDT")).contains("unsupported quote/margin"));
        assert!(error(|m| m["filters"][0]["tickSize"] = json!("0")).contains("invalid tickSize"));
        assert!(error(|m| m["filters"][1]["stepSize"] = json!("-1")).contains("invalid stepSize"));
        assert!(error(|m| m["filters"][1]["minQty"] = json!("NaN")).contains("invalid minQty"));
        assert!(error(|m| m["filters"] = json!([])).contains("missing PRICE_FILTER"));

        let listed = |symbols: &[&str]| -> Vec<SymbolInfo> {
            symbols
                .iter()
                .map(|symbol| {
                    let base = symbol.split('-').next().unwrap();
                    serde_json::from_value(row((1, symbol, "CryptoPerp", base, "1", "0.0001")))
                        .unwrap()
                })
                .collect()
        };
        assert!(
            resolve(&[id("ETH-USD")], &listed(&["BTC-USD"]))
                .unwrap_err()
                .contains("lists no ETH-USD")
        );
        assert!(resolve(&[id("BTC-USD")], &listed(&["BTC-USD", "BTC-USD"])).is_err());
        assert!(resolve(&[id("BTC-USD"), id("BTC-USD")], &listed(&["BTC-USD"])).is_err());
        assert!(
            resolve(
                &[id("btc-USD"), id("BTC-USD")],
                &listed(&["btc-USD", "BTC-USD"])
            )
            .is_err()
        );
    }
}
