//! BULK linear perpetual futures. Prices are quoted in USD while fees and
//! settlement are in USDC, so a market's native symbol (`BTC-USD`) becomes
//! `BULK.BTCUSDCP`. `GET /exchangeInfo` lists each market's trading grids.
use crate::market_rest::{DistinctNames, get_json, validate_symbol};
use serde::{Deserialize, Serialize};

pub const VENUE: &str = "BULK";
pub const REST: &str = "https://mainnet-api1.bulk.trade/api/v1";
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub symbol: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Market {
    symbol: String,
    base_asset: String,
    quote_asset: String,
    status: String,
    // Kept as the venue's own JSON number so `1e-8` is converted to plain
    // decimal text without rounding.
    tick_size: serde_json::Number,
    size_increment: serde_json::Number,
    min_notional: serde_json::Number,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// e.g. `BULK.BTCUSDCP`.
    pub instrument: String,
    /// Native symbol, e.g. `BTC-USD`.
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// USD per base unit.
    pub tick_size: String,
    /// Base units.
    pub quantity_step: String,
    /// Minimum order quantity, in base units.
    pub min_quantity: String,
    /// Minimum order value, in USD.
    pub min_notional: String,
}

/// Format a positive grid value as plain decimal text (`1e-8` -> `0.00000001`).
fn grid(field: &str, raw: &serde_json::Number) -> Result<String, String> {
    let value = raw.as_f64().filter(|v| v.is_finite() && *v > 0.0);
    let value = value.ok_or_else(|| format!("invalid BULK {field} {raw}"))?;
    let text = format!("{value:.12}");
    let text = text.trim_end_matches('0').trim_end_matches('.').to_owned();
    match text.parse::<f64>() {
        Ok(parsed) if parsed == value => Ok(text),
        _ => Err(format!("BULK {field} {raw} is finer than 12 decimals")),
    }
}

impl Market {
    fn definition(&self) -> Result<MarketDefinition, String> {
        let base = self.base_asset.to_ascii_uppercase();
        validate_symbol("BULK base", &base)?;
        if self.quote_asset != "USD" || !self.symbol.ends_with("-USD") {
            return Err(format!("expected a USD perpetual, got {}", self.symbol));
        }
        if self.status != "TRADING" {
            return Err(format!(
                "BULK market {} is not TRADING ({})",
                self.symbol, self.status
            ));
        }
        let step = grid("sizeIncrement", &self.size_increment)?;
        Ok(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: format!("{VENUE}.{base}USDCP"),
            symbol: self.symbol.clone(),
            base,
            quote: "USDC".into(),
            tick_size: grid("tickSize", &self.tick_size)?,
            min_notional: grid("minNotional", &self.min_notional)?,
            min_quantity: step.clone(),
            quantity_step: step,
        })
    }
}

fn resolve(ids: &[MarketId], markets: &[Market]) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("BULK markets");
    ids.iter()
        .map(|MarketId { symbol }| {
            let mut rows = markets.iter().filter(|market| market.symbol == *symbol);
            let market = rows
                .next()
                .ok_or_else(|| format!("BULK lists no {symbol}"))?;
            if rows.next().is_some() {
                return Err(format!("BULK lists {symbol} more than once"));
            }
            let definition = market.definition()?;
            names.insert(&definition.instrument, symbol)?;
            Ok(definition)
        })
        .collect()
}

/// Resolve the recorded markets, in order, from one public `/exchangeInfo` call.
pub async fn definitions(
    http: &reqwest::Client,
    url: &str,
    ids: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/exchangeInfo", url.trim_end_matches('/'));
    resolve(ids, &get_json::<Vec<Market>>(http, VENUE, &url).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// Sample of `(symbol, baseAsset, tickSize, sizeIncrement, minNotional)` as
    /// served by `GET /api/v1/exchangeInfo` on 2026-12-26.
    const LISTED: [(&str, &str, &str, &str, &str); 9] = [
        ("BTC-USD", "BTC", "0.01", "1e-08", "1.0"),
        ("ETH-USD", "ETH", "0.001", "1e-08", "50.0"),
        ("SOL-USD", "SOL", "0.001", "1e-08", "50.0"),
        ("HYPE-USD", "HYPE", "0.001", "1e-08", "50.0"),
        ("PUMP-USD", "PUMP", "1e-06", "1e-08", "50.0"),
        ("AAPL-USD", "AAPL", "0.001", "1e-08", "50.0"),
        ("QQQ-USD", "QQQ", "0.001", "1e-08", "50.0"),
        ("US500-USD", "US500", "0.001", "1e-08", "50.0"),
        ("WTI-USD", "WTI", "0.001", "1e-08", "50.0"),
    ];

    fn row(symbol: &str, base: &str, status: &str, tick: &str, step: &str, min_n: &str) -> Market {
        serde_json::from_str(&format!(
            r#"{{"symbol":"{symbol}","baseAsset":"{base}","quoteAsset":"USD","status":"{status}","pricePrecision":3,"sizeDecimals":8,"tickSize":{tick},"sizeIncrement":{step},"minNotional":{min_n}}}"#
        ))
        .unwrap()
    }

    fn id(symbol: &str) -> MarketId {
        MarketId {
            symbol: symbol.into(),
        }
    }

    #[test]
    fn recorded_names_and_grids() {
        let markets: Vec<Market> = LISTED
            .iter()
            .map(|&(sym, base, tick, step, min_n)| row(sym, base, "TRADING", tick, step, min_n))
            .collect();
        let ids: Vec<MarketId> = LISTED.iter().map(|&(sym, ..)| id(sym)).collect();
        let found: Vec<_> = resolve(&ids, &markets)
            .unwrap()
            .into_iter()
            .map(|d| {
                assert!(monte_core::is_perp_instrument(&d.instrument));
                assert_eq!(d.quote, "USDC");
                (d.instrument, d.tick_size, d.quantity_step, d.min_notional)
            })
            .collect();
        let expected = [
            ("BULK.BTCUSDCP", "0.01", "0.00000001", "1"),
            ("BULK.ETHUSDCP", "0.001", "0.00000001", "50"),
            ("BULK.SOLUSDCP", "0.001", "0.00000001", "50"),
            ("BULK.HYPEUSDCP", "0.001", "0.00000001", "50"),
            ("BULK.PUMPUSDCP", "0.000001", "0.00000001", "50"),
            ("BULK.AAPLUSDCP", "0.001", "0.00000001", "50"),
            ("BULK.QQQUSDCP", "0.001", "0.00000001", "50"),
            ("BULK.US500USDCP", "0.001", "0.00000001", "50"),
            ("BULK.WTIUSDCP", "0.001", "0.00000001", "50"),
        ]
        .map(|(name, tick, step, min_n)| (name.into(), tick.into(), step.into(), min_n.into()));
        assert_eq!(found, expected);
    }

    #[test]
    fn silver_uses_base_asset_xag_when_trading() {
        let market = row("SILVER-USD", "XAG", "TRADING", "0.001", "1e-06", "50.0");
        let def = resolve(&[id("SILVER-USD")], &[market]).unwrap().remove(0);
        assert_eq!(def.instrument, "BULK.XAGUSDCP");
        assert_eq!(def.symbol, "SILVER-USD");
        assert_eq!(def.base, "XAG");
        assert_eq!(def.quantity_step, "0.000001");
    }

    #[test]
    fn refuses_closed_suspended_missing_duplicate_and_bad_grid_markets() {
        assert!(
            row("AAVE-USD", "AAVE", "CLOSED", "0.001", "1e-08", "50.0")
                .definition()
                .unwrap_err()
                .contains("not TRADING (CLOSED)")
        );
        assert!(
            row("NGAS-USD", "NGAS", "SUSPENDED", "0.001", "1e-08", "50.0")
                .definition()
                .unwrap_err()
                .contains("not TRADING (SUSPENDED)")
        );
        assert!(
            row("PUMP-USD", "PUMP", "TRADING", "1e-06", "0", "50.0")
                .definition()
                .is_err()
        );
        assert!(
            row("PUMP-USD", "PUMP", "TRADING", "1e-06", "1e-14", "50.0")
                .definition()
                .is_err()
        );

        let btc = || row("BTC-USD", "BTC", "TRADING", "0.01", "1e-08", "1.0");
        assert!(
            resolve(&[id("ETH-USD")], &[btc()])
                .unwrap_err()
                .contains("lists no ETH-USD")
        );
        assert!(resolve(&[id("BTC-USD")], &[btc(), btc()]).is_err());
        assert!(resolve(&[id("BTC-USD"), id("BTC-USD")], &[btc()]).is_err());

        // Distinct native symbols that share a baseAsset collide on instrument name.
        let dup_base = [
            row("SILVER-USD", "XAG", "TRADING", "0.001", "1e-06", "50.0"),
            row("XAG-USD", "XAG", "TRADING", "0.001", "1e-06", "50.0"),
        ];
        assert!(resolve(&[id("SILVER-USD"), id("XAG-USD")], &dup_base).is_err());

        // Definition round-trips and refuses unknown fields.
        let def = btc().definition().unwrap();
        let encoded: Value = serde_json::to_value(&def).unwrap();
        assert_eq!(
            serde_json::from_value::<MarketDefinition>(encoded.clone()).unwrap(),
            def
        );
        let mut with_extra = encoded;
        with_extra
            .as_object_mut()
            .unwrap()
            .insert("status".into(), json!("TRADING"));
        assert!(serde_json::from_value::<MarketDefinition>(with_extra).is_err());
    }
}
