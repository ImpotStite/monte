//! Gum Perps linear perpetuals. Collateral, fees and funding settle in USDC,
//! so a market's native symbol (`BTC`) becomes `GUM.BTCUSDCP`.
use crate::market_rest::{DistinctNames, get_json, validate_symbol};
use serde::{Deserialize, Serialize};

pub const VENUE: &str = "GUM";
pub const REST: &str = "https://api.gum.ag/perps";
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// USDC native units per USDC, the scale of `quoteLotSize`.
const QUOTE_NATIVE: f64 = 1_000_000.0;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub symbol: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Market {
    symbol: String,
    pubkey: String,
    base_decimals: u32,
    base_lot_size: u64,
    quote_lot_size: u64,
    tick_size: f64,
    step_size: f64,
    order_limit_config: OrderLimitConfig,
    /// Served since at least 2026-12, but absent from the published API docs.
    status: Option<String>,
}

#[derive(Deserialize)]
struct OrderLimitConfig {
    limit: OrderLimits,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderLimits {
    min_order_qty: f64,
    min_order_notional: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// e.g. `GUM.BTCUSDCP`.
    pub instrument: String,
    /// Native symbol, e.g. `BTC`.
    pub symbol: String,
    /// The market's account on Jupnet.
    pub market_address: String,
    pub base: String,
    pub quote: String,
    /// USDC per base unit.
    pub tick_size: String,
    /// Base units.
    pub quantity_step: String,
    /// Limit order minimums, in base units and USDC.
    pub min_quantity: String,
    pub min_notional: String,
    /// The lot sizes a signed order states its price and quantity in.
    pub base_decimals: u32,
    pub base_lot_size: u64,
    pub quote_lot_size: u64,
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() <= 1e-9 * a.abs().max(b.abs())
}

impl Market {
    fn definition(&self) -> Result<MarketDefinition, String> {
        let symbol = &self.symbol;
        let base = symbol.to_ascii_uppercase();
        validate_symbol("Gum symbol", &base)?;
        if let Some(status) = self.status.as_deref().filter(|status| *status != "active") {
            return Err(format!("Gum {symbol} is not active ({status})"));
        }
        let limits = &self.order_limit_config.limit;
        for (field, value) in [
            ("tickSize", self.tick_size),
            ("stepSize", self.step_size),
            ("minOrderQty", limits.min_order_qty),
            ("minOrderNotional", limits.min_order_notional),
        ] {
            if !(value.is_finite() && value > 0.0) {
                return Err(format!("Gum {symbol} has invalid {field} {value}"));
            }
        }
        // The decimal grids are derived from the lots, so a mismatch means the
        // units are not the ones this resolver assumes.
        let step = self.base_lot_size as f64 / 10f64.powi(self.base_decimals as i32);
        let tick = self.quote_lot_size as f64 / QUOTE_NATIVE / step;
        if !close(step, self.step_size) || !close(tick, self.tick_size) {
            return Err(format!(
                "Gum {symbol} lots give step {step} and tick {tick}, but it reports {} and {}",
                self.step_size, self.tick_size
            ));
        }
        Ok(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: format!("{VENUE}.{base}USDCP"),
            symbol: symbol.clone(),
            market_address: self.pubkey.clone(),
            base,
            quote: "USDC".into(),
            tick_size: self.tick_size.to_string(),
            quantity_step: self.step_size.to_string(),
            min_quantity: limits.min_order_qty.to_string(),
            min_notional: limits.min_order_notional.to_string(),
            base_decimals: self.base_decimals,
            base_lot_size: self.base_lot_size,
            quote_lot_size: self.quote_lot_size,
        })
    }
}

fn resolve(ids: &[MarketId], markets: &[Market]) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("Gum markets");
    ids.iter()
        .map(|MarketId { symbol }| {
            let mut rows = markets.iter().filter(|market| market.symbol == *symbol);
            let market = rows
                .next()
                .ok_or_else(|| format!("Gum lists no {symbol}"))?;
            if rows.next().is_some() {
                return Err(format!("Gum lists {symbol} more than once"));
            }
            let definition = market.definition()?;
            names.insert(&definition.instrument, symbol)?;
            Ok(definition)
        })
        .collect()
}

/// Resolve the recorded markets, in order, from one public listing.
pub async fn definitions(
    http: &reqwest::Client,
    url: &str,
    ids: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/markets", url.trim_end_matches('/'));
    resolve(ids, &get_json::<Vec<Market>>(http, VENUE, &url).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// `(symbol, baseLotSize, quoteLotSize, tickSize, stepSize)` as served by
    /// `GET /markets` on 2026-12-24. Every market has six base decimals.
    const LISTED: [(&str, u64, u64, f64, f64); 13] = [
        ("BTC", 100, 100, 1.0, 0.0001),
        ("ETH", 1_000, 10, 0.01, 0.001),
        ("SOL", 10_000, 10, 0.001, 0.01),
        ("JUP", 100_000, 1, 1e-05, 0.1),
        ("NVDA", 10_000, 100, 0.01, 0.01),
        ("SKHYNIX", 10_000, 100, 0.01, 0.01),
        ("ANT", 10_000, 100, 0.01, 0.01),
        ("BNB", 10_000, 100, 0.01, 0.01),
        ("HYPE", 10_000, 10, 0.001, 0.01),
        ("NEAR", 100_000, 100, 0.001, 0.1),
        ("SNDK", 10_000, 100, 0.01, 0.01),
        ("SPCX", 10_000, 100, 0.01, 0.01),
        ("ZEC", 1_000, 10, 0.01, 0.001),
    ];

    fn row((symbol, base_lot, quote_lot, tick, step): (&str, u64, u64, f64, f64)) -> Value {
        json!({
            "symbol": symbol, "pubkey": format!("{symbol}pubkey"), "baseDecimals": 6,
            "baseLotSize": base_lot, "quoteLotSize": quote_lot,
            "tickSize": tick, "stepSize": step, "status": "active",
            "orderLimitConfig": {"limit": {"minOrderQty": step, "minOrderNotional": 5.0}},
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
        let markets: Vec<Market> = LISTED
            .map(|market| serde_json::from_value(row(market)).unwrap())
            .into();
        let ids = LISTED.map(|market| id(market.0));
        let found: Vec<_> = resolve(&ids, &markets)
            .unwrap()
            .into_iter()
            .map(|d| {
                assert!(monte_core::is_perp_instrument(&d.instrument));
                (
                    d.instrument,
                    d.tick_size,
                    d.quantity_step,
                    d.min_quantity,
                    d.min_notional,
                )
            })
            .collect();
        let expected = [
            ("GUM.BTCUSDCP", "1", "0.0001"),
            ("GUM.ETHUSDCP", "0.01", "0.001"),
            ("GUM.SOLUSDCP", "0.001", "0.01"),
            // Plain decimal text, although the venue writes `1e-05`.
            ("GUM.JUPUSDCP", "0.00001", "0.1"),
            ("GUM.NVDAUSDCP", "0.01", "0.01"),
            ("GUM.SKHYNIXUSDCP", "0.01", "0.01"),
            ("GUM.ANTUSDCP", "0.01", "0.01"),
            ("GUM.BNBUSDCP", "0.01", "0.01"),
            ("GUM.HYPEUSDCP", "0.001", "0.01"),
            ("GUM.NEARUSDCP", "0.001", "0.1"),
            ("GUM.SNDKUSDCP", "0.01", "0.01"),
            ("GUM.SPCXUSDCP", "0.01", "0.01"),
            ("GUM.ZECUSDCP", "0.01", "0.001"),
        ]
        .map(|(name, tick, step)| {
            (
                name.into(),
                tick.into(),
                step.into(),
                step.into(),
                "5".into(),
            )
        });
        assert_eq!(found, expected);
    }

    #[test]
    fn refuses_missing_repeated_inactive_and_inconsistent_markets() {
        let btc = || row(LISTED[0]);
        let error = |change: fn(&mut Value)| {
            let mut market = btc();
            change(&mut market);
            one(market).unwrap_err()
        };
        // `status` is undocumented, so a listing without it still resolves.
        let mut undocumented = btc();
        undocumented.as_object_mut().unwrap().remove("status");
        assert_eq!(one(undocumented).unwrap(), one(btc()).unwrap());

        assert!(error(|m| m["status"] = json!("paused")).contains("not active (paused)"));
        assert!(error(|m| m["tickSize"] = json!(0.0)).contains("invalid tickSize"));
        // Nine base decimals would scale every quantity by a thousandth.
        assert!(error(|m| m["baseDecimals"] = json!(9)).contains("lots give step"));
        assert!(error(|m| m["quoteLotSize"] = json!(10)).contains("lots give step"));

        let listed = |symbols: &[&str]| -> Vec<Market> {
            symbols
                .iter()
                .map(|symbol| {
                    let (_, base_lot, quote_lot, tick, step) = LISTED[0];
                    serde_json::from_value(row((symbol, base_lot, quote_lot, tick, step))).unwrap()
                })
                .collect()
        };
        assert!(
            resolve(&[id("ETH")], &listed(&["BTC"]))
                .unwrap_err()
                .contains("lists no ETH")
        );
        assert!(resolve(&[id("BTC")], &listed(&["BTC", "BTC"])).is_err());
        assert!(resolve(&[id("BTC"), id("BTC")], &listed(&["BTC"])).is_err());
        // Case is part of the native symbol, but not of the instrument ID.
        assert!(resolve(&[id("kBONK"), id("KBONK")], &listed(&["kBONK", "KBONK"])).is_err());
    }
}
