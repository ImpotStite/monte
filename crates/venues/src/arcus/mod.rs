//! Arcus linear perpetuals. Contracts quote in USD (`quoteAsset = "USD"`) and
//! settle PnL, fees and funding in USDG, the account's collateral, so a
//! market's native name (`BTC-USD`) becomes `ARCUS.BTCUSDGP`.
#[cfg(test)]
mod fake_venue;
mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod recovery;
mod rest;
mod rules;
mod signing;
mod switch;
mod wire;

pub use live::{ArcusLiveConfig, ArcusStartup, connect_arcus_live_venue};
pub(crate) use rest::read_balances;
pub use signing::{ArcusAccount, ArcusKey};

use crate::market_rest::{DistinctNames, get_json, validate_symbol};
use serde::{Deserialize, Serialize};

pub const VENUE: &str = "ARCUS";
pub const REST: &str = "https://api.arcus.xyz";
pub const WS: &str = "wss://api.arcus.xyz/v1/ws";
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    /// The venue's `marketDisplayName`, e.g. `BTC-USD`. Its numeric
    /// `marketId` differs between mainnet and testnet, so it names nothing.
    pub market: String,
}

#[derive(Deserialize)]
struct Markets {
    markets: Vec<MarketInfo>,
}

/// One row of `GET /v1/markets`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarketInfo {
    pub(crate) market_display_name: String,
    pub(crate) market_id: u32,
    pub(crate) status: String,
    #[serde(rename = "type")]
    pub(crate) kind: String,
    pub(crate) category: String,
    pub(crate) base_asset: String,
    pub(crate) quote_asset: String,
    pub(crate) tick_size: String,
    pub(crate) step_size: String,
    pub(crate) min_order_size: String,
    pub(crate) max_order_size: String,
    pub(crate) min_order_notional: String,
    #[serde(default)]
    pub(crate) tick_tiers: Vec<TickTier>,
}

/// The tick the venue requires below a price. The last tier has no bound.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TickTier {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub up_to_price: Option<String>,
    pub tick: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// e.g. `ARCUS.BTCUSDGP`.
    pub instrument: String,
    /// Native name, e.g. `BTC-USD`.
    pub market: String,
    /// Numeric venue market ID on the environment recorded.
    pub market_id: u32,
    /// `CRYPTO`, `EQUITIES`, `COMMODITIES` or `INDICES`.
    pub category: String,
    pub base: String,
    /// Settlement currency (`USDG`; contracts quote in USD and settle in USDG).
    pub quote: String,
    /// USD per base unit.
    pub tick_size: String,
    /// Coarser ticks the venue requires at higher prices, lowest first.
    pub tick_tiers: Vec<TickTier>,
    /// Base units.
    pub quantity_step: String,
    /// Minimum order quantity in base units.
    pub min_quantity: String,
    /// Minimum order value in USD.
    pub min_notional: String,
}

fn positive(market: &str, field: &str, raw: &str) -> Result<String, String> {
    match raw.parse::<f64>() {
        Ok(value) if value.is_finite() && value > 0.0 => Ok(raw.to_owned()),
        _ => Err(format!("Arcus {market} has invalid {field} {raw}")),
    }
}

impl MarketInfo {
    /// Refuse to trade a halted market. `POST_ONLY` still has a book: a market
    /// reopens in it after a split.
    pub(crate) fn check_trading(&self) -> Result<(), String> {
        if matches!(self.status.as_str(), "ONLINE" | "POST_ONLY") {
            return Ok(());
        }
        Err(format!(
            "Arcus {} is not trading ({})",
            self.market_display_name, self.status
        ))
    }

    /// The market's terms, halted or not: a recorder waits for a halted market
    /// to reopen while it records the others.
    pub(crate) fn definition(&self) -> Result<MarketDefinition, String> {
        let market = &self.market_display_name;
        if self.kind != "PERPETUAL" {
            return Err(format!("Arcus {market} has unsupported type {}", self.kind));
        }
        if self.quote_asset != "USD" {
            return Err(format!(
                "Arcus {market} has unsupported quoteAsset {}",
                self.quote_asset
            ));
        }
        let base = self.base_asset.to_ascii_uppercase();
        validate_symbol("Arcus baseAsset", &base)?;
        for tier in &self.tick_tiers {
            positive(market, "tickTiers tick", &tier.tick)?;
        }
        Ok(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: format!("{VENUE}.{base}USDGP"),
            market: market.clone(),
            market_id: self.market_id,
            category: self.category.clone(),
            base,
            quote: "USDG".into(),
            tick_size: positive(market, "tickSize", &self.tick_size)?,
            tick_tiers: self.tick_tiers.clone(),
            quantity_step: positive(market, "stepSize", &self.step_size)?,
            min_quantity: positive(market, "minOrderSize", &self.min_order_size)?,
            min_notional: positive(market, "minOrderNotional", &self.min_order_notional)?,
        })
    }
}

fn resolve(ids: &[MarketId], markets: &[MarketInfo]) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("Arcus markets");
    ids.iter()
        .map(|MarketId { market }| {
            let mut rows = markets
                .iter()
                .filter(|row| row.market_display_name == *market);
            let row = rows
                .next()
                .ok_or_else(|| format!("Arcus lists no {market}"))?;
            if rows.next().is_some() {
                return Err(format!("Arcus lists {market} more than once"));
            }
            let definition = row.definition()?;
            names.insert(&definition.instrument, market)?;
            Ok(definition)
        })
        .collect()
}

/// Resolve the recorded markets, in order, from `GET /v1/markets`.
pub async fn definitions(
    http: &reqwest::Client,
    url: &str,
    ids: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/v1/markets", url.trim_end_matches('/'));
    let listed = get_json::<Markets>(http, VENUE, &url).await?;
    resolve(ids, &listed.markets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// Markets served by `GET /v1/markets` on 2026-12-28:
    /// `(marketId, name, category, tickSize, stepSize, minOrderSize)`.
    const LISTED: [(u32, &str, &str, &str, &str, &str); 8] = [
        (1, "BTC-USD", "CRYPTO", "0.1", "0.00000001", "0.0001"),
        (2, "ETH-USD", "CRYPTO", "0.01", "0.0000001", "0.001"),
        (3, "SOL-USD", "CRYPTO", "0.001", "0.000001", "0.01"),
        (65, "KBONK-USD", "CRYPTO", "0.0000001", "0.01", "0.01"),
        (27, "NVDA-USD", "EQUITIES", "0.01", "0.0000001", "0.01"),
        (10, "F-USD", "EQUITIES", "0.01", "0.0000001", "1"),
        (19, "GLD-USD", "COMMODITIES", "0.01", "0.0000001", "0.01"),
        (22, "SPY-USD", "INDICES", "0.01", "0.0000001", "0.001"),
    ];

    fn row((id, name, category, tick, step, min): (u32, &str, &str, &str, &str, &str)) -> Value {
        json!({
            "marketDisplayName": name, "marketId": id, "status": "ONLINE",
            "type": "PERPETUAL", "category": category,
            "baseAsset": name.strip_suffix("-USD").unwrap(), "quoteAsset": "USD",
            "tickSize": tick, "stepSize": step,
            "tickTiers": [{"upToPrice": "500000", "tick": tick}, {"tick": "5"}],
            "minOrderNotional": "5", "minOrderSize": min, "maxOrderSize": "10000",
            "fundingRate": "0.00001",
        })
    }

    fn info(row: Value) -> MarketInfo {
        serde_json::from_value(row).unwrap()
    }

    fn id(market: &str) -> MarketId {
        MarketId {
            market: market.into(),
        }
    }

    #[test]
    fn recorded_names_and_grids() {
        let markets: Vec<_> = LISTED.map(|m| info(row(m))).into();
        let defs = resolve(&LISTED.map(|m| id(m.1)), &markets).unwrap();
        let names: Vec<_> = defs.iter().map(|d| d.instrument.as_str()).collect();
        assert_eq!(
            names,
            [
                "ARCUS.BTCUSDGP",
                "ARCUS.ETHUSDGP",
                "ARCUS.SOLUSDGP",
                "ARCUS.KBONKUSDGP",
                "ARCUS.NVDAUSDGP",
                "ARCUS.FUSDGP",
                "ARCUS.GLDUSDGP",
                "ARCUS.SPYUSDGP",
            ]
        );
        for (def, (market_id, name, category, tick, step, min)) in defs.iter().zip(LISTED) {
            assert!(monte_core::is_perp_instrument(&def.instrument));
            assert_eq!((def.market.as_str(), def.market_id), (name, market_id));
            assert_eq!(
                (def.category.as_str(), def.quote.as_str()),
                (category, "USDG")
            );
            assert_eq!(def.tick_size, tick);
            assert_eq!(def.quantity_step, step);
            assert_eq!(def.min_quantity, min);
            assert_eq!(def.min_notional, "5");
            assert_eq!(def.tick_tiers.len(), 2);
        }
    }

    #[test]
    fn a_halted_market_records_beside_the_others_but_cannot_trade() {
        for (status, trades) in [("ONLINE", true), ("POST_ONLY", true), ("OFFLINE", false)] {
            let mut halted = row(LISTED[4]);
            halted["status"] = json!(status);
            let halted = info(halted);
            assert_eq!(halted.check_trading().is_ok(), trades, "{status}");
            let markets = [info(row(LISTED[0])), halted];
            let defs = resolve(&[id("BTC-USD"), id("NVDA-USD")], &markets).unwrap();
            assert_eq!(defs.len(), 2, "{status}");
        }
    }

    #[test]
    fn refuses_missing_duplicate_and_invalid_markets() {
        for (field, value, expected) in [
            ("type", "SPOT", "unsupported type"),
            ("quoteAsset", "USDT", "unsupported quoteAsset"),
            ("tickSize", "0", "invalid tickSize"),
            ("stepSize", "-1", "invalid stepSize"),
            ("minOrderSize", "NaN", "invalid minOrderSize"),
            ("minOrderNotional", "x", "invalid minOrderNotional"),
        ] {
            let mut market = row(LISTED[0]);
            market[field] = json!(value);
            let error = info(market).definition().unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
        let btc = || info(row(LISTED[0]));
        assert!(
            resolve(&[id("ETH-USD")], &[btc()])
                .unwrap_err()
                .contains("lists no ETH-USD")
        );
        assert!(resolve(&[id("BTC-USD")], &[btc(), btc()]).is_err());
        assert!(resolve(&[id("BTC-USD"), id("BTC-USD")], &[btc()]).is_err());
    }
}
