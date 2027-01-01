//! Crystal singleton-contract market data, normalized order-by-order.
//!
//! Per-order events are decoded from the on-chain `OrdersUpdated` and `Fill`
//! logs (each carries the maker order id); the aggregate `Trade` log is dropped
//! in favor of per-`Fill` trades. Replay seeds from periodic per-order snapshots
//! reconstructed by walking the contract's FIFO order queues. Only CLOB orders
//! are event tracked, so any AMM depth is not represented.
mod archive;
mod decode;
mod event_book;
mod event_seed;
mod normalize;
mod order_events;
pub(crate) mod replay;
mod seed;
mod store;
mod venue;

pub use archive::run_from_env;
pub use decode::{decode_snapshot, snapshot_call};

use crate::recorder_common::{ConfiguredMarket, validate_market_address, validate_markets};
use anyhow::{Context, Result, ensure};
use monte_venues::crystal::definition::MarketDefinition;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CrystalMarket {
    pub symbol: String,
    pub address: String,
    pub base_decimals: u8,
    pub quote_decimals: u8,
    /// Decimal integer, as returned by getMarket.
    pub scale_factor: String,
    /// Tick traversal distance. Must not exceed the current bid tick index.
    pub distance: u64,
    pub max_levels: u64,
}

/// How far recording walks the router's book for a seed or snapshot. These
/// are recording settings, not facts about a market, so they come from the
/// environment (`CRYSTAL_DISTANCE`, `CRYSTAL_MAX_LEVELS`) with these defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WalkLimits {
    pub distance: u64,
    pub max_levels: u64,
}

impl Default for WalkLimits {
    fn default() -> Self {
        Self {
            distance: 100,
            max_levels: 100,
        }
    }
}

impl WalkLimits {
    pub(crate) fn from_env() -> Result<Self> {
        let read = |name: &str, default: u64| -> Result<u64> {
            std::env::var(name).map_or(Ok(default), |value| {
                value
                    .trim()
                    .parse()
                    .with_context(|| format!("invalid {name}"))
            })
        };
        let defaults = Self::default();
        Ok(Self {
            distance: read("CRYSTAL_DISTANCE", defaults.distance)?,
            max_levels: read("CRYSTAL_MAX_LEVELS", defaults.max_levels)?,
        })
    }
}

impl CrystalMarket {
    /// The market a resolved definition describes, walked within `limits`.
    pub(crate) fn from_definition(
        definition: &MarketDefinition,
        limits: &WalkLimits,
    ) -> Result<Self> {
        let decimals = |value: u32| u8::try_from(value).context("Crystal decimals exceed 38");
        let market = Self {
            symbol: definition.symbol().to_owned(),
            address: definition.market_address.clone(),
            base_decimals: decimals(definition.base_decimals)?,
            quote_decimals: decimals(definition.quote_decimals)?,
            scale_factor: definition.scale_factor.clone(),
            distance: limits.distance,
            max_levels: limits.max_levels,
        };
        market.validate()?;
        Ok(market)
    }

    pub fn instrument(&self) -> String {
        format!("CRYSTAL.{}", self.symbol)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.symbol.is_empty()
                && self
                    .symbol
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()),
            "Crystal symbol must contain uppercase letters or digits"
        );
        validate_market_address("Crystal", &self.address)?;
        ensure!(
            self.base_decimals <= 38 && self.quote_decimals <= 38,
            "Crystal decimals exceed 38"
        );
        ensure!(
            self.scale_factor
                .parse::<u128>()
                .context("invalid Crystal scale_factor")?
                > 0,
            "Crystal scale_factor must be positive"
        );
        ensure!(
            self.distance > 0 && self.max_levels > 0,
            "Crystal distance and max_levels must be positive"
        );
        Ok(())
    }

    pub(crate) fn price(&self, raw: u128) -> f64 {
        raw as f64 * 10_f64.powi(self.base_decimals as i32 - self.quote_decimals as i32)
            / self.scale_factor.parse::<u128>().expect("validated scale") as f64
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CrystalConfig {
    pub router_address: String,
    pub markets: Vec<CrystalMarket>,
}

impl CrystalConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read(path)
            .with_context(|| format!("failed to read Crystal config {}", path.display()))?;
        let config: Self = serde_json::from_slice(&raw)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        validate_market_address("Crystal", &self.router_address)?;
        validate_markets("Crystal", &self.markets)
    }
}

impl ConfiguredMarket for CrystalMarket {
    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn validate(&self) -> Result<()> {
        CrystalMarket::validate(self)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "recorder_tests.rs"]
mod recorder_tests;
