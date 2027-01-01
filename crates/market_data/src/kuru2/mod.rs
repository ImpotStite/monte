//! KURU2: Kuru's second-generation spot orderbooks, normalized order-by-order.
//!
//! Each market is an OrderBook proxy that reports its book in two packed events:
//! `BookUpdatesPacked` (orders resting and leaving without a trade) and
//! `TradesPacked` (maker fills, which are the only record of fill-induced
//! depth changes). Passive liquidity bands add depth at two prices per band,
//! reported by `PassiveBandUpdated`. Decoding lives in
//! [`monte_venues::kuru2::packed`], shared with order entry.
//!
//! The contract has no per-order book view, so the book is rebuilt from events
//! alone: from the market's deployment for a fresh archive, else from the
//! archive's newest snapshot. `getL2Book` is the per-window check.
mod archive;
mod book;
mod chain;
mod events;
mod passive;
pub(crate) mod replay;
mod store;
mod venue;

pub use archive::run_from_env;

use crate::recorder_common::{ConfiguredMarket, validate_market_address, validate_markets};
use anyhow::{Context, Result, ensure};
use monte_venues::kuru2::definition::MarketDefinition;
use monte_venues::kuru2::quote::QuoteScales;
use serde::{Deserialize, Serialize};
use std::path::Path;

/// One market. Recording builds it from the definition it resolves on chain;
/// replay from a segment's definition, or for segments recorded before
/// definitions, from its market directory's sidecar, which holds this shape.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Kuru2Market {
    /// Uppercase letters and digits, for example `MONUSDC`.
    pub symbol: String,
    pub address: String,
    pub base_decimals: u8,
    pub quote_decimals: u8,
    /// Raw price units per quote unit per base unit.
    pub price_precision: u64,
    /// Raw size units per base unit. Decimal string: it is a `uint96`.
    pub size_precision: String,
    pub tick_size: u64,
    pub passive_spread_ticks: u64,
}

impl Kuru2Market {
    /// The market a resolved definition describes.
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        let decimals = |value: u32| u8::try_from(value).context("KURU2 decimals exceed 38");
        let market = Self {
            symbol: definition.symbol().to_owned(),
            address: definition.market_address.clone(),
            base_decimals: decimals(definition.base_decimals)?,
            quote_decimals: decimals(definition.quote_decimals)?,
            price_precision: definition.price_precision,
            size_precision: definition.size_precision.clone(),
            tick_size: definition.tick_size,
            passive_spread_ticks: definition.passive_spread_ticks,
        };
        market.validate()?;
        Ok(market)
    }

    pub fn instrument(&self) -> String {
        format!("KURU2.{}", self.symbol)
    }

    pub(crate) fn size_precision(&self) -> u128 {
        self.size_precision
            .parse()
            .expect("validated KURU2 size_precision")
    }

    pub(crate) fn price(&self, raw: u64) -> f64 {
        raw as f64 / self.price_precision as f64
    }

    pub(crate) fn size(&self, raw: u128) -> f64 {
        raw as f64 / self.size_precision() as f64
    }

    /// The market's quote conversion, shared with order entry.
    pub(crate) fn quote_scales(&self) -> QuoteScales {
        QuoteScales::new(
            self.price_precision,
            self.size_precision(),
            u32::from(self.quote_decimals),
        )
    }

    /// Raw base atoms per raw order-size unit.
    pub(crate) fn base_size_multiplier(&self) -> u128 {
        10u128.pow(u32::from(self.base_decimals)) / self.size_precision()
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.symbol.is_empty()
                && self
                    .symbol
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()),
            "KURU2 symbol must contain uppercase letters or digits"
        );
        validate_market_address("KURU2", &self.address)?;
        ensure!(
            self.base_decimals <= 38 && self.quote_decimals <= 38,
            "KURU2 decimals exceed 38"
        );
        ensure!(
            self.price_precision > 0 && self.tick_size > 0,
            "KURU2 price_precision and tick_size must be positive"
        );
        let size_precision: u128 = self
            .size_precision
            .parse()
            .context("invalid KURU2 size_precision")?;
        ensure!(
            size_precision > 0 && 10u128.pow(u32::from(self.base_decimals)) % size_precision == 0,
            "KURU2 size_precision must divide 10^base_decimals"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Kuru2Config {
    pub markets: Vec<Kuru2Market>,
}

impl Kuru2Config {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read(path)
            .with_context(|| format!("failed to read KURU2 config {}", path.display()))?;
        let config: Self = serde_json::from_slice(&raw)
            .with_context(|| format!("failed to parse KURU2 config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        validate_markets("KURU2", &self.markets)
    }
}

impl ConfiguredMarket for Kuru2Market {
    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn validate(&self) -> Result<()> {
        Kuru2Market::validate(self)
    }
}

#[cfg(test)]
mod tests;
