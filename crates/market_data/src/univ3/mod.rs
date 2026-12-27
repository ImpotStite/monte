//! Uniswap v3 pools on supported EVM chains as a level venue.
//!
//! Each pool is its own contract. Its book is drawn from its liquidity as
//! for every concentrated-liquidity pool: see [`crate::clmm::book`] and
//! `docs/venues/market-data/univ3.md`. The archive keeps the pool's events as
//! logged and its whole state every minute; replay and the live stream both
//! draw the book from those.
pub(crate) mod chain;
pub(crate) mod events;
pub(crate) mod protocol;
pub(crate) mod store;

pub(crate) use protocol::Univ3;

/// Record the pools the recorded instruments file lists: see
/// [`crate::clmm::run::run_pools`].
pub async fn run_from_env() -> anyhow::Result<()> {
    crate::clmm::run::run_pools::<Univ3>().await
}

use crate::clmm::{ClmmMarket, Fees};
use monte_venues::univ3::definition::MarketDefinition;
use anyhow::{Result, ensure};

/// One pool, as recording and replay read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Univ3Market {
    /// `UNIV3.<symbol>`.
    pub instrument: String,
    pub symbol: String,
    pub chain_id: u64,
    /// The pool, lowercase hex: the market's directory in the archive.
    pub pool_address: String,
    pub base_decimals: u32,
    pub quote_decimals: u32,
    /// The pool's fee, in pips.
    pub fee: u32,
    pub tick_spacing: i32,
    /// The named base is `token1`. Decimals stay in pool order; the book flips.
    pub inverted: bool,
}

impl Univ3Market {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        ensure!(
            definition.base_decimals <= 38 && definition.quote_decimals <= 38,
            "UNIV3 {} has decimals beyond 38",
            definition.instrument
        );
        ensure!(
            definition.tick_spacing > 0,
            "UNIV3 {} has tick spacing {}",
            definition.instrument,
            definition.tick_spacing
        );
        Ok(Self {
            instrument: definition.instrument.clone(),
            symbol: definition.symbol().to_owned(),
            chain_id: definition.chain_id,
            pool_address: definition.pool_address.to_ascii_lowercase(),
            base_decimals: definition.base_decimals,
            quote_decimals: definition.quote_decimals,
            fee: definition.fee,
            tick_spacing: definition.tick_spacing,
            inverted: definition.inverted,
        })
    }

    /// The pool as its book is drawn.
    pub(crate) fn clmm(&self) -> ClmmMarket {
        ClmmMarket {
            instrument: self.instrument.clone(),
            base_decimals: self.base_decimals,
            quote_decimals: self.quote_decimals,
            tick_spacing: self.tick_spacing,
            fees: Fees::Univ3 { fee: self.fee },
            inverted: self.inverted,
        }
    }
}
