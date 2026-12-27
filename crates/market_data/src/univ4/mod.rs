//! Uniswap v4 pools on Monad as a level venue.
//!
//! A pool has no orders, only a price and the liquidity positions around it,
//! so its book is drawn from it, as for every concentrated-liquidity pool: see
//! [`crate::clmm::book`] and `docs/venues/market-data/univ4.md`.
//!
//! The archive keeps the pool manager's events as they were logged, and a
//! snapshot of the pool's full state every minute; replay and the live stream
//! both draw the book from those with [`crate::clmm::book::PoolBook`], so
//! changing how the book is drawn needs no new recording.
mod chain;
mod events;
pub(crate) mod protocol;
mod store;

pub(crate) use protocol::Univ4;

/// Record the pools the recorded instruments file lists: see
/// [`crate::clmm::run::run_pools`].
pub async fn run_from_env() -> anyhow::Result<()> {
    crate::clmm::run::run_pools::<Univ4>().await
}

pub(crate) use crate::clmm::EventContext;
use crate::clmm::{ClmmMarket, Fees};
use monte_venues::evm::hex::parse_hash32;
use monte_venues::univ4::definition::MarketDefinition;
use anyhow::{Context, Result, ensure};

/// One pool, as recording and replay read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Univ4Market {
    /// `UNIV4.<symbol>`.
    pub instrument: String,
    pub symbol: String,
    pub chain_id: u64,
    pub pool_manager: String,
    /// The pool ID, lowercase hex: the market's directory in the archive.
    pub pool_id: String,
    pub pool: [u8; 32],
    pub base_decimals: u32,
    pub quote_decimals: u32,
    /// The LP fee, in pips.
    pub lp_fee: u32,
    pub tick_spacing: i32,
    /// The named base is `currency1`. Decimals stay in key order; the book flips.
    pub inverted: bool,
}

impl Univ4Market {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        ensure!(
            definition.base_decimals <= 38 && definition.quote_decimals <= 38,
            "UNIV4 {} has decimals beyond 38",
            definition.instrument
        );
        Ok(Self {
            instrument: definition.instrument.clone(),
            symbol: definition.symbol().to_owned(),
            chain_id: definition.chain_id,
            pool_manager: definition.pool_manager.to_ascii_lowercase(),
            pool_id: definition.pool_id.to_ascii_lowercase(),
            pool: parse_hash32(&definition.pool_id)
                .with_context(|| format!("invalid UNIV4 pool ID {}", definition.pool_id))?,
            base_decimals: definition.base_decimals,
            quote_decimals: definition.quote_decimals,
            lp_fee: definition.fee,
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
            fees: Fees::Univ4 {
                lp_fee: self.lp_fee,
            },
            inverted: self.inverted,
        }
    }
}
