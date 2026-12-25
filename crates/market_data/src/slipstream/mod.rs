//! Aerodrome / Velodrome Slipstream CLMM pools as a level venue.
//!
//! Each pool is its own contract (sharing `Swap`/`Mint`/`Burn` logs and bit-level
//! `slot0`/`liquidity`/`ticks` packing with Uniswap v3, while storing state at
//! slots that depend on the pool's factory, see [`monte_venues::slipstream::storage`],
//! and updating `fee()`/`unstakedFee()` dynamically via `swapFeeManager`).
//! Book drawing, recording, backfill, and replay reuse [`crate::clmm`] and
//! [`crate::univ3`] primitives.
pub(crate) mod chain;
pub(crate) mod protocol;
mod store;

pub(crate) use protocol::Slipstream;

/// Record the Slipstream pools listed in the recorded instruments file.
pub async fn run_from_env() -> anyhow::Result<()> {
    crate::clmm::run::run_pools::<Slipstream>().await
}

use crate::clmm::{ClmmMarket, Fees};
use anyhow::{Result, anyhow, ensure};
use monte_venues::slipstream::{PoolStorageLayout, definition::MarketDefinition, storage};

/// One Slipstream pool, as recording and replay read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SlipstreamMarket {
    pub chain_id: u64,
    pub instrument: String,
    pub symbol: String,
    pub pool_address: String,
    /// Where the pool contract keeps its state, by the factory that deployed it.
    pub storage: PoolStorageLayout,
    pub base_decimals: u32,
    pub quote_decimals: u32,
    pub fee: u32,
    pub unstaked_fee: u32,
    pub tick_spacing: i32,
    pub inverted: bool,
}

impl SlipstreamMarket {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        ensure!(
            definition.base_decimals <= 38 && definition.quote_decimals <= 38,
            "SLIPSTREAM {} has decimals beyond 38",
            definition.instrument
        );
        ensure!(
            definition.tick_spacing > 0,
            "SLIPSTREAM {} has tick spacing {}",
            definition.instrument,
            definition.tick_spacing
        );
        Ok(Self {
            chain_id: definition.chain_id,
            instrument: definition.instrument.clone(),
            symbol: definition.symbol().to_owned(),
            pool_address: definition.pool_address.to_ascii_lowercase(),
            storage: storage(definition.chain_id, &definition.factory).map_err(|err| anyhow!(err))?,
            base_decimals: definition.base_decimals,
            quote_decimals: definition.quote_decimals,
            fee: definition.fee,
            unstaked_fee: definition.unstaked_fee,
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
            fees: Fees::Slipstream {
                default_fee: self.fee,
            },
            inverted: self.inverted,
        }
    }
}
