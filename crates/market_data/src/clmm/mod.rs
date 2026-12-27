//! Concentrated-liquidity pools (Uniswap v3 and v4) drawn as books of levels.
//!
//! What the venues share: Uniswap's tick math ([`math`]), a pool's state
//! ([`pool`]), the book drawn from it ([`book`]), recording ([`venue`],
//! [`run`]), and replay ([`replay`]). Each venue says what it differs in
//! through [`venue::ClmmProtocol`]: decoding its own events into
//! [`PoolChange`]s, archiving them, reading its own state from the chain, and
//! naming its own pools.
pub(crate) mod abi;
pub(crate) mod address_pool;
pub(crate) mod book;
pub(crate) mod math;
pub(crate) mod pool;
pub(crate) mod replay;
pub(crate) mod run;
pub(crate) mod venue;

use num_bigint::BigUint;

/// One pool as its book is drawn: what it is called, the decimals that turn
/// raw amounts into base and quote, and how its swaps pay fees.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClmmMarket {
    pub instrument: String,
    pub base_decimals: u32,
    pub quote_decimals: u32,
    pub fees: Fees,
    pub tick_spacing: i32,
    /// The pool's price is `currency1` per `currency0`. The book inverts it
    /// so the named base is `currency1`.
    pub inverted: bool,
}

/// How a pool's swaps pay fees, in pips (millionths of the input).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fees {
    /// Uniswap v4: the LP fee, and on top of it the protocol's cut, which
    /// differs by direction.
    Univ4 { lp_fee: u32 },
    /// Uniswap v3: the pool's fee. The protocol takes its cut out of that
    /// fee, so a swapper pays the same whatever the cut is.
    Univ3 { fee: u32 },
    /// Aero Slipstream: dynamic swap fee read from `pool.fee()` at snapshot/verify
    /// time, carried in [`pool::PoolState::dynamic_fee_pips`] and falling back
    /// to `default_fee`.
    Slipstream { default_fee: u32 },
}

impl Fees {
    /// What selling `currency0` (zero for one) and buying it (one for zero)
    /// pay, given the pool's protocol fee and optional dynamic swap fee.
    pub(crate) fn swap_fees(
        &self,
        protocol_fee: u32,
        dynamic_fee_pips: Option<u32>,
    ) -> (u32, u32) {
        match *self {
            Self::Univ4 { lp_fee } => (
                monte_venues::univ4::zero_for_one_fee(protocol_fee, lp_fee),
                monte_venues::univ4::one_for_zero_fee(protocol_fee, lp_fee),
            ),
            Self::Univ3 { fee } => (fee, fee),
            Self::Slipstream { default_fee } => {
                let fee = dynamic_fee_pips.unwrap_or(default_fee);
                (fee, fee)
            }
        }
    }
}

/// What one event does to a pool, whichever venue logged it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PoolChange {
    /// A swap, from the swapper's side: positive amounts are what the
    /// swapper got. Then the pool's state after it.
    Swap {
        /// PoolManager's actual combined directional fee on v4.
        fee_pips: Option<u32>,
        amount0: i128,
        amount1: i128,
        sqrt_price_x96: BigUint,
        liquidity: u128,
        tick: i32,
    },
    /// Liquidity added (positive) or removed over `lower..upper`.
    Liquidity { lower: i32, upper: i32, delta: i128 },
    /// The protocol's cut changed.
    ProtocolFee(u32),
}

/// Where in the chain an event was logged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EventContext {
    pub timestamp_ns: u64,
    pub block_number: u64,
    pub transaction_index: u64,
    pub log_index: u64,
    pub transaction_hash: String,
}
