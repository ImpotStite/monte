//! Aerodrome / Velodrome Slipstream CLMM pool identity and storage layout.
//!
//! Slipstream pools match Uniswap v3's `Swap`/`Mint`/`Burn` logs and bit-level
//! `slot0` / `liquidity` / `ticks` word packing, but store them at slots that
//! depend on the factory's version (`(6, 16, 17, 18)` for Aerodrome's on Base,
//! `(6, 13, 14, 15)` for Aero's on Base and Elysium), key
//! factory `getPool` by `int24 tickSpacing` rather than `uint24 fee`, and
//! support dynamic swap fees (`swapFeeManager`) plus `unstakedFee()`.
pub mod definition;

pub use crate::univ3::{PoolStorageLayout, Slot0, slot, tick_bitmap_slot_at, tick_slot_at};

/// Aerodrome Slipstream (`CLPool`) storage slots on Base (`8453`)
/// (slots `11..14` hold gauge reward fields; `15` holds `stakedLiquidity`, `16` total active `liquidity`).
pub const BASE_SLIPSTREAM_STORAGE: PoolStorageLayout = PoolStorageLayout {
    slot0: 6,
    liquidity: 16,
    ticks: 17,
    tick_bitmap: 18,
};

/// Aerodrome Slipstream (`CLPool`) storage slots verified on Elysium (`99901`)
/// (`slot 12` holds `stakedLiquidity`; `slot 13` holds total active `liquidity`).
pub const ELYSIUM_SLIPSTREAM_STORAGE: PoolStorageLayout = PoolStorageLayout {
    slot0: 6,
    liquidity: 13,
    ticks: 14,
    tick_bitmap: 15,
};

/// Default Slipstream CLFactory on Base mainnet (chain 8453).
pub const BASE_FACTORY: &str = "0x5e7bb104d84c7cb9b682aac2f3d509f5f406809a";

/// Default Slipstream CLFactory on Elysium (chain 99901).
pub const ELYSIUM_FACTORY: &str = "0xefd7a089d3057f05189b05f74ffcf30610c42891";

/// Aero's CLFactory on Base mainnet, which deploys pools since Aerodrome became
/// Aero in October 2026. Pools opt in to it with `factory_address`.
pub const BASE_AERO_FACTORY: &str = "0x9cb220581b91b0c83223012fe69688b92ad07a76";

/// Slipstream `CLFactory` address configured for `chain_id`.
pub fn factory(chain_id: u64) -> Result<&'static str, String> {
    let chain = crate::clmm::require_chain(definition::VENUE, chain_id)?;
    chain.slipstream_factory.ok_or_else(|| {
        format!(
            "{} on chain {chain_id} ({}) has no default factory configured",
            definition::VENUE,
            chain.name
        )
    })
}

/// `CLPool` storage slot layout of the pools `factory` deploys on `chain_id`:
/// the chain's own, except that Aero's pools on Base use the layout Elysium's do.
pub fn storage(chain_id: u64, factory: &str) -> Result<PoolStorageLayout, String> {
    let chain = crate::clmm::require_chain(definition::VENUE, chain_id)?;
    if chain_id == crate::evm::chains::BASE_CHAIN_ID
        && factory.eq_ignore_ascii_case(BASE_AERO_FACTORY)
    {
        return Ok(ELYSIUM_SLIPSTREAM_STORAGE);
    }
    chain.slipstream_storage.ok_or_else(|| {
        format!(
            "{} on chain {chain_id} ({}) has no storage layout configured",
            definition::VENUE,
            chain.name
        )
    })
}
