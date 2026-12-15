//! Pendle V2 AMM market identity and chain deployment addresses.
//!
//! Each Pendle market pairs a Principal Token (`PT`) with a Standardized Yield
//! token (`SY`), and shares an expiry with its paired Yield Token (`YT`) where
//! `1 PT + 1 YT = 1 accountingAsset = 1 / pyIndex SY`. Market fees depend on
//! time-to-expiry and factory router fee overrides, so state reads pass the
//! chain's `PendleRouterV4` address into `market.readState(router)`.
pub mod definition;

use crate::evm::chains::require_chain;

/// Official Pendle `marketFactoryV6` on Monad mainnet (`chain_id = 143`),
/// from `pendle-core-v2-public/deployments/143-core.json`.
pub const MONAD_MARKET_FACTORY: &str = "0xa3cb62a49b66eb2536cf6f3c7ac82293784888a3";

/// Official Pendle `PendleRouterV4` on Monad mainnet (`chain_id = 143`).
pub const MONAD_ROUTER: &str = "0x888888888889758f76e7103c6cbf23abbf58f946";

/// Default Pendle `PendleMarketFactory` address configured for `chain_id`.
pub fn factory(chain_id: u64) -> Result<&'static str, String> {
    let chain = require_chain(definition::VENUE, chain_id)?;
    chain.pendle_market_factory.ok_or_else(|| {
        format!(
            "{} on chain {chain_id} ({}) has no default market factory configured",
            definition::VENUE,
            chain.name
        )
    })
}

/// Default Pendle `PendleRouterV4` address configured for `chain_id`.
pub fn router(chain_id: u64) -> Result<&'static str, String> {
    let chain = require_chain(definition::VENUE, chain_id)?;
    chain.pendle_router.ok_or_else(|| {
        format!(
            "{} on chain {chain_id} ({}) has no default router configured",
            definition::VENUE,
            chain.name
        )
    })
}
