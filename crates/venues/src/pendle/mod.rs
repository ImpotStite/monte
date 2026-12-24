//! Pendle V2 AMM market identity and chain deployment addresses.
//!
//! Each Pendle market pairs a Principal Token (`PT`) with a Standardized Yield
//! token (`SY`), and shares an expiry with its paired Yield Token (`YT`) where
//! `1 PT + 1 YT = 1 accountingAsset = 1 / pyIndex SY`. Market fees depend on
//! time-to-expiry and factory router fee overrides, so state reads pass the
//! chain's `PendleRouterV4` address into `market.readState(router)`.
pub mod definition;

use crate::evm::chains::{
    ARBITRUM_CHAIN_ID, BASE_CHAIN_ID, BSC_CHAIN_ID, ETHEREUM_CHAIN_ID, HYPEREVM_CHAIN_ID,
    MONAD_CHAIN_ID, PLASMA_CHAIN_ID, ROBINHOOD_CHAIN_ID, XLAYER_CHAIN_ID, require_chain,
};

/// EVM mainnet chains with default Pendle V2 AMM deployments configured
/// (matching `PENDLELOB`'s supported chain set).
pub const SUPPORTED_CHAINS: &[u64] = &[
    ETHEREUM_CHAIN_ID,
    BSC_CHAIN_ID,
    MONAD_CHAIN_ID,
    XLAYER_CHAIN_ID,
    HYPEREVM_CHAIN_ID,
    ROBINHOOD_CHAIN_ID,
    BASE_CHAIN_ID,
    PLASMA_CHAIN_ID,
    ARBITRUM_CHAIN_ID,
];

/// Deterministic `PendleRouterV4` address across all supported Pendle EVM
/// chains (from `pendle-core-v2-public/deployments/*-core.json`).
pub const ROUTER_V4: &str = "0x888888888889758f76e7103c6cbf23abbf58f946";

/// Official Pendle `marketFactoryV6` on Ethereum mainnet (`chain_id = 1`).
pub const ETHEREUM_MARKET_FACTORY: &str = "0x6d247b1c044fa1e22e6b04fa9f71baf99eb29a9f";
/// Official Pendle market factories on Ethereum mainnet (`V6`..`V1`, newest first),
/// from `pendle-core-v2-public/deployments/1-core.json`.
pub const ETHEREUM_MARKET_FACTORIES: &[&str] = &[
    ETHEREUM_MARKET_FACTORY,
    "0x6fcf753f2c67b83f7b09746bbc4fa0047b35d050", // marketFactoryV5
    "0x3d75bd20c983edb5fd218a1b7e0024f1056c7a2f", // marketFactoryV4
    "0x1a6fcc85557bc4fb7b534ed835a03ef056552d52", // marketFactoryV3
    "0x27b1dacd74688af24a64bd3c9c1b143118740784", // marketFactory
];

/// Official Pendle `marketFactoryV6` on BNB Smart Chain (`chain_id = 56`).
pub const BSC_MARKET_FACTORY: &str = "0x80ce46449df1c977f6ba60495125ce282f83ddfb";
/// Official Pendle market factories on BNB Smart Chain (`V6`..`V1`, newest first),
/// from `pendle-core-v2-public/deployments/56-core.json`.
pub const BSC_MARKET_FACTORIES: &[&str] = &[
    BSC_MARKET_FACTORY,
    "0x7c7f73f7a320364dbb3c9aaa9bccd402040ee0f9", // marketFactoryV5
    "0x7d20e644d2a9e149e5be9be9ad2ab243a7835d37", // marketFactoryV4
    "0xc40febf5a33b8c92b187d9be0fd3fe0ac2e4b07c", // marketFactoryV3
    "0x2bea6bfd8fbff45aa2a893eb3b6d85d10efcc70e", // marketFactory
];

/// Official Pendle `marketFactoryV6` on Monad mainnet (`chain_id = 143`),
/// from `pendle-core-v2-public/deployments/143-core.json`.
pub const MONAD_MARKET_FACTORY: &str = "0xa3cb62a49b66eb2536cf6f3c7ac82293784888a3";
/// Official Pendle market factories on Monad mainnet (`V6`).
pub const MONAD_MARKET_FACTORIES: &[&str] = &[MONAD_MARKET_FACTORY];

/// Official Pendle `PendleRouterV4` on Monad mainnet (`chain_id = 143`).
pub const MONAD_ROUTER: &str = ROUTER_V4;

/// Official Pendle `marketFactoryV6` on X Layer (`chain_id = 196`),
/// from `pendle-core-v2-public/deployments/196-core.json`.
pub const XLAYER_MARKET_FACTORY: &str = "0x544bf81c855ae84c1e8b65d5e38770898d01eee2";
/// Official Pendle market factories on X Layer (`V6`).
pub const XLAYER_MARKET_FACTORIES: &[&str] = &[XLAYER_MARKET_FACTORY];

/// Official Pendle `marketFactoryV6` on HyperEVM (`chain_id = 999`).
pub const HYPEREVM_MARKET_FACTORY: &str = "0xb5cd902cbef8461b8d6fa852f93784f090fd7beb";
/// Official Pendle market factories on HyperEVM (`V6`, `V5`, newest first),
/// from `pendle-core-v2-public/deployments/999-core.json`.
pub const HYPEREVM_MARKET_FACTORIES: &[&str] = &[
    HYPEREVM_MARKET_FACTORY,
    "0x44a2ddf5339ffde8c23af4099a64def59b11b128", // marketFactoryV5
];

/// Official Pendle `marketFactoryV6` on Robinhood Chain (`chain_id = 4663`),
/// from `pendle-core-v2-public/deployments/4663-core.json`.
pub const ROBINHOOD_MARKET_FACTORY: &str = "0x544bf81c855ae84c1e8b65d5e38770898d01eee2";
/// Official Pendle market factories on Robinhood Chain (`V6`).
pub const ROBINHOOD_MARKET_FACTORIES: &[&str] = &[ROBINHOOD_MARKET_FACTORY];

/// Official Pendle `marketFactoryV6` on Base mainnet (`chain_id = 8453`).
pub const BASE_MARKET_FACTORY: &str = "0x81e80a50e56d10c501ff17b5fe2f662bd9ea4590";
/// Official Pendle market factories on Base mainnet (`V6`, `V5`, newest first),
/// from `pendle-core-v2-public/deployments/8453-core.json`.
pub const BASE_MARKET_FACTORIES: &[&str] = &[
    BASE_MARKET_FACTORY,
    "0x59968008a703dc13e6beaeced644bdce4ee45d13", // marketFactoryV5
];

/// Official Pendle `marketFactoryV6` on Plasma (`chain_id = 9745`).
pub const PLASMA_MARKET_FACTORY: &str = "0x84a240fa784e7f03cb99ba3716065961c5d0d531";
/// Official Pendle market factories on Plasma (`V6`, `V5`, newest first),
/// from `pendle-core-v2-public/deployments/9745-core.json`.
pub const PLASMA_MARKET_FACTORIES: &[&str] = &[
    PLASMA_MARKET_FACTORY,
    "0x28de02ac3c3f5ef427e55c321f73fdc7f192e8e4", // marketFactoryV5
];

/// Official Pendle `marketFactoryV6` on Arbitrum One (`chain_id = 42161`).
pub const ARBITRUM_MARKET_FACTORY: &str = "0x49f2f7002669e0e4425fa0203975625ab4af3143";
/// Official Pendle market factories on Arbitrum One (`V6`..`V1`, newest first),
/// from `pendle-core-v2-public/deployments/42161-core.json`.
pub const ARBITRUM_MARKET_FACTORIES: &[&str] = &[
    ARBITRUM_MARKET_FACTORY,
    "0xd29e76c6f15ada0150d10a1d3f45accd2098283b", // marketFactoryV5
    "0xd9f5e9589016da862d2abce980a5a5b99a94f3e8", // marketFactoryV4
    "0x2fcb47b58350cd377f94d3821e7373df60bd9ced", // marketFactoryV3
    "0xf5a7de2d276dbda3eef1b62a9e718eff4d29ddc8", // marketFactory
];

/// Official Pendle `PendleMarketFactory` allowlist configured for `chain_id`
/// (ordered newest-first, starting with `marketFactoryV6`).
pub fn factories(chain_id: u64) -> Result<&'static [&'static str], String> {
    let chain = require_chain(definition::VENUE, chain_id)?;
    if chain.pendle_market_factories.is_empty() {
        return Err(format!(
            "{} on chain {chain_id} ({}) has no default market factory configured",
            definition::VENUE,
            chain.name
        ));
    }
    Ok(chain.pendle_market_factories)
}

/// Primary (latest) Pendle `PendleMarketFactory` address configured for `chain_id`.
pub fn factory(chain_id: u64) -> Result<&'static str, String> {
    factories(chain_id).map(|list| list[0])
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
