//! Shared EVM chain metadata registry: chain IDs, native gas tokens, gas
//! billing semantics, RPC environment variable names, and known CLMM contract
//! deployments.

use crate::evm::market_definition::{NATIVE_DECIMALS, NATIVE_SYMBOL};

/// Ethereum mainnet's chain ID.
pub const ETHEREUM_CHAIN_ID: u64 = 1;

/// Monad mainnet's chain ID.
pub const MONAD_CHAIN_ID: u64 = 143;

/// Monad testnet's chain ID.
pub const MONAD_TESTNET_CHAIN_ID: u64 = 10_143;

/// HyperEVM mainnet's chain ID.
pub const HYPEREVM_CHAIN_ID: u64 = 999;

/// Base mainnet's chain ID.
pub const BASE_CHAIN_ID: u64 = 8453;

/// Arbitrum One's chain ID.
pub const ARBITRUM_CHAIN_ID: u64 = 42161;

/// Elysium chain ID.
pub const ELYSIUM_CHAIN_ID: u64 = 99901;

/// Ethereum mainnet's wrapped native token (`WETH`).
pub const ETHEREUM_WRAPPED_NATIVE: &str = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2";

/// The chain's wrapped native token, WMON, named for the native token, as
/// Crystal names it: a WMON pool and a native MON pool trade the same thing.
pub const MONAD_WRAPPED_NATIVE: &str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";

/// HyperEVM's wrapped native token (`WHYPE`).
pub const HYPEREVM_WRAPPED_NATIVE: &str = "0x5555555555555555555555555555555555555555";

/// Base mainnet's wrapped native token (`WETH`).
pub const BASE_WRAPPED_NATIVE: &str = "0x4200000000000000000000000000000000000006";

/// Arbitrum One's wrapped native token (`WETH`).
pub const ARBITRUM_WRAPPED_NATIVE: &str = "0x82af49447d8a07e3bd95bd0d56f35241523fbab1";

/// Elysium's wrapped native token (`WHYPE`).
pub const ELYSIUM_WRAPPED_NATIVE: &str = "0xba876237b0f021a6c6d852d6c26e107997cc5e81";

/// Static chain metadata for EVM venues, gas accounting, CLMM naming, and RPC
/// selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainSpec {
    pub chain_id: u64,
    pub name: &'static str,
    pub is_testnet: bool,
    /// True on Monad-family chains, which bill transactions by `gas_limit`
    /// rather than `gasUsed`.
    pub bills_gas_limit: bool,
    pub native_symbol: &'static str,
    pub native_decimals: u32,
    pub wrapped_native: Option<&'static str>,
    pub univ3_factory: Option<&'static str>,
    pub univ4_pool_manager: Option<&'static str>,
    pub slipstream_factory: Option<&'static str>,
    pub slipstream_storage: Option<crate::univ3::PoolStorageLayout>,
    pub pendle_market_factory: Option<&'static str>,
    pub pendle_router: Option<&'static str>,
    pub pendle_limit_router: Option<&'static str>,
    pub http_rpc_env: &'static str,
    pub ws_rpc_env: &'static str,
    pub default_http_rpc: Option<&'static str>,
    pub default_ws_rpc: Option<&'static str>,
}

/// Known EVM chains with gas billing, RPC, and CLMM deployment metadata.
pub const KNOWN_CHAINS: &[ChainSpec] = &[
    ChainSpec {
        chain_id: ETHEREUM_CHAIN_ID,
        name: "Ethereum",
        is_testnet: false,
        bills_gas_limit: false,
        native_symbol: "ETH",
        native_decimals: 18,
        wrapped_native: Some(ETHEREUM_WRAPPED_NATIVE),
        univ3_factory: Some("0x1f98431c8ad98523631ae4a59f267346ea31f984"),
        univ4_pool_manager: Some("0x000000000004444c5dc75cb358380d2e3de08a90"),
        slipstream_factory: None,
        slipstream_storage: None,
        pendle_market_factory: None,
        pendle_router: None,
        pendle_limit_router: Some(crate::pendle_lob::LIMIT_ROUTER),
        http_rpc_env: "ETHEREUM_RPC_URL",
        ws_rpc_env: "ETHEREUM_RPC_WEBSOCKET_URL",
        default_http_rpc: Some("https://ethereum-rpc.publicnode.com"),
        default_ws_rpc: None,
    },
    ChainSpec {
        chain_id: MONAD_CHAIN_ID,
        name: "Monad",
        is_testnet: false,
        bills_gas_limit: true,
        native_symbol: NATIVE_SYMBOL,
        native_decimals: NATIVE_DECIMALS,
        wrapped_native: Some(MONAD_WRAPPED_NATIVE),
        univ3_factory: Some("0x204faca1764b154221e35c0d20abb3c525710498"),
        univ4_pool_manager: Some("0x188d586ddcf52439676ca21a244753fa19f9ea8e"),
        slipstream_factory: None,
        slipstream_storage: None,
        pendle_market_factory: Some(crate::pendle::MONAD_MARKET_FACTORY),
        pendle_router: Some(crate::pendle::MONAD_ROUTER),
        pendle_limit_router: Some(crate::pendle_lob::LIMIT_ROUTER),
        http_rpc_env: "RPC_URL",
        ws_rpc_env: "RPC_WEBSOCKET_URL",
        default_http_rpc: Some("https://rpc.monad.xyz"),
        default_ws_rpc: Some("wss://rpc.monad.xyz"),
    },
    ChainSpec {
        chain_id: MONAD_TESTNET_CHAIN_ID,
        name: "Monad Testnet",
        is_testnet: true,
        bills_gas_limit: true,
        native_symbol: NATIVE_SYMBOL,
        native_decimals: NATIVE_DECIMALS,
        wrapped_native: None,
        univ3_factory: None,
        univ4_pool_manager: None,
        slipstream_factory: None,
        slipstream_storage: None,
        pendle_market_factory: None,
        pendle_router: None,
        pendle_limit_router: None,
        http_rpc_env: "MONAD_TESTNET_RPC_URL",
        ws_rpc_env: "MONAD_TESTNET_RPC_WEBSOCKET_URL",
        default_http_rpc: Some("https://testnet-rpc.monad.xyz"),
        default_ws_rpc: Some("wss://testnet-rpc.monad.xyz"),
    },
    ChainSpec {
        chain_id: HYPEREVM_CHAIN_ID,
        name: "HyperEVM",
        is_testnet: false,
        bills_gas_limit: false,
        native_symbol: "HYPE",
        native_decimals: 18,
        wrapped_native: Some(HYPEREVM_WRAPPED_NATIVE),
        univ3_factory: Some("0xf0db7b58379503491d857db50ac9ece64c653918"),
        univ4_pool_manager: Some("0x12d4fd9c5dedd00ab8a0bce2cf0167bbf94b6b1f"),
        slipstream_factory: None,
        slipstream_storage: None,
        pendle_market_factory: None,
        pendle_router: None,
        pendle_limit_router: Some(crate::pendle_lob::LIMIT_ROUTER),
        http_rpc_env: "HYPEREVM_RPC_URL",
        ws_rpc_env: "HYPEREVM_RPC_WEBSOCKET_URL",
        default_http_rpc: Some("https://rpc.hyperliquid.xyz/evm"),
        default_ws_rpc: None,
    },
    ChainSpec {
        chain_id: BASE_CHAIN_ID,
        name: "Base",
        is_testnet: false,
        bills_gas_limit: false,
        native_symbol: "ETH",
        native_decimals: 18,
        wrapped_native: Some(BASE_WRAPPED_NATIVE),
        univ3_factory: Some("0x33128a8fc17869897dce68ed026d694621f6fdfd"),
        univ4_pool_manager: Some("0x498581ff718922c3f8e6a244956af099b2652b2b"),
        slipstream_factory: Some(crate::slipstream::BASE_FACTORY),
        slipstream_storage: Some(crate::slipstream::BASE_SLIPSTREAM_STORAGE),
        pendle_market_factory: None,
        pendle_router: None,
        pendle_limit_router: Some(crate::pendle_lob::LIMIT_ROUTER),
        http_rpc_env: "BASE_RPC_URL",
        ws_rpc_env: "BASE_RPC_WEBSOCKET_URL",
        default_http_rpc: Some("https://mainnet.base.org"),
        default_ws_rpc: None,
    },
    ChainSpec {
        chain_id: ARBITRUM_CHAIN_ID,
        name: "Arbitrum One",
        is_testnet: false,
        bills_gas_limit: false,
        native_symbol: "ETH",
        native_decimals: 18,
        wrapped_native: Some(ARBITRUM_WRAPPED_NATIVE),
        univ3_factory: Some("0x1f98431c8ad98523631ae4a59f267346ea31f984"),
        univ4_pool_manager: Some("0x360e68faccca8ca495c1b759fd9eee466db9fb32"),
        slipstream_factory: None,
        slipstream_storage: None,
        pendle_market_factory: None,
        pendle_router: None,
        pendle_limit_router: Some(crate::pendle_lob::LIMIT_ROUTER),
        http_rpc_env: "ARBITRUM_RPC_URL",
        ws_rpc_env: "ARBITRUM_RPC_WEBSOCKET_URL",
        default_http_rpc: Some("https://arb1.arbitrum.io/rpc"),
        default_ws_rpc: None,
    },
    ChainSpec {
        chain_id: ELYSIUM_CHAIN_ID,
        name: "Elysium",
        is_testnet: false,
        bills_gas_limit: false,
        native_symbol: "HYPE",
        native_decimals: 18,
        wrapped_native: Some(ELYSIUM_WRAPPED_NATIVE),
        univ3_factory: Some("0x1707327f626496a7b5b3872e7e4d2879df7d7a9f"),
        univ4_pool_manager: Some("0xe2e105d3f7209a9da11f83ccf3e7398a753823f1"),
        slipstream_factory: Some(crate::slipstream::ELYSIUM_FACTORY),
        slipstream_storage: Some(crate::slipstream::ELYSIUM_SLIPSTREAM_STORAGE),
        pendle_market_factory: None,
        pendle_router: None,
        pendle_limit_router: None,
        http_rpc_env: "ELYSIUM_RPC_URL",
        ws_rpc_env: "ELYSIUM_RPC_WEBSOCKET_URL",
        default_http_rpc: Some("https://rpc.elysium.kinetiq.xyz"),
        default_ws_rpc: None,
    },
];

/// Look up static metadata for `chain_id`.
pub fn chain_spec(chain_id: u64) -> Option<&'static ChainSpec> {
    KNOWN_CHAINS.iter().find(|spec| spec.chain_id == chain_id)
}

/// Look up static metadata for `chain_id`, refusing unknown chains.
pub fn require_chain(venue: &str, chain_id: u64) -> Result<&'static ChainSpec, String> {
    chain_spec(chain_id).ok_or_else(|| {
        let supported: Vec<String> = KNOWN_CHAINS
            .iter()
            .map(|c| format!("{} ({})", c.name, c.chain_id))
            .collect();
        format!(
            "{venue} on chain {chain_id} is not supported: supported chains are {}",
            supported.join(", ")
        )
    })
}

/// Refuse a chain whose tokens and native gas asset this rule cannot name.
pub fn ensure_known_chain(venue: &str, chain_id: u64) -> Result<(), String> {
    require_chain(venue, chain_id).map(|_| ())
}

/// Whether `chain_id` bills transactions by `gas_limit` (Monad mainnet and
/// testnet) rather than standard EVM `gasUsed`.
pub fn bills_gas_limit(chain_id: u64) -> bool {
    chain_spec(chain_id).is_some_and(|spec| spec.bills_gas_limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monad_mainnet_and_testnet_bill_gas_limit_and_flag_testnet() {
        assert!(bills_gas_limit(MONAD_CHAIN_ID));
        assert!(bills_gas_limit(MONAD_TESTNET_CHAIN_ID));
        assert!(!bills_gas_limit(BASE_CHAIN_ID));
        assert!(!bills_gas_limit(ETHEREUM_CHAIN_ID));
        assert!(!bills_gas_limit(999_999));

        assert!(!require_chain("EVM", MONAD_CHAIN_ID).unwrap().is_testnet);
        let monad = require_chain("PENDLE", MONAD_CHAIN_ID).unwrap();
        assert_eq!(
            monad.pendle_market_factory,
            Some(crate::pendle::MONAD_MARKET_FACTORY)
        );
        assert_eq!(monad.pendle_router, Some(crate::pendle::MONAD_ROUTER));
        assert_eq!(
            monad.pendle_limit_router,
            Some(crate::pendle_lob::LIMIT_ROUTER)
        );
        for cid in crate::pendle_lob::SUPPORTED_CHAINS {
            assert_eq!(
                require_chain("PENDLELOB", *cid)
                    .unwrap()
                    .pendle_limit_router,
                Some(crate::pendle_lob::LIMIT_ROUTER)
            );
        }
        let testnet = require_chain("EVM", MONAD_TESTNET_CHAIN_ID).unwrap();
        assert!(testnet.is_testnet);
        assert_eq!(testnet.http_rpc_env, "MONAD_TESTNET_RPC_URL");
    }
}
