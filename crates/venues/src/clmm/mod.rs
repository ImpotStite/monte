//! Shared concentrated-liquidity (Uniswap v3 and v4) naming, math, ABI, and
//! multi-chain EVM on-chain order entry.
//!
//! Naming rule: `<VENUE>.<chain ID>.<BASE><QUOTE>_<fee>`. Quote priority has
//! two tiers: USD stables (`USDC`, `AUSD`, `USDT`, `USDT0`, `USDE`, `USDH`)
//! above the chain's native asset (`MON` on Monad, `ETH` on
//! Ethereum/Arbitrum/Base, `HYPE` on HyperEVM/Elysium — native and wrapped),
//! above everything else. When `currency0` has strictly higher quote priority
//! than `currency1`, `currency1` is named first as the base and both the book
//! and order entry invert the pool's price.

pub mod abi;
pub mod balances;
pub mod live;
pub mod math;
mod reconcile;
pub mod venue;

#[cfg(test)]
mod tests;

pub use crate::evm::chains::{
    ARBITRUM_CHAIN_ID, ARBITRUM_WRAPPED_NATIVE, BASE_CHAIN_ID, BASE_WRAPPED_NATIVE, ChainSpec,
    ELYSIUM_CHAIN_ID, ELYSIUM_WRAPPED_NATIVE, ETHEREUM_CHAIN_ID, ETHEREUM_WRAPPED_NATIVE,
    HYPEREVM_CHAIN_ID, HYPEREVM_WRAPPED_NATIVE, KNOWN_CHAINS, MONAD_CHAIN_ID,
    MONAD_TESTNET_CHAIN_ID, MONAD_WRAPPED_NATIVE, chain_spec, ensure_known_chain, require_chain,
};
use crate::evm::market_definition::{Token, symbol_part};

/// Highest-priority quote currencies (USD stables).
const STABLE_QUOTE_CURRENCIES: &[&str] = &["USDC", "AUSD", "USDT", "USDT0", "USDE", "USDH"];

/// Quote currency priority tier:
/// - Tier 2: USD stablecoins (`USDC`, `AUSD`, `USDT`, `USDT0`, `USDE`, `USDH`)
/// - Tier 1: chain native (`MON` on Monad, `ETH` on Ethereum/Arbitrum/Base,
///   `HYPE` on HyperEVM/Elysium, including each chain's wrapped native token)
/// - Tier 0: everything else
///
/// A pool is inverted when `currency0` has strictly higher quote priority than
/// `currency1`, so `MON/USDC` stays `MONUSDC`, `USDC/MON` inverts to `MONUSDC`,
/// `ETH/MEME` inverts to `MEMEETH`, and same-tier pairs (`USDC/USDT0`) stay in
/// pool key order.
fn quote_priority(native_symbol: &str, part: &str) -> u8 {
    if STABLE_QUOTE_CURRENCIES.contains(&part) {
        2
    } else if part == native_symbol {
        1
    } else {
        0
    }
}

/// What a pool's two currencies are called.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairName {
    /// The base's display name: its symbol, or the chain's native symbol (`MON`, `ETH`, `HYPE`).
    pub base: String,
    pub quote: String,
    /// The instrument ID: `<venue>.<chain ID>.<BASE><QUOTE>_<fee>`.
    pub instrument: String,
    /// `currency0` has higher quote priority than `currency1`, so `currency1`
    /// is the named base. The pool's own price is then base per quote, so the
    /// book and order entry invert it.
    pub inverted: bool,
}

fn is_zero_address(address: &str) -> bool {
    address.eq_ignore_ascii_case("0x0000000000000000000000000000000000000000")
}

/// The name a token goes by on `chain`.
fn display_symbol(chain: &ChainSpec, address: &str, symbol: &str) -> String {
    if is_zero_address(address)
        || chain
            .wrapped_native
            .is_some_and(|wrapped| address.eq_ignore_ascii_case(wrapped))
    {
        chain.native_symbol.to_owned()
    } else {
        symbol.to_owned()
    }
}

/// The name a token goes by on `chain`.
fn display(chain: &ChainSpec, token: &Token) -> String {
    display_symbol(chain, &token.address, &token.symbol)
}

/// Whether a pair of tokens in pool key order `(token0, token1)` on `chain_id`
/// is inverted by the 2-tier quote priority rule.
pub(crate) fn is_inverted_symbols(
    venue: &str,
    chain_id: u64,
    addr0: &str,
    sym0: &str,
    addr1: &str,
    sym1: &str,
) -> Result<bool, String> {
    let chain = require_chain(venue, chain_id)?;
    let left = display_symbol(chain, addr0, sym0);
    let right = display_symbol(chain, addr1, sym1);
    let left_part = symbol_part(venue, &left)?;
    let right_part = symbol_part(venue, &right)?;
    Ok(quote_priority(chain.native_symbol, &left_part)
        > quote_priority(chain.native_symbol, &right_part))
}

/// The name of `pool` on `venue` on chain `chain_id`, trading `currency0`
/// against `currency1` at `fee` pips, refusing inverted pools.
///
/// Both Uniswap v3 and Uniswap v4 use [`orient_pair`] instead; `pair_name`
/// remains for callers requiring straight orientation.
pub fn pair_name(
    venue: &str,
    chain_id: u64,
    pool: &str,
    currency0: &Token,
    currency1: &Token,
    fee: u32,
) -> Result<PairName, String> {
    let name = orient_pair(venue, chain_id, currency0, currency1, fee)?;
    if name.inverted {
        let base = &name.base;
        let quote = &name.quote;
        return Err(format!(
            "{venue} pool {pool} trades {base} for {quote}, which would name it the wrong \
             way round; a pool whose base would be currency1 is not recorded"
        ));
    }
    Ok(name)
}

/// The same name as [`pair_name`], including a pool whose base is `currency1`.
pub fn orient_pair(
    venue: &str,
    chain_id: u64,
    currency0: &Token,
    currency1: &Token,
    fee: u32,
) -> Result<PairName, String> {
    let chain = require_chain(venue, chain_id)?;
    let left = display(chain, currency0);
    let right = display(chain, currency1);
    let left_part = symbol_part(venue, &left)?;
    let right_part = symbol_part(venue, &right)?;
    let inverted = quote_priority(chain.native_symbol, &left_part)
        > quote_priority(chain.native_symbol, &right_part);
    let (base, quote, base_part, quote_part) = if inverted {
        (right, left, right_part, left_part)
    } else {
        (left, right, left_part, right_part)
    };
    Ok(PairName {
        instrument: format!("{venue}.{chain_id}.{base_part}{quote_part}_{fee}"),
        base,
        quote,
        inverted,
    })
}

#[cfg(test)]
mod registry_tests {
    use super::*;

    fn tok(address: &str, symbol: &str, decimals: u32) -> Token {
        Token {
            address: address.to_owned(),
            symbol: symbol.to_owned(),
            decimals,
        }
    }

    #[test]
    fn registry_knows_all_supported_chains() {
        let cases = [
            (
                ETHEREUM_CHAIN_ID,
                "Ethereum",
                "ETH",
                ETHEREUM_WRAPPED_NATIVE,
                "0x1f98431c8ad98523631ae4a59f267346ea31f984",
                "0x000000000004444c5dc75cb358380d2e3de08a90",
                "ETHEREUM_RPC_URL",
                "ETHEREUM_RPC_WEBSOCKET_URL",
            ),
            (
                MONAD_CHAIN_ID,
                "Monad",
                "MON",
                MONAD_WRAPPED_NATIVE,
                "0x204faca1764b154221e35c0d20abb3c525710498",
                "0x188d586ddcf52439676ca21a244753fa19f9ea8e",
                "RPC_URL",
                "RPC_WEBSOCKET_URL",
            ),
            (
                HYPEREVM_CHAIN_ID,
                "HyperEVM",
                "HYPE",
                HYPEREVM_WRAPPED_NATIVE,
                "0xf0db7b58379503491d857db50ac9ece64c653918",
                "0x12d4fd9c5dedd00ab8a0bce2cf0167bbf94b6b1f",
                "HYPEREVM_RPC_URL",
                "HYPEREVM_RPC_WEBSOCKET_URL",
            ),
            (
                BASE_CHAIN_ID,
                "Base",
                "ETH",
                BASE_WRAPPED_NATIVE,
                "0x33128a8fc17869897dce68ed026d694621f6fdfd",
                "0x498581ff718922c3f8e6a244956af099b2652b2b",
                "BASE_RPC_URL",
                "BASE_RPC_WEBSOCKET_URL",
            ),
            (
                ARBITRUM_CHAIN_ID,
                "Arbitrum One",
                "ETH",
                ARBITRUM_WRAPPED_NATIVE,
                "0x1f98431c8ad98523631ae4a59f267346ea31f984",
                "0x360e68faccca8ca495c1b759fd9eee466db9fb32",
                "ARBITRUM_RPC_URL",
                "ARBITRUM_RPC_WEBSOCKET_URL",
            ),
            (
                ELYSIUM_CHAIN_ID,
                "Elysium",
                "HYPE",
                ELYSIUM_WRAPPED_NATIVE,
                "0x1707327f626496a7b5b3872e7e4d2879df7d7a9f",
                "0xe2e105d3f7209a9da11f83ccf3e7398a753823f1",
                "ELYSIUM_RPC_URL",
                "ELYSIUM_RPC_WEBSOCKET_URL",
            ),
        ];

        for (id, name, native, wrapped, v3_factory, v4_pm, http_env, ws_env) in cases {
            let spec = require_chain("UNIV4", id).unwrap();
            assert_eq!(spec.name, name);
            assert_eq!(spec.native_symbol, native);
            assert_eq!(spec.native_decimals, 18);
            assert_eq!(spec.wrapped_native, Some(wrapped));
            assert_eq!(spec.http_rpc_env, http_env);
            assert_eq!(spec.ws_rpc_env, ws_env);
            assert_eq!(crate::univ3::factory(id).unwrap(), v3_factory);
            assert_eq!(crate::univ4::pool_manager(id).unwrap(), v4_pm);
        }

        assert!(ensure_known_chain("UNIV4", 999_999).is_err());
        assert_eq!(
            crate::slipstream::factory(BASE_CHAIN_ID).unwrap(),
            "0x5e7bb104d84c7cb9b682aac2f3d509f5f406809a"
        );
        assert_eq!(
            crate::slipstream::storage(BASE_CHAIN_ID, crate::slipstream::BASE_FACTORY).unwrap(),
            crate::slipstream::BASE_SLIPSTREAM_STORAGE
        );
        assert_eq!(
            crate::slipstream::storage(BASE_CHAIN_ID, crate::slipstream::BASE_AERO_FACTORY).unwrap(),
            crate::slipstream::ELYSIUM_SLIPSTREAM_STORAGE
        );
        assert_eq!(
            crate::slipstream::factory(ELYSIUM_CHAIN_ID).unwrap(),
            crate::slipstream::ELYSIUM_FACTORY
        );
        assert_eq!(
            crate::slipstream::storage(ELYSIUM_CHAIN_ID, crate::slipstream::ELYSIUM_FACTORY).unwrap(),
            crate::slipstream::ELYSIUM_SLIPSTREAM_STORAGE
        );
        for non_slipstream in [
            ETHEREUM_CHAIN_ID,
            MONAD_CHAIN_ID,
            HYPEREVM_CHAIN_ID,
            ARBITRUM_CHAIN_ID,
            999_999,
        ] {
            assert!(crate::slipstream::factory(non_slipstream).is_err(), "{non_slipstream}");
            for factory in [crate::slipstream::BASE_FACTORY, crate::slipstream::BASE_AERO_FACTORY] {
                assert!(
                    crate::slipstream::storage(non_slipstream, factory).is_err(),
                    "{non_slipstream}"
                );
            }
        }
    }

    #[test]
    fn orient_pair_names_native_and_inverted_pools_across_chains() {
        // Monad (143): backward-compatible MON/WMON priority, bridged WETH stays WETH.
        let mon_native = Token::native_for("MON", 18);
        let mon_usdc = tok("0x754704bc059f8c67012fed69bc8a327a5aafb603", "USDC", 6);
        let mon_weth = tok("0x1111111111111111111111111111111111111111", "WETH", 18);
        assert_eq!(
            orient_pair("UNIV4", MONAD_CHAIN_ID, &mon_native, &mon_usdc, 500)
                .unwrap()
                .instrument,
            "UNIV4.143.MONUSDC_500"
        );
        let weth_on_monad = orient_pair("UNIV4", MONAD_CHAIN_ID, &mon_weth, &mon_usdc, 500).unwrap();
        assert_eq!(weth_on_monad.instrument, "UNIV4.143.WETHUSDC_500");
        assert!(!weth_on_monad.inverted);

        // Ethereum (1), Arbitrum (42161), Base (8453): ETH/WETH is tier 1 quote over non-stables.
        for (chain_id, weth_addr, usdc_addr, meme_addr) in [
            (
                ETHEREUM_CHAIN_ID,
                ETHEREUM_WRAPPED_NATIVE,
                "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
                "0x9999999999999999999999999999999999999999",
            ),
            (
                ARBITRUM_CHAIN_ID,
                ARBITRUM_WRAPPED_NATIVE,
                "0xaf88d065e77c8cc2239327c5edb3a432268e5831",
                "0x9999999999999999999999999999999999999999",
            ),
            (
                BASE_CHAIN_ID,
                BASE_WRAPPED_NATIVE,
                "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                "0x532f27101965dd16442e59d40670faf5ebb142e4",
            ),
        ] {
            let weth = tok(weth_addr, "WETH", 18);
            let native_eth = Token::native_for("ETH", 18);
            let usdc = tok(usdc_addr, "USDC", 6);
            let meme = tok(meme_addr, "MEME", 18);

            let straight = orient_pair("UNIV3", chain_id, &weth, &usdc, 500).unwrap();
            assert_eq!(straight.instrument, format!("UNIV3.{chain_id}.ETHUSDC_500"));
            assert!(!straight.inverted);

            let inv_usdc = orient_pair("UNIV4", chain_id, &usdc, &weth, 500).unwrap();
            assert_eq!(inv_usdc.instrument, format!("UNIV4.{chain_id}.ETHUSDC_500"));
            assert!(inv_usdc.inverted);

            let inv_meme = orient_pair("UNIV4", chain_id, &native_eth, &meme, 3000).unwrap();
            assert_eq!(inv_meme.instrument, format!("UNIV4.{chain_id}.MEMEETH_3000"));
            assert!(inv_meme.inverted);
        }

        // HyperEVM (999) and Elysium (99901): HYPE/WHYPE priority + USD₮0 normalization.
        let elysium_whype = tok(ELYSIUM_WRAPPED_NATIVE, "WHYPE", 18);
        let elysium_kntq = tok("0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0", "KNTQ", 18);
        let elysium_usdc = tok("0xb47c4c8f73f009cc0c0d3f92b388d13e293f0b65", "USDC", 6);
        let native_hype = Token::native_for("HYPE", 18);

        let whype_kntq = orient_pair("UNIV4", ELYSIUM_CHAIN_ID, &elysium_whype, &elysium_kntq, 3000).unwrap();
        assert_eq!(whype_kntq.instrument, "UNIV4.99901.KNTQHYPE_3000");
        assert!(whype_kntq.inverted);

        let usdc_whype = orient_pair("UNIV4", ELYSIUM_CHAIN_ID, &elysium_usdc, &elysium_whype, 500).unwrap();
        assert_eq!(usdc_whype.instrument, "UNIV4.99901.HYPEUSDC_500");
        assert!(usdc_whype.inverted);

        let native_usdc = orient_pair("UNIV4", ELYSIUM_CHAIN_ID, &native_hype, &elysium_usdc, 3000).unwrap();
        assert_eq!(native_usdc.instrument, "UNIV4.99901.HYPEUSDC_3000");
        assert!(!native_usdc.inverted);

        let hype_whype = tok(HYPEREVM_WRAPPED_NATIVE, "WHYPE", 18);
        let hype_usdc = tok("0xb88339cb7199b77e23db6e890353e22632ba630f", "USDC", 6);
        let hype_usdt0 = tok("0xb8ce59fc3717ada4c02eadf9682a9e934f625ebb", "USD₮0", 6);
        let straight_999 = orient_pair("UNIV3", HYPEREVM_CHAIN_ID, &hype_whype, &hype_usdc, 500).unwrap();
        assert_eq!(straight_999.instrument, "UNIV3.999.HYPEUSDC_500");
        assert!(!straight_999.inverted);

        let stables_999 = orient_pair("UNIV4", HYPEREVM_CHAIN_ID, &hype_usdc, &hype_usdt0, 100).unwrap();
        assert_eq!(stables_999.instrument, "UNIV4.999.USDCUSDT0_100");
        assert!(!stables_999.inverted);
    }
}
