use super::*;
use crate::clmm::MONAD_CHAIN_ID;
use crate::evm::abi::Word;
use crate::evm::hex::parse_address;
use crate::evm::market_definition::testing::RecordedViews;
use crate::univ4::tests::{MON_USDC_POOL, USDC, mon_usdc_key};
use crate::univ4::{MONAD_POOL_MANAGER, MONAD_WRAPPED_NATIVE};

const USDC_SYMBOL: &str = "0x\
    0000000000000000000000000000000000000000000000000000000000000020\
    0000000000000000000000000000000000000000000000000000000000000004\
    5553444300000000000000000000000000000000000000000000000000000000";
const SIX: &str = "0x0000000000000000000000000000000000000000000000000000000000000006";
/// The MON/USDC pool's `Slot0` at block 126,600,000.
const SLOT0: &str = "0x0000000001f4000000fb0faf000000000000000000000192bca5b5f936500000";
/// The same pool with a 125 pip protocol fee each way.
const SLOT0_WITH_PROTOCOL_FEE: &str =
    "0x0000000001f407d07dfb0faf000000000000000000000192bca5b5f936500000";

fn recorded(slot0: &str) -> RecordedViews {
    let none: &[Word] = &[];
    let slot = [state_slot(&mon_usdc_key().id())];
    RecordedViews::new(&[
        (MONAD_POOL_MANAGER, "extsload(bytes32)", &slot, slot0),
        (USDC, "symbol()", none, USDC_SYMBOL),
        (USDC, "decimals()", none, SIX),
    ])
}

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn token(address: &str, symbol: &str, decimals: u32) -> Token {
    Token {
        address: address.to_owned(),
        symbol: symbol.to_owned(),
        decimals,
    }
}

/// Every pool recorded so far keeps its name. MON/USDC 0.05% was the first.
#[test]
fn recorded_pools_keep_their_names() {
    let definition = block_on(fetch_definition(
        &recorded(SLOT0),
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &mon_usdc_key(),
    ))
    .unwrap();
    assert_eq!(definition.instrument, "UNIV4.143.MONUSDC_500");
    assert_eq!(definition.symbol(), "143.MONUSDC_500");
    assert_eq!(definition.pool_id, MON_USDC_POOL);
    assert_eq!(definition.pool_manager, MONAD_POOL_MANAGER);
    assert_eq!(definition.base, "MON");
    assert_eq!(
        definition.base_token,
        "0x0000000000000000000000000000000000000000"
    );
    assert_eq!(
        (definition.base_decimals, definition.quote_decimals),
        (18, 6)
    );
    assert_eq!(definition.quote, "USDC");
    assert_eq!(definition.quote_token, USDC);
    assert_eq!((definition.fee, definition.tick_spacing), (500, 10));
    assert_eq!(definition.chain_id, 143);
    assert_eq!(definition.kind, MarketKind::Spot);
    assert_eq!(definition.key().unwrap(), mon_usdc_key());
}

#[test]
fn a_definition_round_trips_through_json() {
    let definition = block_on(fetch_definition(
        &recorded(SLOT0),
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &mon_usdc_key(),
    ))
    .unwrap();
    let json = serde_json::to_string(&definition).unwrap();
    assert_eq!(
        serde_json::from_str::<MarketDefinition>(&json).unwrap(),
        definition
    );
}

#[test]
fn a_pool_the_manager_does_not_have_is_refused() {
    let zero = "0x0000000000000000000000000000000000000000000000000000000000000000";
    let error = block_on(fetch_definition(
        &recorded(zero),
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &mon_usdc_key(),
    ))
    .unwrap_err();
    assert!(error.contains("has no pool"), "{error}");
}

/// WMON is named for the native token, so a WMON pool shares its name with
/// a native MON pool of the same fee, and the recorder refuses the second.
#[test]
fn wrapped_mon_is_named_mon() {
    let key = PoolKey {
        currency0: parse_address(MONAD_WRAPPED_NATIVE).unwrap(),
        ..mon_usdc_key()
    };
    let definition = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &key,
        &token(MONAD_WRAPPED_NATIVE, "WMON", 18),
        &token(USDC, "USDC", 6),
    )
    .unwrap();
    assert_eq!(definition.instrument, "UNIV4.143.MONUSDC_500");
    assert_eq!(definition.base, "MON");
    assert_eq!(definition.base_token, MONAD_WRAPPED_NATIVE);
}

#[test]
fn a_symbol_keeps_only_letters_and_digits() {
    let weth = "0xee8c0e9f1bffb4eb878d8f15f368a02a35481242";
    let cbbtc = "0xd18b7ec58cdf4876f6afebd3ed1730e4ce10414b";
    let key = PoolKey {
        currency0: parse_address(cbbtc).unwrap(),
        currency1: parse_address(weth).unwrap(),
        fee: 3000,
        tick_spacing: 60,
        hooks: [0; 20],
    };
    let definition = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &key,
        &token(cbbtc, "cbBTC", 8),
        &token(weth, "WETH", 18),
    )
    .unwrap();
    assert_eq!(definition.instrument, "UNIV4.143.CBBTCWETH_3000");
}

#[test]
fn a_pool_with_hooks_is_refused() {
    let key = PoolKey {
        hooks: [0x11; 20],
        ..mon_usdc_key()
    };
    let error = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &key,
        &Token::native(),
        &token(USDC, "USDC", 6),
    )
    .unwrap_err();
    assert!(error.contains("hooks"), "{error}");
}

#[test]
fn a_dynamic_fee_is_refused() {
    let key = PoolKey {
        fee: DYNAMIC_FEE_FLAG,
        ..mon_usdc_key()
    };
    let error = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &key,
        &Token::native(),
        &token(USDC, "USDC", 6),
    )
    .unwrap_err();
    assert!(error.contains("not a static fee"), "{error}");
}

/// USDC sorts below WETH, so a USDC/WETH pool's `currency0` is the quote.
/// The stock-side token is the base in the name; the key stays in address order.
#[test]
fn a_pool_quoted_in_currency0_is_named_with_the_base_first() {
    let key = usdc_weth_key();
    let definition = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &key,
        &token(USDC, "USDC", 6),
        &token(WETH, "WETH", 18),
    )
    .unwrap();
    assert_eq!(definition.instrument, "UNIV4.143.WETHUSDC_500");
    assert_eq!(definition.base, "WETH");
    assert_eq!(definition.quote, "USDC");
    assert!(definition.inverted);
    assert_eq!(definition.base_token, USDC);
    assert_eq!(definition.key().unwrap(), key);
}

const WETH: &str = "0xee8c0e9f1bffb4eb878d8f15f368a02a35481242";
const WETH_SYMBOL: &str = "0x\
    0000000000000000000000000000000000000000000000000000000000000020\
    0000000000000000000000000000000000000000000000000000000000000004\
    5745544800000000000000000000000000000000000000000000000000000000";
const EIGHTEEN: &str = "0x0000000000000000000000000000000000000000000000000000000000000012";

fn usdc_weth_key() -> PoolKey {
    PoolKey {
        currency0: parse_address(USDC).unwrap(),
        currency1: parse_address(WETH).unwrap(),
        ..mon_usdc_key()
    }
}

/// A straight pool's header has no `inverted` key, so readers that deny
/// unknown fields still read it; an inverted pool's says so.
#[test]
fn only_an_inverted_header_carries_inverted() {
    let straight = block_on(fetch_definition(
        &recorded(SLOT0),
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &mon_usdc_key(),
    ))
    .unwrap();
    let json = serde_json::to_string(&straight).unwrap();
    assert!(!json.contains("inverted"), "{json}");

    let inverted = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &usdc_weth_key(),
        &token(USDC, "USDC", 6),
        &token(WETH, "WETH", 18),
    )
    .unwrap();
    let json = serde_json::to_string(&inverted).unwrap();
    assert!(json.contains(r#""inverted":true"#), "{json}");
    assert_eq!(
        serde_json::from_str::<MarketDefinition>(&json).unwrap(),
        inverted
    );
}

/// `fetch_params` resolves both inverted and straight pools over RPC and
/// populates `ClmmPoolParams.inverted` accordingly.
#[test]
fn order_entry_resolves_inverted_and_straight_pools() {
    let executor = "0x00000000000000000000000000000000000000e1";
    let reply = |result: &str| ("eth_call", serde_json::json!({ "result": result }));
    let (url, server) = crate::mock_rpc::mock_rpc(vec![
        reply(SLOT0_WITH_PROTOCOL_FEE),
        reply(USDC_SYMBOL),
        reply(SIX),
        reply(WETH_SYMBOL),
        reply(EIGHTEEN),
    ]);
    let params = crate::univ4::oe::fetch_params(
        &url,
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        usdc_weth_key(),
        executor,
        "UNIV4.143.WETHUSDC_500".into(),
        10,
    )
    .unwrap();
    assert!(params.inverted);
    assert_eq!((params.base_decimals, params.quote_decimals), (6, 18));
    assert_eq!(params.protocol_fee, 125 | (125 << 12));
    let calls = server.join().unwrap();
    assert_eq!(calls.len(), 5);

    // Mismatched configured instrument on an inverted pool is still refused.
    let (url, server) = crate::mock_rpc::mock_rpc(vec![
        reply(SLOT0),
        reply(USDC_SYMBOL),
        reply(SIX),
        reply(WETH_SYMBOL),
        reply(EIGHTEEN),
    ]);
    let error = crate::univ4::oe::fetch_params(
        &url,
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        usdc_weth_key(),
        executor,
        "UNIV4.143.USDCWETH_500".into(),
        10,
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("resolves to UNIV4.143.WETHUSDC_500"),
        "{error}"
    );
    server.join().unwrap();

    // The same path builds a straight pool's parameters.
    let (url, server) =
        crate::mock_rpc::mock_rpc(vec![reply(SLOT0), reply(USDC_SYMBOL), reply(SIX)]);
    let params = crate::univ4::oe::fetch_params(
        &url,
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        mon_usdc_key(),
        executor,
        "UNIV4.143.MONUSDC_500".into(),
        10,
    )
    .unwrap();
    assert!(!params.inverted);
    assert_eq!((params.base_decimals, params.quote_decimals), (18, 6));
    assert_eq!(params.protocol_fee, 0);
    server.join().unwrap();
}

/// Two-tier quote priority: USD stables (tier 2) > MON/WMON (tier 1) > other (tier 0).
#[test]
fn mon_is_secondary_quote_currency() {
    let meme = "0x9999999999999999999999999999999999999999";
    let wmon = crate::clmm::MONAD_WRAPPED_NATIVE;
    let ausd = "0x00000000efe302beaa2b3e6e1b18d08d69a9012a";

    // Native MON (0x0000...) / MEME: MON is tier 1 > MEME tier 0 -> inverted MEMEMON.
    let native_meme_key = PoolKey {
        currency0: [0; 20],
        currency1: parse_address(meme).unwrap(),
        fee: 3000,
        tick_spacing: 60,
        hooks: [0; 20],
    };
    let native_meme = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &native_meme_key,
        &Token::native(),
        &token(meme, "MEME", 18),
    )
    .unwrap();
    assert_eq!(native_meme.instrument, "UNIV4.143.MEMEMON_3000");
    assert_eq!(
        (native_meme.base.as_str(), native_meme.quote.as_str()),
        ("MEME", "MON")
    );
    assert!(native_meme.inverted);

    // WMON / MEME: WMON displays as MON (tier 1) > MEME (tier 0) -> inverted MEMEMON.
    let wmon_meme_key = PoolKey {
        currency0: parse_address(wmon).unwrap(),
        currency1: parse_address(meme).unwrap(),
        fee: 3000,
        tick_spacing: 60,
        hooks: [0; 20],
    };
    let wmon_meme = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &wmon_meme_key,
        &token(wmon, "WMON", 18),
        &token(meme, "MEME", 18),
    )
    .unwrap();
    assert_eq!(wmon_meme.instrument, "UNIV4.143.MEMEMON_3000");
    assert!(wmon_meme.inverted);

    // AUSD / WMON: AUSD (tier 2) > MON (tier 1) -> inverted MONAUSD.
    let ausd_wmon_key = PoolKey {
        currency0: parse_address(ausd).unwrap(),
        currency1: parse_address(wmon).unwrap(),
        fee: 500,
        tick_spacing: 10,
        hooks: [0; 20],
    };
    let ausd_wmon = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &ausd_wmon_key,
        &token(ausd, "AUSD", 6),
        &token(wmon, "WMON", 18),
    )
    .unwrap();
    assert_eq!(ausd_wmon.instrument, "UNIV4.143.MONAUSD_500");
    assert_eq!(
        (ausd_wmon.base.as_str(), ausd_wmon.quote.as_str()),
        ("MON", "AUSD")
    );
    assert!(ausd_wmon.inverted);
    assert_eq!((ausd_wmon.base_decimals, ausd_wmon.quote_decimals), (6, 18));
}

/// A stable pair is named `currency0` first, as any other.
#[test]
fn a_pool_of_two_quote_currencies_is_named_in_key_order() {
    let ausd = "0x00000000efe302beaa2b3e6e1b18d08d69a9012a";
    let key = PoolKey {
        currency0: parse_address(ausd).unwrap(),
        currency1: parse_address(USDC).unwrap(),
        fee: 9,
        tick_spacing: 1,
        hooks: [0; 20],
    };
    let definition = resolve(
        MONAD_CHAIN_ID,
        MONAD_POOL_MANAGER,
        &key,
        &token(ausd, "AUSD", 6),
        &token(USDC, "USDC", 6),
    )
    .unwrap();
    assert_eq!(definition.instrument, "UNIV4.143.AUSDUSDC_9");
    assert!(!definition.inverted);
}

/// Unsupported chains whose native token and deployments are unknown are refused.
#[test]
fn a_pool_on_another_chain_is_refused() {
    let error = resolve(
        999_999,
        MONAD_POOL_MANAGER,
        &mon_usdc_key(),
        &Token::native(),
        &token(USDC, "USDC", 6),
    )
    .unwrap_err();
    assert!(error.contains("chain 999999 is not supported"), "{error}");
}
