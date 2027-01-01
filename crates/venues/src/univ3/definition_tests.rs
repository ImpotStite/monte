use super::*;
use crate::clmm::MONAD_CHAIN_ID;
use crate::evm::abi::Word;
use crate::evm::hex::parse_address;
use crate::evm::market_definition::testing::RecordedViews;
use crate::univ3::MONAD_FACTORY;

/// WMON/USDC 0.3% on Uniswap v3, Monad mainnet.
const MON_USDC_POOL: &str = "0x659bd0bc4167ba25c62e05656f78043e7ed4a9da";
const WMON: &str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";
const USDC: &str = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
/// PancakeSwap's v3 factory, a fork with its own pools.
const OTHER_FACTORY: &str = "0x0bfbcf9fa4f9c56b0f40a671ad40e0805a091865";

fn word(address: &str) -> String {
    format!("0x{:0>64}", address.trim_start_matches("0x"))
}

const USDC_SYMBOL: &str = "0x\
    0000000000000000000000000000000000000000000000000000000000000020\
    0000000000000000000000000000000000000000000000000000000000000004\
    5553444300000000000000000000000000000000000000000000000000000000";
const WMON_SYMBOL: &str = "0x\
    0000000000000000000000000000000000000000000000000000000000000020\
    0000000000000000000000000000000000000000000000000000000000000004\
    574d4f4e00000000000000000000000000000000000000000000000000000000";
const SIX: &str = "0x0000000000000000000000000000000000000000000000000000000000000006";
const EIGHTEEN: &str = "0x0000000000000000000000000000000000000000000000000000000000000012";
const FEE: &str = "0x0000000000000000000000000000000000000000000000000000000000000bb8";
const SPACING: &str = "0x000000000000000000000000000000000000000000000000000000000000003c";

/// The pool's views as mainnet answers them, deployed by `deployer`, and the
/// factory listing `listed` for its tokens and fee.
fn recorded(deployer: &str, listed: &str) -> RecordedViews {
    let none: &[Word] = &[];
    let get_pool = [
        address_word(&parse_address(WMON).unwrap()),
        address_word(&parse_address(USDC).unwrap()),
        uint_word(3000),
    ];
    let deployer = word(deployer);
    let wmon = word(WMON);
    let usdc = word(USDC);
    let listed = word(listed);
    RecordedViews::new(&[
        (MON_USDC_POOL, "factory()", none, deployer.as_str()),
        (MON_USDC_POOL, "token0()", none, wmon.as_str()),
        (MON_USDC_POOL, "token1()", none, usdc.as_str()),
        (MON_USDC_POOL, "fee()", none, FEE),
        (MON_USDC_POOL, "tickSpacing()", none, SPACING),
        (
            MONAD_FACTORY,
            "getPool(address,address,uint24)",
            &get_pool,
            listed.as_str(),
        ),
        (WMON, "symbol()", none, WMON_SYMBOL),
        (WMON, "decimals()", none, EIGHTEEN),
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

/// Every pool recorded so far keeps its name. WMON/USDC 0.3% was the first.
#[test]
fn recorded_pools_keep_their_names() {
    let definition = block_on(fetch_definition(
        &recorded(MONAD_FACTORY, MON_USDC_POOL),
        MONAD_CHAIN_ID,
        MONAD_FACTORY,
        MON_USDC_POOL,
    ))
    .unwrap();
    assert_eq!(definition.instrument, "UNIV3.143.MONUSDC_3000");
    assert_eq!(definition.symbol(), "143.MONUSDC_3000");
    assert_eq!(definition.pool_address, MON_USDC_POOL);
    assert_eq!(definition.factory, MONAD_FACTORY);
    assert_eq!(
        (definition.base.as_str(), definition.quote.as_str()),
        ("MON", "USDC")
    );
    assert_eq!(
        (
            definition.base_token.as_str(),
            definition.quote_token.as_str()
        ),
        (WMON, USDC)
    );
    assert_eq!(
        (definition.base_decimals, definition.quote_decimals),
        (18, 6)
    );
    assert_eq!((definition.fee, definition.tick_spacing), (3000, 60));
    assert_eq!(definition.chain_id, 143);
    assert!(!definition.inverted);
    let json = serde_json::to_string(&definition).unwrap();
    assert!(!json.contains("\"inverted\""), "{json}");
    assert_eq!(
        serde_json::from_str::<MarketDefinition>(&json).unwrap(),
        definition
    );
}

#[test]
fn a_listed_pool_with_invalid_token_metadata_is_refused() {
    let mut views = recorded(MONAD_FACTORY, MON_USDC_POOL);
    let invalid = format!("0x{:0<64}", "3c555344433e"); // <USDC> as bytes32
    let token = RecordedViews::new(&[(USDC, "symbol()", &[], &invalid)]);
    views.0.extend(token.0);
    let error = block_on(fetch_definition(
        &views,
        MONAD_CHAIN_ID,
        MONAD_FACTORY,
        MON_USDC_POOL,
    ))
    .unwrap_err();
    assert!(error.contains("symbol()"), "{error}");
    assert!(error.contains(USDC), "{error}");
    assert!(!error.contains("<USDC>"));
}

/// A fork's pool reports its own factory, and is refused.
#[test]
fn a_pool_from_another_factory_is_refused() {
    let error = block_on(fetch_definition(
        &recorded(OTHER_FACTORY, MON_USDC_POOL),
        MONAD_CHAIN_ID,
        MONAD_FACTORY,
        MON_USDC_POOL,
    ))
    .unwrap_err();
    assert!(error.contains("not Uniswap's factory"), "{error}");
}

/// A contract claiming Uniswap's factory that the factory does not list is
/// no pool of it.
#[test]
fn a_pool_the_factory_does_not_list_is_refused() {
    let error = block_on(fetch_definition(
        &recorded(MONAD_FACTORY, "0x1111111111111111111111111111111111111111"),
        MONAD_CHAIN_ID,
        MONAD_FACTORY,
        MON_USDC_POOL,
    ))
    .unwrap_err();
    assert!(error.contains("lists"), "{error}");
}

#[test]
fn an_address_that_is_no_pool_is_refused() {
    let error = block_on(fetch_definition(
        &RecordedViews::new(&[]),
        MONAD_CHAIN_ID,
        MONAD_FACTORY,
        MON_USDC_POOL,
    ))
    .unwrap_err();
    assert!(error.contains("not a UNIV3 pool"), "{error}");
}

#[test]
fn an_inverted_pool_orients_with_named_base_first() {
    let usdc_weth = ChainPool {
        factory: MONAD_FACTORY.to_owned(),
        token0: crate::evm::market_definition::Token {
            address: USDC.to_owned(),
            symbol: "USDC".to_owned(),
            decimals: 6,
        },
        token1: crate::evm::market_definition::Token {
            address: "0xee8c0e9f1bffb4eb878d8f15f368a02a35481242".to_owned(),
            symbol: "WETH".to_owned(),
            decimals: 18,
        },
        fee: 500,
        tick_spacing: 10,
    };
    let weth_def = resolve(MONAD_CHAIN_ID, MONAD_FACTORY, MON_USDC_POOL, &usdc_weth).unwrap();
    assert!(weth_def.inverted);
    assert_eq!(weth_def.instrument, "UNIV3.143.WETHUSDC_500");
    assert_eq!(
        (weth_def.base.as_str(), weth_def.quote.as_str()),
        ("WETH", "USDC")
    );
    assert_eq!(
        (weth_def.base_token.as_str(), weth_def.quote_token.as_str()),
        (USDC, "0xee8c0e9f1bffb4eb878d8f15f368a02a35481242")
    );
    assert_eq!((weth_def.base_decimals, weth_def.quote_decimals), (6, 18));
    let weth_json = serde_json::to_string(&weth_def).unwrap();
    assert!(weth_json.contains("\"inverted\":true"), "{weth_json}");
    assert_eq!(
        serde_json::from_str::<MarketDefinition>(&weth_json).unwrap(),
        weth_def
    );

    // Tier-1 quote (WMON as token0 against a tier-0 token) also orients with named base first.
    let wmon_meme = ChainPool {
        factory: MONAD_FACTORY.to_owned(),
        token0: crate::evm::market_definition::Token {
            address: WMON.to_owned(),
            symbol: "WMON".to_owned(),
            decimals: 18,
        },
        token1: crate::evm::market_definition::Token {
            address: "0x9999999999999999999999999999999999999999".to_owned(),
            symbol: "MEME".to_owned(),
            decimals: 18,
        },
        fee: 3000,
        tick_spacing: 60,
    };
    let meme_def = resolve(MONAD_CHAIN_ID, MONAD_FACTORY, MON_USDC_POOL, &wmon_meme).unwrap();
    assert!(meme_def.inverted);
    assert_eq!(meme_def.instrument, "UNIV3.143.MEMEMON_3000");
    assert_eq!(
        (meme_def.base.as_str(), meme_def.quote.as_str()),
        ("MEME", "MON")
    );
    assert_eq!(
        (meme_def.base_token.as_str(), meme_def.quote_token.as_str()),
        (WMON, "0x9999999999999999999999999999999999999999")
    );
}

/// `univ3::oe::fetch_params` resolves straight, inverted, and custom-factory
/// pools over blocking RPC without panicking inside a tokio runtime.
#[test]
fn order_entry_resolves_straight_inverted_and_custom_factory_pools() {
    let executor = "0x00000000000000000000000000000000000000e1";
    let weth = "0xee8c0e9f1bffb4eb878d8f15f368a02a35481242";
    let weth_symbol = "0x\
        0000000000000000000000000000000000000000000000000000000000000020\
        0000000000000000000000000000000000000000000000000000000000000004\
        5745544800000000000000000000000000000000000000000000000000000000";
    let reply = |result: String| ("eth_call", serde_json::json!({ "result": result }));

    // Straight pool with default Monad factory.
    let (url, server) = crate::mock_rpc::mock_rpc(vec![
        reply(word(MONAD_FACTORY)),
        reply(word(WMON)),
        reply(word(USDC)),
        reply(FEE.to_owned()),
        reply(SPACING.to_owned()),
        reply(word(MON_USDC_POOL)),
        reply(WMON_SYMBOL.to_owned()),
        reply(EIGHTEEN.to_owned()),
        reply(USDC_SYMBOL.to_owned()),
        reply(SIX.to_owned()),
    ]);
    let params = crate::univ3::oe::fetch_params(
        &url,
        MONAD_CHAIN_ID,
        None,
        MON_USDC_POOL,
        executor,
        "UNIV3.143.MONUSDC_3000".into(),
        10,
    )
    .unwrap();
    assert!(!params.inverted);
    assert_eq!((params.base_decimals, params.quote_decimals), (18, 6));
    assert_eq!(server.join().unwrap().len(), 10);

    // Inverted pool (USDC token0, WETH token1) with custom factory override.
    let (url, server) = crate::mock_rpc::mock_rpc(vec![
        reply(word(OTHER_FACTORY)),
        reply(word(USDC)),
        reply(word(weth)),
        reply(FEE.to_owned()),
        reply(SPACING.to_owned()),
        reply(word(MON_USDC_POOL)),
        reply(USDC_SYMBOL.to_owned()),
        reply(SIX.to_owned()),
        reply(weth_symbol.to_owned()),
        reply(EIGHTEEN.to_owned()),
    ]);
    let params = crate::univ3::oe::fetch_params(
        &url,
        MONAD_CHAIN_ID,
        Some(OTHER_FACTORY),
        MON_USDC_POOL,
        executor,
        "UNIV3.143.WETHUSDC_3000".into(),
        10,
    )
    .unwrap();
    assert!(params.inverted);
    assert_eq!((params.base_decimals, params.quote_decimals), (6, 18));
    assert_eq!(server.join().unwrap().len(), 10);

    // Mismatched configured instrument on an inverted pool is refused.
    let (url, server) = crate::mock_rpc::mock_rpc(vec![
        reply(word(OTHER_FACTORY)),
        reply(word(USDC)),
        reply(word(weth)),
        reply(FEE.to_owned()),
        reply(SPACING.to_owned()),
        reply(word(MON_USDC_POOL)),
        reply(USDC_SYMBOL.to_owned()),
        reply(SIX.to_owned()),
        reply(weth_symbol.to_owned()),
        reply(EIGHTEEN.to_owned()),
    ]);
    let error = crate::univ3::oe::fetch_params(
        &url,
        MONAD_CHAIN_ID,
        Some(OTHER_FACTORY),
        MON_USDC_POOL,
        executor,
        "UNIV3.143.USDCWETH_3000".into(),
        10,
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("resolves to UNIV3.143.WETHUSDC_3000"),
        "{error}"
    );
    server.join().unwrap();
}
