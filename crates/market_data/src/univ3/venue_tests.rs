//! What the recorder archives replays to exactly what it published live.
use super::*;
use crate::univ3::events::{burn_topic, mint_topic, swap_topic};
use crate::clmm::book::PoolBook;
use crate::clmm::math::sqrt_price_x96_at_tick;
use crate::clmm::venue::{PoolStates, PoolVenue};
use crate::onchain::{BlockRef, HeldMarkets, OnchainVenue};
use crate::univ3::store::{StoredSnapshot, from_stored_event};
use monte_engine::MarketDataUpdate;

const POOL: &str = "0x659bd0bc4167ba25c62e05656f78043e7ed4a9da";
const OTHER_POOL: &str = "0x63e48b725540a3db24acf6682a29f877808c53f2";
const ROUTER: &str = "0x000000000000000000000000fe31f71c1b106eac32f1a19239c9a9a72ddfb900";
const TICK: i32 = -323_640;
const L: i128 = 3_000_000_000_000_000_000;

fn word_int(value: i128) -> String {
    hex::encode(monte_venues::evm::abi::int_word(value))
}

fn tick_topic(tick: i32) -> String {
    format!("0x{}", word_int(i128::from(tick)))
}

fn log(pool: &str, topics: Vec<String>, data: String, index: u64) -> RpcLog {
    RpcLog {
        address: Some(pool.to_owned()),
        topics,
        data,
        block_number: "0x10".to_owned(),
        transaction_index: format!("0x{index:x}"),
        log_index: format!("0x{index:x}"),
        transaction_hash: format!("0x{index:064x}"),
        block_hash: None,
        block_timestamp: None,
        removed: None,
        received_timestamp_ns: None,
    }
}

/// A swap ending mid-`tick`, signed from the pool's side as v3 logs it.
fn swap(pool: &str, tick: i32, amount0: i128, amount1: i128, index: u64) -> RpcLog {
    let lower = sqrt_price_x96_at_tick(tick);
    let price = &lower + (sqrt_price_x96_at_tick(tick + 1) - &lower) / 2u32;
    let data = format!(
        "0x{}{}{:0>64x}{}{}",
        word_int(amount0),
        word_int(amount1),
        price,
        word_int(L),
        word_int(i128::from(tick)),
    );
    let topics = vec![
        swap_topic().to_owned(),
        ROUTER.to_owned(),
        ROUTER.to_owned(),
    ];
    log(pool, topics, data, index)
}

fn mint(lower: i32, upper: i32, amount: i128, index: u64) -> RpcLog {
    let topics = vec![
        mint_topic().to_owned(),
        ROUTER.to_owned(),
        tick_topic(lower),
        tick_topic(upper),
    ];
    let data = format!(
        "0x{}{}{}{}",
        &ROUTER[2..],
        word_int(amount),
        word_int(1),
        word_int(1)
    );
    log(POOL, topics, data, index)
}

fn burn(lower: i32, upper: i32, amount: i128, index: u64) -> RpcLog {
    let topics = vec![
        burn_topic().to_owned(),
        ROUTER.to_owned(),
        tick_topic(lower),
        tick_topic(upper),
    ];
    let data = format!("0x{}{}{}", word_int(amount), word_int(1), word_int(1));
    log(POOL, topics, data, index)
}

/// WMON/USDC 0.3%, as resolved on mainnet.
fn mon_usdc() -> Univ3Market {
    Univ3Market {
        instrument: "UNIV3.143.MONUSDC_3000".to_owned(),
        symbol: "143.MONUSDC_3000".to_owned(),
        chain_id: 143,
        pool_address: POOL.to_owned(),
        base_decimals: 18,
        quote_decimals: 6,
        fee: 3000,
        tick_spacing: 60,
        inverted: false,
    }
}

fn venue() -> PoolVenue<Univ3> {
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    PoolVenue::<Univ3>::new(143, vec![mon_usdc()], vec!["{}".to_owned()], rpc)
}

fn seeded() -> PoolStates {
    let mut pool = PoolState::empty();
    pool.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK);
    pool.tick = TICK;
    pool.modify(TICK - 1_200, TICK + 1_200, L).unwrap();
    PoolStates::new(vec![PoolBook::new(mon_usdc().clmm(), pool).unwrap()])
}

fn block() -> BlockRef {
    BlockRef {
        number: 16,
        hash: format!("0x{:064x}", 16),
        timestamp_ns: 1_795_921_806_000_000_000,
    }
}

/// A busy block: swaps either way, a position minted and burned, and a swap
/// on a pool not recorded.
fn logs() -> Vec<RpcLog> {
    vec![
        // The pool paid MON: a buy.
        swap(POOL, TICK + 2, -1_000_000_000_000_000_000_000, 9_000_000, 1),
        mint(TICK - 60, TICK + 60, 2_000_000_000_000_000_000, 2),
        swap(OTHER_POOL, TICK, -1, 1, 3),
        swap(
            POOL,
            TICK - 5,
            3_000_000_000_000_000_000_000,
            -27_000_000,
            4,
        ),
        burn(TICK - 60, TICK + 60, 2_000_000_000_000_000_000, 5),
    ]
}

#[test]
fn replaying_the_archive_publishes_what_recording_did() {
    let mut venue = venue();
    let mut state = seeded();
    let mut replayed = state.books()[0].clone();
    let output = venue
        .apply_block(&mut state, &block(), &logs(), &HeldMarkets::default())
        .unwrap();
    // The other pool's swap is neither archived nor published.
    assert_eq!(output.rows.len(), 4);
    let live: Vec<MarketDataUpdate> = output.live.into_iter().map(|(_, update)| update).collect();
    let trades: Vec<_> = live
        .iter()
        .filter_map(MarketDataUpdate::as_trade_update)
        .collect();
    // A buy then a sell: v3's signs turned round to the swapper's.
    assert_eq!(
        trades.iter().map(|trade| trade.side).collect::<Vec<_>>(),
        [monte_core::Side::Buy, monte_core::Side::Sell]
    );
    assert_eq!((trades[0].size, trades[1].size), (1_000.0, 3_000.0));
    assert!((trades[0].price - 0.009 * 0.997).abs() < 1e-12);

    let mut from_archive = Vec::new();
    for (_, row) in output.rows {
        let row = row.resolve(&INCREMENTAL).unwrap();
        let row: StoredEvent = apache_avro::from_value(&row).unwrap();
        let (event, ctx) = from_stored_event(&row).unwrap();
        from_archive.extend(replayed.apply(&event.change().unwrap(), &ctx).unwrap());
    }
    assert_eq!(from_archive, live);
    assert_eq!(replayed.pool(), state.books()[0].pool());
    // The mint and burn cancel: the pool's positions are as they were.
    assert_eq!(state.books()[0].pool().net.len(), 2);
}

#[test]
fn the_filter_asks_for_the_pools_events() {
    let filters = venue().log_filters();
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0]["address"], serde_json::json!([POOL]));
    assert_eq!(filters[0]["topics"][0].as_array().unwrap().len(), 3);
}

#[test]
fn the_snapshot_row_holds_the_pools_state() {
    let state = seeded();
    let row = venue()
        .snapshot(&state, 0, &block(), 9)
        .unwrap()
        .unwrap()
        .resolve(&SNAPSHOT)
        .unwrap();
    let row: StoredSnapshot = apache_avro::from_value(&row).unwrap();
    assert_eq!(
        from_stored_snapshot(&row).unwrap(),
        *state.books()[0].pool()
    );
    let live = venue().live_snapshot(&state, 0, 9).unwrap();
    assert!(live.is_recorder_book_snapshot());
    let book = live.as_book_snapshot().unwrap();
    let curves = book.curves.as_deref().unwrap();
    assert_eq!(curves.asks.len(), book.asks.len());
    assert!(
        curves
            .asks
            .iter()
            .zip(&book.asks)
            .all(|(curve, level)| curve.price == level.price)
    );
}

#[test]
fn pool_book_reset_preserves_state_when_draw_fails() {
    let mut book = seeded().books()[0].clone();
    let before_pool = book.pool().clone();
    let before_bids = book.bids().clone();
    let before_asks = book.asks().clone();

    // A pool with an inconsistent negative net liquidity at tick+1 fails draw().
    let mut invalid = before_pool.clone();
    invalid.liquidity = 0;
    invalid.net.clear();
    invalid.net.insert(TICK + 1, -100);
    assert!(book.reset(invalid).is_err());
    assert_eq!(*book.pool(), before_pool);
    assert_eq!(*book.bids(), before_bids);
    assert_eq!(*book.asks(), before_asks);
}

#[tokio::test]
async fn verify_skips_old_blocks_and_logs_rpc_errors_for_recent_blocks() {
    crate::test_env::assert_recent_block_verification(16, |url| {
        let rpc = EvmRpcClient::new(url, None, 1).unwrap();
        let venue = PoolVenue::<Univ3>::new(143, vec![mon_usdc()], vec!["{}".to_owned()], rpc);
        let state = seeded();
        (venue, state)
    })
    .await;
}

#[test]
fn from_definition_propagates_inverted_flag() {
    let usdc = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
    let whype = monte_venues::clmm::ELYSIUM_WRAPPED_NATIVE;
    let def = definition::resolve(
        99901,
        "0x1111111111111111111111111111111111111111",
        POOL,
        &definition::ChainPool {
            factory: "0x1111111111111111111111111111111111111111".to_owned(),
            token0: monte_venues::evm::market_definition::Token {
                address: usdc.to_owned(),
                symbol: "USDC".to_owned(),
                decimals: 6,
            },
            token1: monte_venues::evm::market_definition::Token {
                address: whype.to_owned(),
                symbol: "WHYPE".to_owned(),
                decimals: 18,
            },
            fee: 500,
            tick_spacing: 10,
        },
    )
    .unwrap();
    assert!(def.inverted);
    let market = Univ3Market::from_definition(&def).unwrap();
    assert!(market.inverted);
    assert!(market.clmm().inverted);
    assert_eq!(market.instrument, "UNIV3.99901.HYPEUSDC_500");
    assert_eq!((market.base_decimals, market.quote_decimals), (6, 18));
}

#[test]
fn recorded_pool_parses_overrides_and_rejects_null() {
    let custom_factory = "0x9999999999999999999999999999999999999999";
    let json = format!(
        r#"{{
            "chain_id": 999,
            "pool_address": "{POOL}",
            "factory_address": "{custom_factory}",
            "expected_instrument": "UNIV3.999.HYPEUSDC_500"
        }}"#
    );
    let entry: RecordedPool = serde_json::from_str(&json).unwrap();
    assert_eq!(entry.factory_address.as_deref(), Some(custom_factory));
    assert_eq!(
        entry.expected_instrument.as_deref(),
        Some("UNIV3.999.HYPEUSDC_500")
    );
    check_expected_instrument(
        "UNIV3",
        POOL,
        "UNIV3.999.HYPEUSDC_500",
        entry.expected_instrument.as_deref(),
    )
    .unwrap();

    for null_field in [
        format!(r#"{{"chain_id": 999, "pool_address": "{POOL}", "factory_address": null}}"#),
        format!(r#"{{"chain_id": 999, "pool_address": "{POOL}", "expected_instrument": null}}"#),
    ] {
        assert!(serde_json::from_str::<RecordedPool>(&null_field).is_err());
    }
}
