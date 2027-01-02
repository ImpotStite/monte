//! What the recorder archives replays to exactly what it published live.
use super::*;
use crate::clmm::book::PoolBook;
use crate::clmm::math::sqrt_price_x96_at_tick;
use crate::clmm::venue::{PoolStates, PoolVenue};
use crate::onchain::{BlockRef, HeldMarkets, OnchainVenue};
use crate::univ4::store::{StoredSnapshot, from_stored_event};
use monte_engine::MarketDataUpdate;

const POOL: &str = "0x18a9fc874581f3ba12b7898f80a683c66fd5877fd74b26a85ba9a3a79c549954";
const OTHER_POOL: &str = "0x2855ec761217ba0606d84a9f7baf22e2663b0ba4dfce1036030a1bb400dbde3e";
const SENDER: &str = "0x00000000000000000000000099d7ac6a6250ebd314ec1900e7fa497c4f2d6558";
const TICK: i32 = -323_000;
const L: i128 = 6_000_000_000_000_000_000;

fn word_int(value: i128) -> String {
    hex::encode(monte_venues::evm::abi::int_word(value))
}

fn word_big(value: &num_bigint::BigUint) -> String {
    format!("{value:0>64x}")
}

fn log(topic0: &str, pool: &str, data: String, index: u64) -> RpcLog {
    RpcLog {
        address: Some(monte_venues::univ4::MONAD_POOL_MANAGER.to_owned()),
        topics: vec![topic0.to_owned(), pool.to_owned(), SENDER.to_owned()],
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

fn swap(tick: i32, amount0: i128, amount1: i128, index: u64) -> RpcLog {
    let lower = sqrt_price_x96_at_tick(tick);
    let price = &lower + (sqrt_price_x96_at_tick(tick + 1) - &lower) / 2u32;
    let data = format!(
        "0x{}{}{}{}{}{}",
        word_int(amount0),
        word_int(amount1),
        word_big(&price),
        word_int(L),
        word_int(i128::from(tick)),
        word_int(500),
    );
    log(swap_topic(), POOL, data, index)
}

fn modify(lower: i32, upper: i32, delta: i128, index: u64) -> RpcLog {
    let data = format!(
        "0x{}{}{}{}",
        word_int(i128::from(lower)),
        word_int(i128::from(upper)),
        word_int(delta),
        word_int(7),
    );
    log(modify_liquidity_topic(), POOL, data, index)
}

/// MON/USDC 0.05%, as resolved on mainnet.
fn mon_usdc() -> Univ4Market {
    Univ4Market {
        instrument: "UNIV4.143.MONUSDC_500".to_owned(),
        symbol: "143.MONUSDC_500".to_owned(),
        chain_id: 143,
        pool_manager: monte_venues::univ4::MONAD_POOL_MANAGER.to_owned(),
        pool_id: POOL.to_owned(),
        pool: monte_venues::evm::hex::parse_hash32(POOL).unwrap(),
        base_decimals: 18,
        quote_decimals: 6,
        lp_fee: 500,
        tick_spacing: 10,
        inverted: false,
    }
}

fn venue() -> PoolVenue<Univ4> {
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    PoolVenue::<Univ4>::new(143, vec![mon_usdc()], vec!["{}".to_owned()], rpc)
}

fn seeded() -> PoolStates {
    let mut pool = PoolState::empty();
    pool.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK);
    pool.tick = TICK;
    pool.modify(TICK - 1_000, TICK + 1_000, L).unwrap();
    PoolStates::new(vec![PoolBook::new(mon_usdc().clmm(), pool).unwrap()])
}

fn block() -> BlockRef {
    BlockRef {
        number: 16,
        hash: format!("0x{:064x}", 16),
        timestamp_ns: 1_795_921_806_000_000_000,
    }
}

/// Logs of a busy block: swaps either way, liquidity in and out, and a swap
/// on a pool not recorded.
fn logs() -> Vec<RpcLog> {
    vec![
        swap(TICK + 2, 1_000_000_000_000_000_000_000, -9_000_000, 1),
        modify(TICK - 40, TICK + 40, 2_000_000_000_000_000_000, 2),
        log(swap_topic(), OTHER_POOL, "0x".to_owned(), 3),
        swap(TICK - 5, -3_000_000_000_000_000_000_000, 27_000_000, 4),
        modify(TICK - 40, TICK + 40, -2_000_000_000_000_000_000, 5),
        // Two raw units in, one goes to the rounded-up input fee.
        swap(TICK - 5, -2, 1, 6),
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
    assert_eq!(output.rows.len(), 5);
    let live: Vec<MarketDataUpdate> = output.live.into_iter().map(|(_, update)| update).collect();
    let trades: Vec<_> = live
        .iter()
        .filter_map(MarketDataUpdate::as_trade_update)
        .collect();
    assert_eq!(trades.len(), 3);
    assert!((trades[0].price - 0.009 * 0.9995).abs() < 1e-12);
    assert!((trades[1].price - 0.009 / 0.9995).abs() < 1e-12);
    assert!((trades[2].price / 1e12 - 1.0).abs() < 1e-12);

    let mut from_archive = Vec::new();
    for (_, row) in output.rows {
        let row = row.resolve(&INCREMENTAL).unwrap();
        let row: StoredEvent = apache_avro::from_value(&row).unwrap();
        let (event, ctx) = from_stored_event(&row).unwrap();
        from_archive.extend(replayed.apply(&event.change(), &ctx).unwrap());
    }
    assert_eq!(from_archive, live);
    assert_eq!(replayed.pool(), state.books()[0].pool());
}

/// A held pool's book already holds the block, so its events change nothing.
#[test]
fn a_held_pool_skips_the_block() {
    let mut venue = venue();
    let mut state = seeded();
    let before = state.books()[0].pool().clone();
    let output = venue
        .apply_block(&mut state, &block(), &logs(), &HeldMarkets::new(vec![true]))
        .unwrap();
    assert!(output.rows.is_empty() && output.live.is_empty());
    assert_eq!(*state.books()[0].pool(), before);
}

#[test]
fn the_filter_asks_for_the_pools_events() {
    let filters = venue().log_filters();
    assert_eq!(filters.len(), 1);
    assert_eq!(
        filters[0]["address"],
        monte_venues::univ4::MONAD_POOL_MANAGER
    );
    assert_eq!(filters[0]["topics"][1], serde_json::json!([POOL]));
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
    assert_eq!(row.block_number, 16);
    assert_eq!(
        from_stored_snapshot(&row).unwrap(),
        *state.books()[0].pool()
    );
    let live = venue().live_snapshot(&state, 0, 9).unwrap();
    assert!(live.is_recorder_book_snapshot());
    // The price is on its tick's lower edge, so that tick has no bid part.
    let book = live.as_book_snapshot().unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (500, 501));
}

fn recorded_entry(fee: u32) -> RecordedPool {
    serde_json::from_value(serde_json::json!({
        "chain_id": 143,
        "pool_id": POOL,
        "currency0": "0x0000000000000000000000000000000000000000",
        "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
        "fee": fee,
        "tick_spacing": 10,
        "hooks": "0x0000000000000000000000000000000000000000",
    }))
    .unwrap()
}

/// The host lists the pool's key beside its ID, and the recorder refuses a
/// key that does not hash to it rather than search the chain for the right
/// one.
#[test]
fn a_listed_key_must_hash_to_its_pool_id() {
    assert_eq!(recorded_entry(500).key().unwrap().id_hex(), POOL);
    let error = recorded_entry(3000).key().unwrap_err().to_string();
    assert!(error.contains("hashes to"), "{error}");
}

fn other_market() -> Univ4Market {
    Univ4Market {
        instrument: "UNIV4.143.OTHER_500".to_owned(),
        symbol: "143.OTHER_500".to_owned(),
        pool_id: OTHER_POOL.to_owned(),
        pool: monte_venues::evm::hex::parse_hash32(OTHER_POOL).unwrap(),
        ..mon_usdc()
    }
}

fn swap_on(pool: &str, tick: i32, amount0: i128, amount1: i128, index: u64) -> RpcLog {
    let mut rpc_log = swap(tick, amount0, amount1, index);
    rpc_log.topics[1] = pool.to_owned();
    rpc_log
}

/// An error applying a log to one pool holds that pool without failing the
/// block or interrupting other pools in the same recorder.
#[test]
fn a_failing_pool_is_held_while_other_pools_keep_recording() {
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let mut venue = PoolVenue::<Univ4>::new(
        143,
        vec![mon_usdc(), other_market()],
        vec!["{}".to_owned(), "{}".to_owned()],
        rpc,
    );
    let mut pool0 = PoolState::empty();
    pool0.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK);
    pool0.tick = TICK;
    pool0.modify(TICK - 1_000, TICK + 1_000, L).unwrap();
    let pool1 = pool0.clone();
    let mut state = PoolStates::new(vec![
        PoolBook::new(mon_usdc().clmm(), pool0).unwrap(),
        PoolBook::new(other_market().clmm(), pool1).unwrap(),
    ]);

    // Pool 0 receives a liquidity removal larger than active liquidity, then a
    // valid swap in the same block; pool 1 receives two valid swaps.
    let block_logs = vec![
        swap_on(OTHER_POOL, TICK + 1, 1_000, -1_000, 1),
        modify(TICK - 10, TICK + 10, -(L + 1), 2),
        swap_on(POOL, TICK + 1, 1_000, -1_000, 3),
        swap_on(OTHER_POOL, TICK + 2, 1_000, -1_000, 4),
    ];
    let recording = crate::events::recording::Recording::start();
    let output = venue
        .apply_block(&mut state, &block(), &block_logs, &HeldMarkets::default())
        .unwrap();

    assert!(state.is_held(0));
    let lost = format!("univ4 {} apply_failed", mon_usdc().symbol());
    assert_eq!(recording.take_lost_books(), [lost]);
    assert!(!state.is_held(1));
    // Only pool 1's two swaps are archived and published.
    assert_eq!(output.rows.len(), 2);
    assert!(output.rows.iter().all(|(index, _)| *index == 1));
    assert!(!output.live.is_empty());
    assert!(output.live.iter().all(|(index, _)| *index == 1));
    // Held pool declines snapshots; healthy pool still snapshots normally.
    assert!(venue.snapshot(&state, 0, &block(), 9).unwrap().is_none());
    assert!(venue.live_snapshot(&state, 0, 9).is_none());
    assert!(venue.snapshot(&state, 1, &block(), 9).unwrap().is_some());
    assert!(venue.live_snapshot(&state, 1, 9).is_some());

    // Subsequent blocks continue skipping pool 0 while recording pool 1.
    let next_logs = vec![
        swap_on(POOL, TICK + 2, 1_000, -1_000, 1),
        swap_on(OTHER_POOL, TICK + 3, 1_000, -1_000, 2),
    ];
    let next = venue
        .apply_block(&mut state, &block(), &next_logs, &HeldMarkets::default())
        .unwrap();
    assert!(recording.take_lost_books().is_empty(), "logged once");
    assert_eq!(next.rows.len(), 1);
    assert_eq!(next.rows[0].0, 1);
    assert!(next.live.iter().all(|(index, _)| *index == 1));
}

#[test]
fn reconcile_pool_recovers_held_pool_and_holds_on_reset_error() {
    let market = mon_usdc();
    let mut book = seeded().books()[0].clone();

    // A held pool recovers when chain state resets cleanly.
    let mut chain = PoolState::empty();
    chain.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK + 5);
    chain.tick = TICK + 5;
    chain.modify(TICK - 1_000, TICK + 1_000, L).unwrap();
    let recording = crate::events::recording::Recording::start();
    assert!(!PoolVenue::<Univ4>::reconcile_pool(
        &market,
        &mut book,
        chain.clone(),
        true,
        17
    ));
    assert_eq!(*book.pool(), chain);
    assert!(
        recording.take_lost_books().is_empty(),
        "its loss was logged when it was held"
    );

    // An inconsistent chain state whose reset fails keeps the pool held instead
    // of propagating an error.
    let mut bad_chain = chain;
    bad_chain.tick = monte_venues::univ4::MAX_TICK;
    assert!(PoolVenue::<Univ4>::reconcile_pool(
        &market, &mut book, bad_chain, false, 18
    ));
    let lost = format!("univ4 {} snapshot_mismatch", market.symbol());
    assert_eq!(recording.take_lost_books(), [lost]);
}

#[test]
fn expected_instrument_is_parsed_and_enforced() {
    let json = format!(
        r#"{{
            "chain_id": 143,
            "pool_id": "{POOL}",
            "currency0": "0x0000000000000000000000000000000000000000",
            "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
            "fee": 500,
            "tick_spacing": 10,
            "hooks": "0x0000000000000000000000000000000000000000",
            "expected_instrument": "UNIV4.143.MONUSDC_500"
        }}"#
    );
    let entry: RecordedPool = serde_json::from_str(&json).unwrap();
    assert_eq!(
        entry.expected_instrument.as_deref(),
        Some("UNIV4.143.MONUSDC_500")
    );
    check_expected_instrument(
        "UNIV4",
        POOL,
        "UNIV4.143.MONUSDC_500",
        entry.expected_instrument.as_deref(),
    )
    .unwrap();
    check_expected_instrument("UNIV4", POOL, "UNIV4.143.MONUSDC_500", None).unwrap();

    let mismatch = check_expected_instrument(
        "UNIV4",
        POOL,
        "UNIV4.143.CBBTCUSDC_500",
        Some("UNIV4.143.USDCCBBTC_500"),
    )
    .unwrap_err();
    assert!(
        mismatch.to_string().contains("not expected_instrument"),
        "{mismatch}"
    );

    assert!(check_expected_instrument("UNIV4", POOL, "UNIV4.143.MONUSDC_500", Some("")).is_err());
    assert!(
        check_expected_instrument(
            "UNIV4",
            POOL,
            "UNIV4.143.MONUSDC_500",
            Some(" UNIV4.143.MONUSDC_500"),
        )
        .is_err()
    );

    let null_json = format!(
        r#"{{
            "chain_id": 143,
            "pool_id": "{POOL}",
            "currency0": "0x0000000000000000000000000000000000000000",
            "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
            "fee": 500,
            "tick_spacing": 10,
            "hooks": "0x0000000000000000000000000000000000000000",
            "expected_instrument": null
        }}"#
    );
    assert!(serde_json::from_str::<RecordedPool>(&null_json).is_err());
}

#[test]
fn pool_manager_address_override_parses_rejects_null_and_groups_log_filters() {
    let custom_manager = "0x9999999999999999999999999999999999999999";
    let json = format!(
        r#"{{
            "chain_id": 143,
            "pool_id": "{POOL}",
            "currency0": "0x0000000000000000000000000000000000000000",
            "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
            "fee": 500,
            "tick_spacing": 10,
            "hooks": "0x0000000000000000000000000000000000000000",
            "pool_manager_address": "{custom_manager}"
        }}"#
    );
    let entry: RecordedPool = serde_json::from_str(&json).unwrap();
    assert_eq!(entry.pool_manager_address.as_deref(), Some(custom_manager));

    let null_json = format!(
        r#"{{
            "chain_id": 143,
            "pool_id": "{POOL}",
            "currency0": "0x0000000000000000000000000000000000000000",
            "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
            "fee": 500,
            "tick_spacing": 10,
            "hooks": "0x0000000000000000000000000000000000000000",
            "pool_manager_address": null
        }}"#
    );
    assert!(serde_json::from_str::<RecordedPool>(&null_json).is_err());

    let mut other = mon_usdc();
    other.pool_id = OTHER_POOL.to_owned();
    other.pool_manager = custom_manager.to_owned();
    let filters = Univ4::log_filters(&[other, mon_usdc()]);
    assert_eq!(filters.len(), 2);
    assert_eq!(
        filters[0]["address"],
        monte_venues::univ4::MONAD_POOL_MANAGER
    );
    assert_eq!(filters[0]["topics"][1], serde_json::json!([POOL]));
    assert_eq!(filters[1]["address"], custom_manager);
    assert_eq!(filters[1]["topics"][1], serde_json::json!([OTHER_POOL]));
}

#[test]
fn from_definition_propagates_inverted_flag() {
    let usdc = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
    let cbbtc = "0xd18b7ec58cdf4876f6afebd3ed1730e4ce10414b";
    let key = PoolKey {
        currency0: parse_address(usdc).unwrap(),
        currency1: parse_address(cbbtc).unwrap(),
        fee: 500,
        tick_spacing: 10,
        hooks: [0; 20],
    };
    let def = definition::resolve(
        143,
        monte_venues::univ4::MONAD_POOL_MANAGER,
        &key,
        &monte_venues::evm::market_definition::Token {
            address: usdc.to_owned(),
            symbol: "USDC".to_owned(),
            decimals: 6,
        },
        &monte_venues::evm::market_definition::Token {
            address: cbbtc.to_owned(),
            symbol: "cbBTC".to_owned(),
            decimals: 8,
        },
    )
    .unwrap();
    assert!(def.inverted);
    let market = Univ4Market::from_definition(&def).unwrap();
    assert!(market.inverted);
    assert!(market.clmm().inverted);
    assert_eq!(market.instrument, "UNIV4.143.CBBTCUSDC_500");
    assert_eq!((market.base_decimals, market.quote_decimals), (6, 8));
}

#[test]
fn pool_of_requires_matching_pool_manager_address() {
    let pools = vec![mon_usdc()];
    let mut matching = swap(TICK + 2, 1_000, -1_000, 1);
    assert_eq!(Univ4::pool_of(&pools, &matching), Some(0));

    matching.address = Some("0x498581ff718922c3f8e6a244956af099b2652b2b".to_owned());
    assert_eq!(Univ4::pool_of(&pools, &matching), None);

    matching.address = None;
    assert_eq!(Univ4::pool_of(&pools, &matching), None);
}

#[test]
fn pool_venue_scopes_archive_root_and_lock_by_chain() {
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let monad = PoolVenue::<Univ4>::new(143, vec![mon_usdc()], vec!["{}".to_owned()], rpc.clone());
    let base = PoolVenue::<Univ4>::new(8453, vec![mon_usdc()], vec!["{}".to_owned()], rpc);
    assert_eq!(monad.archive_category().as_deref(), Some("143"));
    assert_eq!(base.archive_category().as_deref(), Some("8453"));
    assert_eq!(
        monad.archive_root(std::path::Path::new("/data")),
        std::path::PathBuf::from("/data/univ4/143")
    );
    assert_eq!(
        base.archive_root(std::path::Path::new("/data")),
        std::path::PathBuf::from("/data/univ4/8453")
    );
    assert_eq!(
        monad.legacy_archive_root(std::path::Path::new("/data")),
        Some(std::path::PathBuf::from("/data/univ4"))
    );
    assert_eq!(
        base.legacy_archive_root(std::path::Path::new("/data")),
        None
    );
}
