//! End-to-end Pendle V2 AMM recording, Avro persistence, live-vs-archive parity,
//! `verify()` reconciliation, and windowed `PendleHistoricalSource` replay tests.

use super::PendleMarket;
use super::book::PendlePoolBook;
use super::events::{
    PendleEvent, market_burn_topic, market_mint_topic, market_swap_topic,
    market_update_implied_rate_topic, yt_mint_topic, yt_new_interest_index_topic,
};
use super::math::PendlePoolState;
use super::replay::PendleHistoricalSource;
use super::run::{RecordedKind, RecordedMarket, resolve_entries};
use super::store::{
    INCREMENTAL, SNAPSHOT, StoredEvent, StoredSnapshot, from_stored_event, to_stored_event,
    to_stored_snapshot,
};
use super::venue::{PendleStates, PendleVenue, incremental_root, snapshot_root};
use crate::clmm::EventContext;
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::onchain::engine::{Engine, EngineSettings};
use crate::onchain::files::{WindowFile, publish as publish_window};
use crate::onchain::resolve::ResolveAt;
use crate::onchain::source::RpcLogSource;
use crate::onchain::test_chain::{FakeChain, address as hex_addr, string as hex_str, words};
use crate::onchain::{BlockRef, HeldMarkets, OnchainVenue};
use crate::replay::continuation::ReplayContinuation;
use apache_avro::Codec;
use monte_core::InstrumentId;
use monte_engine::MarketDataUpdate;
use monte_venues::evm::abi::{address_word, int_word, uint_word};
use monte_venues::evm::chains::MONAD_CHAIN_ID;
use monte_venues::evm::hex::parse_address;
use monte_venues::pendle::definition::{
    DEFINITION_SCHEMA_VERSION, MarketDefinition, PendleTokenKind,
};
use monte_venues::pendle::{MONAD_MARKET_FACTORY, MONAD_ROUTER};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let seq = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("{prefix}_{}_{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const MARKET: &str = "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b";
const SY: &str = "0xd1279361528c3c4588506e1746f81175dfa5f64e";
const PT: &str = "0x39148079bca3abf3f3b40f6f1c1b1ae1f2927d13";
const YT: &str = "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd";
const YIELD: &str = "0x211cc4dd073734da055fbf44a2b4667d5e5fe5d2";
const USDE: &str = "0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34";
const EXPIRY: u64 = 1_801_094_400;
const SCALAR_ROOT: i128 = 75_742_575_689_254_618_507;
const BLOCK_TS_S: u64 = 1_797_346_800; // aligned to minute boundary
const ROUTER_TOPIC: &str = "0x000000000000000000000000888888888889758f76e7103c6cbf23abbf58f946";

fn sample_state() -> PendlePoolState {
    PendlePoolState {
        total_pt: 6_439_981_011_968_969_223_184_988,
        total_sy: 5_350_338_913_335_879_107_022_296,
        total_lp: 5_867_731_671_742_178_651_248_252,
        scalar_root: SCALAR_ROOT,
        expiry: EXPIRY,
        ln_fee_rate_root: 1_440_392_983_174_847,
        reserve_fee_percent: 80,
        last_ln_implied_rate: 48_007_314_779_127_117,
        py_index: 1_263_510_328_141_625_962,
    }
}

pub(super) fn sample_definition(kind: PendleTokenKind) -> MarketDefinition {
    let prefix = kind.prefix();
    MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("PENDLE.143.{prefix}_SUSDE_28JAN2027_9BF15C"),
        chain_id: MONAD_CHAIN_ID,
        token_kind: kind,
        market_address: MARKET.to_owned(),
        factory_address: MONAD_MARKET_FACTORY.to_owned(),
        router_address: MONAD_ROUTER.to_owned(),
        sy_address: SY.to_owned(),
        pt_address: PT.to_owned(),
        yt_address: YT.to_owned(),
        yield_token_address: YIELD.to_owned(),
        accounting_asset_address: USDE.to_owned(),
        accounting_asset_type: 0,
        pt_symbol: "PT-sUSDE-28JAN2027".to_owned(),
        sy_symbol: "SY-sUSDE".to_owned(),
        accounting_asset_symbol: "USDe".to_owned(),
        pt_decimals: 18,
        sy_decimals: 18,
        accounting_asset_decimals: 18,
        is_scaled18: false,
        expiry: EXPIRY,
        scalar_root: SCALAR_ROOT.to_string(),
        market_version: 7,
    }
}

fn hex_words(items: &[[u8; 32]]) -> String {
    let mut out = String::from("0x");
    for w in items {
        out.push_str(&hex::encode(w));
    }
    out
}

fn make_log(addr: &str, topics: Vec<String>, data: String, tx_idx: u64, log_idx: u64) -> RpcLog {
    RpcLog {
        address: Some(addr.to_owned()),
        topics,
        data,
        block_number: "0x7cf0001".to_owned(),
        transaction_index: format!("0x{tx_idx:x}"),
        log_index: format!("0x{log_idx:x}"),
        transaction_hash: format!("0x{tx_idx:064x}"),
        block_hash: None,
        block_timestamp: None,
        removed: None,
        received_timestamp_ns: None,
    }
}

fn read_state_hex(state: &PendlePoolState) -> String {
    hex_words(&[
        int_word(state.total_pt),
        int_word(state.total_sy),
        int_word(state.total_lp),
        address_word(&[0x11; 20]),
        int_word(state.scalar_root),
        uint_word(u128::from(state.expiry)),
        uint_word(state.ln_fee_rate_root),
        uint_word(u128::from(state.reserve_fee_percent)),
        uint_word(state.last_ln_implied_rate),
    ])
}

fn populate_fake_chain(chain: &mut FakeChain, state: &PendlePoolState) {
    let market_b = parse_address(MARKET).unwrap();
    let router_b = parse_address(MONAD_ROUTER).unwrap();
    let sy_b = parse_address(SY).unwrap();
    let pt_b = parse_address(PT).unwrap();
    let yt_b = parse_address(YT).unwrap();
    let usde_b = parse_address(USDE).unwrap();

    chain.view(
        MONAD_MARKET_FACTORY,
        "isValidMarket(address)",
        &[address_word(&market_b)],
        words(&[1]),
    );
    chain.view(MARKET, "factory()", &[], hex_addr(MONAD_MARKET_FACTORY));
    chain.view(
        MARKET,
        "readTokens()",
        &[],
        hex_words(&[
            address_word(&sy_b),
            address_word(&pt_b),
            address_word(&yt_b),
        ]),
    );
    chain.view(MARKET, "expiry()", &[], words(&[u128::from(state.expiry)]));
    chain.view(
        MARKET,
        "readState(address)",
        &[address_word(&router_b)],
        read_state_hex(state),
    );
    chain.view(MARKET, "VERSION()", &[], words(&[7]));
    chain.view(SY, "symbol()", &[], hex_str("SY-sUSDE"));
    chain.view(SY, "decimals()", &[], words(&[18]));
    chain.view(SY, "yieldToken()", &[], hex_addr(YIELD));
    chain.view(
        SY,
        "assetInfo()",
        &[],
        hex_words(&[uint_word(0), address_word(&usde_b), uint_word(18)]),
    );
    chain.view(PT, "symbol()", &[], hex_str("PT-sUSDE-28JAN2027"));
    chain.view(PT, "decimals()", &[], words(&[18]));
    chain.view(YT, "decimals()", &[], words(&[18]));
    chain.view(YT, "pyIndexCurrent()", &[], words(&[state.py_index]));
    chain.view(USDE, "symbol()", &[], hex_str("USDe"));
}

/// The `pyIndex` values `updates` publish as feed scalars.
fn py_indexes(updates: &[MarketDataUpdate]) -> Vec<f64> {
    updates
        .iter()
        .filter_map(MarketDataUpdate::as_scalar_update)
        .map(|scalar| {
            assert_eq!(scalar.key, "py_index");
            scalar.finite_value().unwrap()
        })
        .collect()
}

#[test]
fn paired_pt_yt_venue_matches_archive_replay_and_attributes_trades_exclusively() {
    let pt_def = sample_definition(PendleTokenKind::Pt);
    let yt_def = sample_definition(PendleTokenKind::Yt);
    let pt_mkt = PendleMarket::from_definition(&pt_def).unwrap();
    let yt_mkt = PendleMarket::from_definition(&yt_def).unwrap();

    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let mut venue = PendleVenue::new(
        MONAD_CHAIN_ID,
        vec![pt_mkt.clone(), yt_mkt.clone()],
        vec![
            serde_json::to_string(&pt_def).unwrap(),
            serde_json::to_string(&yt_def).unwrap(),
        ],
        rpc,
        false,
    );

    // Log filters deduplicate market and YT addresses across paired PT/YT keys.
    let filters = venue.log_filters();
    assert_eq!(filters.len(), 2);
    assert_eq!(filters[0]["address"].as_array().unwrap().len(), 1);
    assert_eq!(filters[1]["address"].as_array().unwrap().len(), 1);

    let initial = sample_state();
    let start_ns = BLOCK_TS_S * 1_000_000_000;
    let mut state = PendleStates::new(vec![
        PendlePoolBook::new(pt_mkt.book_market(), initial.clone(), start_ns),
        PendlePoolBook::new(yt_mkt.book_market(), initial.clone(), start_ns),
    ]);
    let mut replayed_pt = state.books()[0].clone();
    let mut replayed_yt = state.books()[1].clone();

    let at = BlockRef {
        number: 131_042_227,
        hash: format!("0x{:064x}", 131_042_227),
        timestamp_ns: (BLOCK_TS_S + 2) as i64 * 1_000_000_000,
    };

    // Tx 0: NewInterestIndex + Mint; Tx 1: Pure PT Swap; Tx 2: YT Flash-Swap Sell; Tx 3: Burn.
    let logs = vec![
        make_log(
            YT,
            vec![
                yt_new_interest_index_topic().to_owned(),
                format!("0x{}", hex::encode(uint_word(initial.py_index + 1_000_000))),
            ],
            "0x".to_owned(),
            0,
            10,
        ),
        make_log(
            MARKET,
            vec![market_update_implied_rate_topic().to_owned()],
            hex_words(&[uint_word(initial.last_ln_implied_rate)]),
            0,
            11,
        ),
        make_log(
            MARKET,
            vec![market_mint_topic().to_owned(), ROUTER_TOPIC.to_owned()],
            hex_words(&[
                uint_word(1_000_000_000_000_000_000_000),
                uint_word(900_000_000_000_000_000_000),
                uint_word(1_100_000_000_000_000_000_000),
            ]),
            0,
            12,
        ),
        // Tx 1: Pure PT buy (`net_pt_out > 0`, no YT.Burn in callback).
        make_log(
            MARKET,
            vec![market_update_implied_rate_topic().to_owned()],
            hex_words(&[uint_word(47_950_000_000_000_000)]),
            1,
            20,
        ),
        make_log(
            MARKET,
            vec![
                market_swap_topic().to_owned(),
                ROUTER_TOPIC.to_owned(),
                ROUTER_TOPIC.to_owned(),
            ],
            hex_words(&[
                int_word(25_000_000_000_000_000_000_000),
                int_word(-19_680_000_000_000_000_000_000),
                uint_word(4_000_000_000_000_000_000),
                uint_word(3_200_000_000_000_000_000),
            ]),
            1,
            21,
        ),
        // Tx 2: YT flash-swap buy (`net_pt_out < 0` + `YT.Mint` inside callback).
        make_log(
            MARKET,
            vec![market_update_implied_rate_topic().to_owned()],
            hex_words(&[uint_word(48_050_000_000_000_000)]),
            2,
            30,
        ),
        make_log(
            YT,
            vec![
                yt_mint_topic().to_owned(),
                ROUTER_TOPIC.to_owned(),
                ROUTER_TOPIC.to_owned(),
                ROUTER_TOPIC.to_owned(),
            ],
            hex_words(&[
                uint_word(11_871_000_000_000_000_000_000),
                uint_word(15_000_000_000_000_000_000_000),
            ]),
            2,
            31,
        ),
        make_log(
            MARKET,
            vec![
                market_swap_topic().to_owned(),
                ROUTER_TOPIC.to_owned(),
                ROUTER_TOPIC.to_owned(),
            ],
            hex_words(&[
                int_word(-15_000_000_000_000_000_000_000),
                int_word(11_800_000_000_000_000_000_000),
                uint_word(2_500_000_000_000_000_000),
                uint_word(2_000_000_000_000_000_000),
            ]),
            2,
            32,
        ),
        // Tx 3: Burn LP.
        make_log(
            MARKET,
            vec![market_update_implied_rate_topic().to_owned()],
            hex_words(&[uint_word(48_050_000_000_000_000)]),
            3,
            40,
        ),
        make_log(
            MARKET,
            vec![
                market_burn_topic().to_owned(),
                ROUTER_TOPIC.to_owned(),
                ROUTER_TOPIC.to_owned(),
            ],
            hex_words(&[
                uint_word(500_000_000_000_000_000_000),
                uint_word(450_000_000_000_000_000_000),
                uint_word(550_000_000_000_000_000_000),
            ]),
            3,
            41,
        ),
    ];

    let applied = venue
        .apply_block(&mut state, &at, &logs, &HeldMarkets::default())
        .unwrap();
    // 5 correlated events (NewInterestIndex, Mint, PT Swap, YT Swap, Burn) × 2 markets = 10 Avro rows.
    assert_eq!(applied.rows.len(), 10);

    let mut live_by_mkt: BTreeMap<usize, Vec<MarketDataUpdate>> = BTreeMap::new();
    for (idx, update) in applied.live {
        live_by_mkt.entry(idx).or_default().push(update);
    }
    // PT gets exactly 1 trade (Tx 1), YT gets exactly 1 trade (Tx 2).
    assert_eq!(
        live_by_mkt[&0]
            .iter()
            .filter(|u| u.as_trade_update().is_some())
            .count(),
        1
    );
    assert_eq!(
        live_by_mkt[&1]
            .iter()
            .filter(|u| u.as_trade_update().is_some())
            .count(),
        1
    );

    // Both publish the new index once, and only for the event that moved it.
    for index in 0..2 {
        assert_eq!(
            py_indexes(&live_by_mkt[&index]),
            [(initial.py_index + 1_000_000) as f64 / 1e18]
        );
    }

    // Exact live-vs-archive parity for both PT and YT!
    let mut replayed_pt_updates = Vec::new();
    let mut replayed_yt_updates = Vec::new();
    for (idx, row) in applied.rows {
        let resolved = row.resolve(&INCREMENTAL).unwrap();
        let stored: StoredEvent = apache_avro::from_value(&resolved).unwrap();
        let (event, ctx) = from_stored_event(&stored).unwrap();
        if idx == 0 {
            replayed_pt_updates.extend(replayed_pt.apply(&event, &ctx).unwrap());
        } else {
            replayed_yt_updates.extend(replayed_yt.apply(&event, &ctx).unwrap());
        }
    }
    assert_eq!(replayed_pt_updates, live_by_mkt[&0]);
    assert_eq!(replayed_yt_updates, live_by_mkt[&1]);

    // Verify snapshot encodes updated `pyIndex` and reserves.
    let snap_val = venue
        .snapshot(&state, 0, &at, at.timestamp_ns)
        .unwrap()
        .unwrap();
    let snap: StoredSnapshot = apache_avro::from_value(&snap_val).unwrap();
    assert_eq!(snap.py_index, (initial.py_index + 1_000_000).to_string());

    // A historical decode error must stop publication of the incomplete window.
    let mut malformed = logs;
    for log in &mut malformed {
        log.data = "0x".to_owned();
    }
    assert!(
        venue
            .apply_block(&mut state, &at, &malformed, &HeldMarkets::default())
            .is_err()
    );
}

/// The first index call from maturity on settles YT interest, moved or not.
#[test]
fn unchanged_index_calls_are_archived_from_maturity_on() {
    let definition = sample_definition(PendleTokenKind::Yt);
    let market = PendleMarket::from_definition(&definition).unwrap();
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let definitions = vec![serde_json::to_string(&definition).unwrap()];
    let mut venue = PendleVenue::new(
        MONAD_CHAIN_ID,
        vec![market.clone()],
        definitions,
        rpc,
        false,
    );
    let index_log = |index: u128, log_idx| {
        let topics = vec![
            yt_new_interest_index_topic().to_owned(),
            format!("0x{}", hex::encode(uint_word(index))),
        ];
        make_log(YT, topics, "0x".to_owned(), 0, log_idx)
    };
    let py_index = sample_state().py_index;
    let logs = [
        index_log(py_index, 0),
        index_log(py_index, 1),
        index_log(py_index + 5, 2),
    ];
    for (timestamp_s, expected) in [(EXPIRY - 1, 1), (EXPIRY, 2), (EXPIRY + 551, 2)] {
        let book = PendlePoolBook::new(
            market.book_market(),
            sample_state(),
            timestamp_s * 1_000_000_000,
        );
        let mut state = PendleStates::new(vec![book]);
        let at = BlockRef {
            number: 1,
            timestamp_ns: (timestamp_s * 1_000_000_000) as i64,
            hash: "0x0".to_owned(),
        };
        let applied = venue
            .apply_block(&mut state, &at, &logs, &HeldMarkets::default())
            .unwrap();
        assert_eq!(applied.rows.len(), expected, "{timestamp_s}");
    }
}

#[tokio::test]
async fn fake_chain_records_backfill_and_replays_continuous_windows() {
    let initial = sample_state();
    let mut chain = FakeChain::new(100, BLOCK_TS_S, 320);
    populate_fake_chain(&mut chain, &initial);
    let url = chain.serve();
    let rpc = EvmRpcClient::new(url, None, 5).unwrap();

    // Resolve `kind = Both` entry into paired PT and YT definitions.
    let defs = resolve_entries(
        &rpc,
        ResolveAt::Range {
            start: 101,
            end: 310,
        },
        MONAD_CHAIN_ID,
        vec![RecordedMarket {
            chain_id: MONAD_CHAIN_ID,
            market_address: MARKET.to_owned(),
            kind: RecordedKind::Both,
            factory_address: None,
            router_address: None,
            expected_instrument: None,
            expected_pt_instrument: Some("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C".to_owned()),
            expected_yt_instrument: Some("PENDLE.143.YT_SUSDE_28JAN2027_9BF15C".to_owned()),
        }],
    )
    .await
    .unwrap();
    assert_eq!(defs.len(), 2);

    let pools: Vec<PendleMarket> = defs
        .iter()
        .map(PendleMarket::from_definition)
        .collect::<anyhow::Result<_>>()
        .unwrap();
    let defs_json: Vec<String> = defs
        .iter()
        .map(|d| serde_json::to_string(d).unwrap())
        .collect();

    let tmp = TempDir::new("pendle_venue_test");

    let venue = PendleVenue::new(MONAD_CHAIN_ID, pools, defs_json, rpc.clone(), false);
    let source = RpcLogSource::new(rpc.clone());
    let settings = EngineSettings {
        root: tmp.path(),
        segment_ns: 60 * 1_000_000_000,
        snapshot_ns: 60 * 1_000_000_000,
        batch: 100,
        codec: Codec::Zstandard(apache_avro::ZstandardSettings::default()),
        spool: None,
        follow: false,
        write_in_background: false,
    };

    #[derive(Default)]
    struct Capture(Vec<MarketDataUpdate>);
    impl crate::onchain::live::LiveSink for Capture {
        fn publish(
            &mut self,
            _: &str,
            _: &str,
            _: &crate::onchain::MarketKey,
            _: i64,
            _: i64,
            updates: Vec<MarketDataUpdate>,
        ) {
            self.0.extend(updates);
        }
    }

    let mut engine = Engine::open(venue, &source, &settings, 101).await.unwrap();
    use crate::onchain::proposed_logs::ProposedBlock;
    use crate::onchain::speculative::{Speculator, Tee};
    let mut sink = Capture::default();
    engine
        .record_to(&source, &settings, &mut sink, 159)
        .await
        .unwrap();
    engine.start_live(&mut sink);
    let mut proposed = Speculator::new(Capture::default(), settings.snapshot_ns);
    proposed.start(&engine);
    let generation = proposed.generation();
    let block = ProposedBlock {
        number: 160,
        hash: format!("0x{:064x}", 160),
        parent_hash: format!("0x{:064x}", 159),
        timestamp_ns: (BLOCK_TS_S + 60) as i64 * 1_000_000_000,
        logs_bloom: None,
    };
    proposed.on_proposed(block.clone());
    proposed.apply_proposed(&mut engine, generation, block, vec![]);
    let mut tee = Tee::new(&mut sink, proposed.base());
    engine
        .record_to(&source, &settings, &mut tee, 160)
        .await
        .unwrap();
    proposed
        .on_finalized(&engine, &source, tee.into_forwarded())
        .await
        .unwrap();
    assert_eq!(
        proposed.generation(),
        generation,
        "quiet boundary must not resync"
    );
    assert_eq!(proposed.sink().0, sink.0);
    // Each of the four snapshots carries the index after its book.
    assert_eq!(sink.0.len(), 10);
    let index = initial.py_index as f64 / 1e18;
    assert_eq!(py_indexes(&sink.0), [index; 4]);
    for pair in [0, 2, 6, 8].map(|at| &sink.0[at..at + 2]) {
        assert!(pair[0].is_recorder_book_snapshot());
        assert!(pair[1].as_scalar_update().is_some());
    }
    let books: Vec<_> = sink
        .0
        .iter()
        .filter(|update| update.as_scalar_update().is_none())
        .collect();
    // A continuous subscriber applying the diff must match a new subscriber.
    for index in 0..2 {
        let old = books[index].as_book_snapshot().unwrap();
        let delta = books[2 + index].as_multi_level_book_update().unwrap();
        let fresh = books[4 + index].as_book_snapshot().unwrap();
        assert_ne!(old.bids[0].price, fresh.bids[0].price);
        for (side, before, after) in [
            (monte_core::Side::Buy, &old.bids, &fresh.bids),
            (monte_core::Side::Sell, &old.asks, &fresh.asks),
        ] {
            let levels = |rows: &[monte_feed::FeedBookLevel]| {
                rows.iter()
                    .map(|level| (level.price.to_bits(), level.quantity()))
                    .collect::<BTreeMap<_, _>>()
            };
            let mut actual = levels(before);
            for change in delta.updates.iter().filter(|c| c.side == side) {
                let key = change.price.to_bits();
                assert_eq!(actual.remove(&key).unwrap_or_default(), change.qty_before);
                if change.qty_after > 0.0 {
                    actual.insert(key, change.qty_after);
                }
            }
            assert_eq!(actual, levels(after));
        }
    }
    engine
        .record_to(&source, &settings, &mut sink, 310)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();

    // Replay both PT and YT across two 60-second continuation windows.
    for inst_str in [
        "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
        "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
    ] {
        let inst = InstrumentId::from(inst_str);
        let mut cont = ReplayContinuation::default();
        let w1_start = (BLOCK_TS_S + 60) * 1_000_000_000;
        let w1_end = (BLOCK_TS_S + 120) * 1_000_000_000;
        let w2_end = (BLOCK_TS_S + 180) * 1_000_000_000;

        let p1 = PendleHistoricalSource
            .load_packets(
                tmp.path(),
                &inst,
                w1_start,
                w1_end,
                false,
                Some(&mut cont),
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert!(!p1.is_empty(), "{inst_str} window 1 should seed snapshot");
        let snap = p1[0].updates()[0].as_book_snapshot().unwrap();
        assert!(snap.bids[0].price < snap.asks[0].price);
        assert_eq!(py_indexes(p1[0].updates()), [index]);

        // Second window invokes `refresh_on_continue` (time-to-expiry drift redraw!).
        let p2 = PendleHistoricalSource
            .load_packets(
                tmp.path(),
                &inst,
                w1_end,
                w2_end,
                false,
                Some(&mut cont),
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert!(
            !p2.is_empty(),
            "{inst_str} window 2 should emit refresh_on_continue update for timeToExpiry drift"
        );
        // The index did not move, so only the seed publishes it.
        for packet in p1[1..].iter().chain(&p2) {
            assert!(py_indexes(packet.updates()).is_empty());
        }
    }
}

#[tokio::test]
async fn resolve_entries_rejects_mismatched_expected_instrument_fields() {
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let cases = [
        (
            RecordedKind::Pt,
            None,
            None,
            Some("PENDLE.143.YT_SUSDE_28JAN2027_9BF15C".to_owned()),
            "expected_yt_instrument",
        ),
        (
            RecordedKind::Yt,
            None,
            Some("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C".to_owned()),
            None,
            "expected_pt_instrument",
        ),
        (
            RecordedKind::Pt,
            Some("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C".to_owned()),
            Some("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C".to_owned()),
            None,
            "set only one",
        ),
        (
            RecordedKind::Yt,
            Some("PENDLE.143.YT_SUSDE_28JAN2027_9BF15C".to_owned()),
            None,
            Some("PENDLE.143.YT_SUSDE_28JAN2027_9BF15C".to_owned()),
            "set only one",
        ),
    ];

    for (kind, expected_instrument, expected_pt_instrument, expected_yt_instrument, needle) in cases
    {
        let err = resolve_entries(
            &rpc,
            ResolveAt::Latest,
            MONAD_CHAIN_ID,
            vec![RecordedMarket {
                chain_id: MONAD_CHAIN_ID,
                market_address: MARKET.to_owned(),
                kind,
                factory_address: None,
                router_address: None,
                expected_instrument,
                expected_pt_instrument,
                expected_yt_instrument,
            }],
        )
        .await
        .expect_err("mismatched expected_* field must fail before RPC resolution");
        assert!(
            err.to_string().contains(needle),
            "expected error containing {needle:?}, got: {err:#}"
        );
    }
}

#[tokio::test]
async fn verify_repairs_dynamic_fee_py_index_and_core_reserve_drift_on_pt_and_yt() {
    let pt_def = sample_definition(PendleTokenKind::Pt);
    let yt_def = sample_definition(PendleTokenKind::Yt);
    let pt_mkt = PendleMarket::from_definition(&pt_def).unwrap();
    let yt_mkt = PendleMarket::from_definition(&yt_def).unwrap();
    let defs_json = vec![
        serde_json::to_string(&pt_def).unwrap(),
        serde_json::to_string(&yt_def).unwrap(),
    ];

    // Use a recent block timestamp so both dynamic and core-reserve verify paths run,
    // and set expiry relative to `now_s` so the test never expires in the future.
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let now_ns = now_s * 1_000_000_000;
    let mut initial = sample_state();
    initial.expiry = now_s + 45 * 86_400;
    let mut state = PendleStates::new(vec![
        PendlePoolBook::new(pt_mkt.book_market(), initial.clone(), now_ns),
        PendlePoolBook::new(yt_mkt.book_market(), initial.clone(), now_ns),
    ]);

    let pt_bbo_before = (
        state.books()[0].bids().values().next_back().unwrap().price,
        state.books()[0].asks().values().next().unwrap().price,
    );
    let yt_bbo_before = (
        state.books()[1].bids().values().next_back().unwrap().price,
        state.books()[1].asks().values().next().unwrap().price,
    );
    let pt_spread_before = pt_bbo_before.1 - pt_bbo_before.0;
    let yt_spread_before = yt_bbo_before.1 - yt_bbo_before.0;

    // Case 1: dynamic router `lnFeeRateRoot` jumps from overridden (0.144%) to base (0.319%),
    // plus `reserveFeePercent` and `pyIndex` advance on-chain.
    let mut fee_drifted = initial.clone();
    fee_drifted.ln_fee_rate_root = 3_194_890_896_519_197;
    fee_drifted.reserve_fee_percent = 90;
    fee_drifted.py_index = initial.py_index + 5_000_000_000_000_000;

    let mut chain_fee = FakeChain::new(100, now_s, 110);
    populate_fake_chain(&mut chain_fee, &fee_drifted);
    let rpc_fee = EvmRpcClient::new(chain_fee.serve(), None, 5).unwrap();
    let venue_fee = PendleVenue::new(
        MONAD_CHAIN_ID,
        vec![pt_mkt.clone(), yt_mkt.clone()],
        defs_json.clone(),
        rpc_fee,
        true,
    );
    let at = BlockRef {
        number: 105,
        hash: format!("0x{:064x}", 105),
        timestamp_ns: now_ns as i64,
    };
    let outcome = venue_fee.verify(&mut state, &at).await.unwrap();
    assert!(outcome.state_changed);
    assert_eq!(
        outcome.updates.len(),
        4,
        "dynamic fee/pyIndex drift must emit a redraw and the index for both PT and YT"
    );
    for index in 0..2 {
        let updates: Vec<_> = outcome
            .updates
            .iter()
            .filter(|(market, _)| *market == index)
            .map(|(_, update)| update.clone())
            .collect();
        assert!(updates[0].as_multi_level_book_update().is_some());
        assert_eq!(py_indexes(&updates), [fee_drifted.py_index as f64 / 1e18]);
    }
    for idx in 0..2 {
        assert_eq!(
            state.books()[idx].pool().ln_fee_rate_root,
            fee_drifted.ln_fee_rate_root
        );
        assert_eq!(state.books()[idx].pool().reserve_fee_percent, 90);
        assert_eq!(state.books()[idx].pool().py_index, fee_drifted.py_index);
    }
    let pt_bbo_after = (
        state.books()[0].bids().values().next_back().unwrap().price,
        state.books()[0].asks().values().next().unwrap().price,
    );
    let yt_bbo_after = (
        state.books()[1].bids().values().next_back().unwrap().price,
        state.books()[1].asks().values().next().unwrap().price,
    );
    assert!(pt_bbo_after.1 - pt_bbo_after.0 > pt_spread_before * 1.8);
    assert!(yt_bbo_after.1 - yt_bbo_after.0 > yt_spread_before * 1.8);
    assert!((pt_bbo_after.0 + yt_bbo_after.1 - 1.0).abs() < 1e-12);
    assert!((pt_bbo_after.1 + yt_bbo_after.0 - 1.0).abs() < 1e-12);

    // Case 2: core reserve drift on a recent block resets both PT and YT to chain state.
    let mut core_drifted = fee_drifted.clone();
    core_drifted.total_pt += 250_000_000_000_000_000_000_000;
    let mut chain_core = FakeChain::new(100, now_s, 110);
    populate_fake_chain(&mut chain_core, &core_drifted);
    let rpc_core = EvmRpcClient::new(chain_core.serve(), None, 5).unwrap();
    let venue_core = PendleVenue::new(
        MONAD_CHAIN_ID,
        vec![pt_mkt, yt_mkt],
        defs_json,
        rpc_core,
        true,
    );
    let outcome_core = venue_core.verify(&mut state, &at).await.unwrap();
    assert!(outcome_core.state_changed);
    assert_eq!(outcome_core.updates.len(), 2);
    assert_eq!(state.books()[0].pool().total_pt, core_drifted.total_pt);
    assert_eq!(state.books()[1].pool().total_pt, core_drifted.total_pt);
}

#[test]
fn replay_refuses_events_without_snapshot_and_applies_fee_jump_on_continue() {
    let pt_def = sample_definition(PendleTokenKind::Pt);
    let yt_def = sample_definition(PendleTokenKind::Yt);
    let pt_mkt = PendleMarket::from_definition(&pt_def).unwrap();
    let yt_mkt = PendleMarket::from_definition(&yt_def).unwrap();
    let initial = sample_state();
    let mut fee_jumped = initial.clone();
    fee_jumped.total_pt += 250_000_000_000_000_000_000_000;
    fee_jumped.ln_fee_rate_root = 3_194_890_896_519_197;
    fee_jumped.py_index = initial.py_index + 3_000_000_000_000_000;

    let tmp = TempDir::new("pendle_replay_edge");
    let codec = Codec::Null;
    let t0_ns = BLOCK_TS_S as i64 * 1_000_000_000;
    // A resumed recording can start off the minute boundary.
    let t1_ns = (BLOCK_TS_S + 72) as i64 * 1_000_000_000;
    let t2_ns = (BLOCK_TS_S + 120) as i64 * 1_000_000_000;

    // 1. Write an incremental Swap event for PT with NO snapshot -> replay must refuse it.
    let pt_meta = vec![("market_definition", serde_json::to_string(&pt_def).unwrap())];
    let swap_ctx = EventContext {
        timestamp_ns: (BLOCK_TS_S + 10) * 1_000_000_000,
        block_number: 110,
        transaction_index: 0,
        log_index: 1,
        transaction_hash: format!("0x{:064x}", 1),
    };
    let swap_ev = PendleEvent::Swap {
        caller: MONAD_ROUTER.to_owned(),
        receiver: MONAD_ROUTER.to_owned(),
        net_pt_out: 1_000_000_000_000_000_000,
        net_sy_out: -787_000_000_000_000_000,
        net_sy_fee: 1_000_000_000_000_000,
        net_sy_to_reserve: 800_000_000_000_000,
        last_ln_implied_rate: Some(initial.last_ln_implied_rate),
        is_yt_trade: false,
        yt_amount: None,
    };
    let ev_val = apache_avro::to_value(to_stored_event(&swap_ev, &swap_ctx).unwrap()).unwrap();
    publish_window(
        &WindowFile {
            market_dir: incremental_root(tmp.path(), &pt_mkt),
            start_ns: t0_ns,
            end_ns: t1_ns,
            schema: &INCREMENTAL,
            rows: &[ev_val],
            metadata: &pt_meta,
        },
        codec,
        None,
    )
    .unwrap();

    let pt_inst = InstrumentId::from(pt_def.instrument.as_str());
    let no_snap_err = PendleHistoricalSource
        .load_packets(
            tmp.path(),
            &pt_inst,
            t0_ns as u64,
            t1_ns as u64,
            false,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .expect_err("replaying Pendle events without a prior snapshot must fail");
    assert!(
        no_snap_err.to_string().contains("no snapshot"),
        "expected 'no snapshot' error, got: {no_snap_err:#}"
    );

    // 2. Write snapshots for window 1 (initial fee) and window 2 (jumped router fee + pyIndex)
    // for both PT and YT, then verify `refresh_on_continue` widens spreads on window 2.
    let block_hash_1 = format!("0x{:064x}", 100);
    let block_hash_2 = format!("0x{:064x}", 220);
    let snap1 =
        apache_avro::to_value(to_stored_snapshot(&initial, t0_ns, 100, &block_hash_1).unwrap())
            .unwrap();
    let snap2 =
        apache_avro::to_value(to_stored_snapshot(&fee_jumped, t1_ns, 220, &block_hash_2).unwrap())
            .unwrap();

    for (mkt, def) in [(&pt_mkt, &pt_def), (&yt_mkt, &yt_def)] {
        let meta = vec![("market_definition", serde_json::to_string(def).unwrap())];
        // This block shares the snapshot timestamp but follows its last block.
        let boundary_ctx = EventContext {
            timestamp_ns: t1_ns as u64,
            block_number: 221,
            ..swap_ctx.clone()
        };
        let row = to_stored_event(&swap_ev, &boundary_ctx).unwrap();
        publish_window(
            &WindowFile {
                market_dir: incremental_root(tmp.path(), mkt),
                start_ns: t1_ns,
                end_ns: t2_ns,
                schema: &INCREMENTAL,
                rows: &[apache_avro::to_value(row).unwrap()],
                metadata: &meta,
            },
            codec,
            None,
        )
        .unwrap();
        publish_window(
            &WindowFile {
                market_dir: snapshot_root(tmp.path(), mkt),
                start_ns: t0_ns,
                end_ns: t1_ns,
                schema: &SNAPSHOT,
                rows: std::slice::from_ref(&snap1),
                metadata: &meta,
            },
            codec,
            None,
        )
        .unwrap();
        publish_window(
            &WindowFile {
                market_dir: snapshot_root(tmp.path(), mkt),
                start_ns: t1_ns,
                end_ns: t2_ns,
                schema: &SNAPSHOT,
                rows: std::slice::from_ref(&snap2),
                metadata: &meta,
            },
            codec,
            None,
        )
        .unwrap();

        let inst = InstrumentId::from(def.instrument.as_str());
        let mut cont = ReplayContinuation::default();
        let p1 = PendleHistoricalSource
            .load_packets(
                tmp.path(),
                &inst,
                t0_ns as u64,
                t1_ns as u64,
                false,
                Some(&mut cont),
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        let s1 = p1[0].updates()[0].as_book_snapshot().unwrap();
        let spread_w1 = s1.asks[0].price - s1.bids[0].price;

        let p2 = PendleHistoricalSource
            .load_packets(
                tmp.path(),
                &inst,
                t1_ns as u64,
                t2_ns as u64,
                false,
                Some(&mut cont),
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(p2.len(), 2, "{inst} must refresh before the same-time swap");
        let mut expected = PendlePoolBook::new(mkt.book_market(), fee_jumped.clone(), t1_ns as u64);
        let expected_swap = expected.apply(&swap_ev, &boundary_ctx).unwrap();
        assert_eq!(p2[1].updates(), expected_swap.as_slice());
        let whole = PendleHistoricalSource
            .load_packets(
                tmp.path(),
                &inst,
                t0_ns as u64,
                t2_ns as u64,
                true,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(whole, [p1, p2.clone()].concat());
        let mut shifted = ReplayContinuation::default();
        let mut pieces = Vec::new();
        let middle = t1_ns + 30_000_000_000;
        for (start, end) in [(t0_ns, middle), (middle, t2_ns)] {
            pieces.extend(
                PendleHistoricalSource
                    .load_packets(
                        tmp.path(),
                        &inst,
                        start as u64,
                        end as u64,
                        false,
                        Some(&mut shifted),
                        #[cfg(feature = "profiling")]
                        None,
                    )
                    .unwrap(),
            );
        }
        assert_eq!(pieces, whole);
        let upd = p2[0].updates()[0].as_multi_level_book_update().unwrap();
        let expected = PendlePoolBook::new(mkt.book_market(), fee_jumped.clone(), t1_ns as u64);
        for ch in upd.updates.iter().filter(|ch| ch.qty_after > 0.0) {
            let levels = match ch.side {
                monte_core::Side::Buy => expected.bids(),
                monte_core::Side::Sell => expected.asks(),
            };
            assert_eq!(levels[&ch.price.to_bits()].quantity, ch.qty_after);
        }
        // Best bid and best ask after the fee jump must reflect the widened spread.
        let mut best_bid = 0.0_f64;
        let mut best_ask = f64::INFINITY;
        for ch in &upd.updates {
            if ch.qty_after > 0.0 {
                match ch.side {
                    monte_core::Side::Buy => best_bid = best_bid.max(ch.price),
                    monte_core::Side::Sell => best_ask = best_ask.min(ch.price),
                }
            }
        }
        assert!(
            best_ask - best_bid > spread_w1 * 1.8,
            "{inst} refresh_on_continue did not widen spread after lnFeeRateRoot jump \
             (before={spread_w1}, after={})",
            best_ask - best_bid
        );
    }
}

#[tokio::test]
async fn seed_and_verify_keep_router_specific_fees() {
    let pt = sample_definition(PendleTokenKind::Pt);
    let mut yt = sample_definition(PendleTokenKind::Yt);
    yt.router_address = "0x1111111111111111111111111111111111111111".to_owned();
    let initial = sample_state();
    let mut alternate = initial.clone();
    alternate.ln_fee_rate_root *= 2;
    let mut chain = FakeChain::new(100, BLOCK_TS_S, 110);
    populate_fake_chain(&mut chain, &initial);
    chain.view(
        MARKET,
        "readState(address)",
        &[address_word(&parse_address(&yt.router_address).unwrap())],
        read_state_hex(&alternate),
    );
    let venue = PendleVenue::new(
        MONAD_CHAIN_ID,
        vec![
            PendleMarket::from_definition(&pt).unwrap(),
            PendleMarket::from_definition(&yt).unwrap(),
        ],
        vec![
            serde_json::to_string(&pt).unwrap(),
            serde_json::to_string(&yt).unwrap(),
        ],
        EvmRpcClient::new(chain.serve(), None, 5).unwrap(),
        false,
    );
    let at = BlockRef {
        number: 100,
        hash: format!("0x{:064x}", 100),
        timestamp_ns: BLOCK_TS_S as i64 * 1_000_000_000,
    };
    let mut state = venue
        .seed(Path::new("."), Some(&at))
        .await
        .unwrap()
        .unwrap()
        .state;
    assert_eq!(state.books()[0].pool(), &initial);
    assert_eq!(state.books()[1].pool(), &alternate);
    assert!(!venue.verify(&mut state, &at).await.unwrap().state_changed);
}

#[tokio::test]
async fn pruned_historical_read_does_not_delay_other_fee_repairs() {
    let pt = sample_definition(PendleTokenKind::Pt);
    let mut yt = sample_definition(PendleTokenKind::Yt);
    yt.router_address = "0x1111111111111111111111111111111111111111".to_owned();
    let initial = sample_state();
    let mut updated = initial.clone();
    updated.ln_fee_rate_root *= 2;
    let mut chain = FakeChain::new(100, BLOCK_TS_S, 110);
    populate_fake_chain(&mut chain, &updated);
    chain.missing_view_error = Some("historical state unavailable");
    let pools = [pt, yt]
        .iter()
        .map(|def| PendleMarket::from_definition(def).unwrap())
        .collect::<Vec<_>>();
    let ts = BLOCK_TS_S * 1_000_000_000;
    let mut state = PendleStates::new(
        pools
            .iter()
            .map(|pool| PendlePoolBook::new(pool.book_market(), initial.clone(), ts))
            .collect(),
    );
    let venue = PendleVenue::new(
        MONAD_CHAIN_ID,
        pools,
        vec![String::new(); 2],
        EvmRpcClient::new(chain.serve(), None, 5).unwrap(),
        false,
    );
    let at = BlockRef {
        number: 100,
        hash: format!("0x{:064x}", 100),
        timestamp_ns: ts as i64,
    };
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        venue.verify(&mut state, &at),
    )
    .await
    .expect("pruned reads must skip state-lag backoff")
    .unwrap();
    assert!(outcome.state_changed);
    assert_eq!(state.books()[0].pool(), &updated);
    assert_eq!(state.books()[1].pool(), &initial);
}

#[test]
fn replay_starting_before_first_snapshot_does_not_double_apply_same_block_event() {
    let pt_def = sample_definition(PendleTokenKind::Pt);
    let pt_mkt = PendleMarket::from_definition(&pt_def).unwrap();
    let pt_meta = vec![("market_definition", serde_json::to_string(&pt_def).unwrap())];
    let tmp = TempDir::new("pendle_replay_before_first_snap");
    let codec = Codec::Null;

    let t_start_ns = BLOCK_TS_S as i64 * 1_000_000_000;
    let t_snap_ns = (BLOCK_TS_S + 60) as i64 * 1_000_000_000;
    let t_end_ns = (BLOCK_TS_S + 180) as i64 * 1_000_000_000;

    // Pool state AFTER a large Burn in block 100 (already reflected in the block-100 snapshot).
    // Double-applying that Burn would push total_pt and total_sy negative.
    let mut after_burn = sample_state();
    after_burn.total_pt = 1_000_000_000_000_000_000_000; // 1,000 PT remaining
    after_burn.total_sy = 900_000_000_000_000_000_000;
    after_burn.total_lp = 950_000_000_000_000_000_000;

    let mut snapshot =
        to_stored_snapshot(&after_burn, t_snap_ns, 100, &format!("0x{:064x}", 100)).unwrap();
    let received_ns = t_snap_ns + 2_000_000_000;
    snapshot.received_timestamp_ns = Some(received_ns);
    let snap_val = apache_avro::to_value(snapshot).unwrap();
    publish_window(
        &WindowFile {
            market_dir: snapshot_root(tmp.path(), &pt_mkt),
            start_ns: t_snap_ns,
            end_ns: t_end_ns,
            schema: &SNAPSHOT,
            rows: &[snap_val],
            metadata: &pt_meta,
        },
        codec,
        None,
    )
    .unwrap();

    // Same-block Burn (block 100, already baked into snapshot) + later Swap (block 101).
    let burn_ev = PendleEvent::Burn {
        receiver_sy: MONAD_ROUTER.to_owned(),
        receiver_pt: MONAD_ROUTER.to_owned(),
        net_lp_burned: 5_000_000_000_000_000_000_000,
        net_sy_out: 4_500_000_000_000_000_000_000,
        net_pt_out: 5_000_000_000_000_000_000_000,
        last_ln_implied_rate: Some(after_burn.last_ln_implied_rate),
    };
    let burn_ctx = EventContext {
        timestamp_ns: (t_snap_ns + 1_000_000_000) as u64,
        block_number: 100,
        transaction_index: 0,
        log_index: 5,
        transaction_hash: format!("0x{:064x}", 100),
    };
    let swap_ev = PendleEvent::Swap {
        caller: MONAD_ROUTER.to_owned(),
        receiver: MONAD_ROUTER.to_owned(),
        net_pt_out: 10_000_000_000_000_000_000,
        net_sy_out: -7_900_000_000_000_000_000,
        net_sy_fee: 10_000_000_000_000_000,
        net_sy_to_reserve: 8_000_000_000_000_000,
        last_ln_implied_rate: Some(after_burn.last_ln_implied_rate - 100_000_000_000),
        is_yt_trade: false,
        yt_amount: None,
    };
    let swap_ctx = EventContext {
        timestamp_ns: (t_snap_ns + 10_000_000_000) as u64,
        block_number: 101,
        transaction_index: 0,
        log_index: 2,
        transaction_hash: format!("0x{:064x}", 101),
    };
    let rows = vec![
        apache_avro::to_value(to_stored_event(&burn_ev, &burn_ctx).unwrap()).unwrap(),
        apache_avro::to_value(to_stored_event(&swap_ev, &swap_ctx).unwrap()).unwrap(),
    ];
    publish_window(
        &WindowFile {
            market_dir: incremental_root(tmp.path(), &pt_mkt),
            start_ns: t_start_ns,
            end_ns: t_end_ns,
            schema: &INCREMENTAL,
            rows: &rows,
            metadata: &pt_meta,
        },
        codec,
        None,
    )
    .unwrap();

    // Start replay 60 seconds BEFORE the first snapshot (as with default warmup lookback).
    let pt_inst = InstrumentId::from(pt_def.instrument.as_str());
    let packets = PendleHistoricalSource
        .load_packets(
            tmp.path(),
            &pt_inst,
            t_start_ns as u64,
            t_end_ns as u64,
            false,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .expect("late seed via refresh_on_continue must not double-apply same-block Burn");

    assert!(
        packets
            .iter()
            .flat_map(|p| p.updates())
            .any(|u| u.as_book_snapshot().is_some()),
        "replay must emit the seeded snapshot at t_snap_ns"
    );
    let seeded = packets
        .iter()
        .find(|p| p.updates().iter().any(|u| u.as_book_snapshot().is_some()))
        .unwrap();
    assert!(
        seeded
            .updates()
            .iter()
            .all(|u| u.header.source_received_timestamp_ns == Some(received_ns as u64)),
        "a snapshot met mid-replay shows when it was received"
    );
    assert_eq!(
        packets
            .iter()
            .flat_map(|p| p.updates())
            .filter(|u| u.as_trade_update().is_some())
            .count(),
        1,
        "only the post-snapshot block-101 Swap should be applied"
    );
}

#[tokio::test]
async fn resolve_entries_accepts_multiple_official_factories_on_ethereum_and_enforces_override() {
    use monte_venues::evm::chains::ETHEREUM_CHAIN_ID;
    use monte_venues::pendle::{ETHEREUM_MARKET_FACTORIES, ETHEREUM_MARKET_FACTORY, ROUTER_V4};

    let initial = sample_state();
    let v1_factory = ETHEREUM_MARKET_FACTORIES[ETHEREUM_MARKET_FACTORIES.len() - 1];
    let market_v6 = MARKET;
    let market_v1 = "0x34280882267ffa6383b363e278b027be083bbe3b";

    let mut chain = FakeChain::new(100, BLOCK_TS_S, 110);
    populate_fake_chain(&mut chain, &initial);

    let router_b = parse_address(ROUTER_V4).unwrap();
    let sy_b = parse_address(SY).unwrap();
    let pt_b = parse_address(PT).unwrap();
    let yt_b = parse_address(YT).unwrap();
    let usde_b = parse_address(USDE).unwrap();

    // Register market_v6 under Ethereum's V6 factory and market_v1 under Ethereum's V1 factory.
    for (mkt, factory) in [
        (market_v6, ETHEREUM_MARKET_FACTORY),
        (market_v1, v1_factory),
    ] {
        let mkt_b = parse_address(mkt).unwrap();
        chain.view(
            factory,
            "isValidMarket(address)",
            &[address_word(&mkt_b)],
            words(&[1]),
        );
        chain.view(mkt, "factory()", &[], hex_addr(factory));
        chain.view(
            mkt,
            "readTokens()",
            &[],
            hex_words(&[
                address_word(&sy_b),
                address_word(&pt_b),
                address_word(&yt_b),
            ]),
        );
        chain.view(mkt, "expiry()", &[], words(&[u128::from(initial.expiry)]));
        chain.view(
            mkt,
            "readState(address)",
            &[address_word(&router_b)],
            read_state_hex(&initial),
        );
        chain.view(mkt, "VERSION()", &[], words(&[7]));
    }
    chain.view(
        SY,
        "assetInfo()",
        &[],
        hex_words(&[uint_word(0), address_word(&usde_b), uint_word(18)]),
    );

    let rpc = EvmRpcClient::new(chain.serve(), None, 5).unwrap();
    let defs = resolve_entries(
        &rpc,
        ResolveAt::Latest,
        ETHEREUM_CHAIN_ID,
        vec![
            RecordedMarket {
                chain_id: ETHEREUM_CHAIN_ID,
                market_address: market_v6.to_owned(),
                kind: RecordedKind::Pt,
                factory_address: None,
                router_address: None,
                expected_instrument: Some("PENDLE.1.PT_SUSDE_28JAN2027_9BF15C".to_owned()),
                expected_pt_instrument: None,
                expected_yt_instrument: None,
            },
            RecordedMarket {
                chain_id: ETHEREUM_CHAIN_ID,
                market_address: market_v1.to_owned(),
                kind: RecordedKind::Pt,
                factory_address: None,
                router_address: None,
                expected_instrument: Some("PENDLE.1.PT_SUSDE_28JAN2027_342808".to_owned()),
                expected_pt_instrument: None,
                expected_yt_instrument: None,
            },
        ],
    )
    .await
    .unwrap();

    assert_eq!(defs.len(), 2);
    assert_eq!(defs[0].factory_address, ETHEREUM_MARKET_FACTORY);
    assert_eq!(defs[1].factory_address, v1_factory);
    assert_eq!(defs[0].router_address, ROUTER_V4);
    assert_eq!(defs[1].router_address, ROUTER_V4);

    // An explicit `factory_address` override pins to that single factory only.
    let err = resolve_entries(
        &rpc,
        ResolveAt::Latest,
        ETHEREUM_CHAIN_ID,
        vec![RecordedMarket {
            chain_id: ETHEREUM_CHAIN_ID,
            market_address: market_v1.to_owned(),
            kind: RecordedKind::Pt,
            factory_address: Some(ETHEREUM_MARKET_FACTORY.to_owned()),
            router_address: None,
            expected_instrument: None,
            expected_pt_instrument: None,
            expected_yt_instrument: None,
        }],
    )
    .await
    .expect_err("explicit factory_address override must reject a market from another factory");
    assert!(
        format!("{err:#}").contains("not an allowed factory"),
        "{err:#}"
    );
}

#[tokio::test]
async fn pendle_adjacent_bounded_backfills_split_mid_window_do_not_drop_swaps() {
    use crate::onchain::live::LiveSink;
    use crate::onchain::source::LogSource;

    struct NoLive;
    impl LiveSink for NoLive {
        fn publish(
            &mut self,
            _: &str,
            _: &str,
            _: &crate::onchain::MarketKey,
            _: i64,
            _: i64,
            _: Vec<MarketDataUpdate>,
        ) {
        }
    }

    let initial = sample_state();
    // Block 99 is 1s before BLOCK_TS_S; block 100..=159 is Window 0 [0, 60);
    // block 160..=219 is Window 1 [60, 120); block 220 is at +120s.
    let mut chain = FakeChain::new(99, BLOCK_TS_S - 1, 230);
    populate_fake_chain(&mut chain, &initial);
    let rpc = EvmRpcClient::new(chain.serve(), None, 5).unwrap();

    let pt_def = sample_definition(PendleTokenKind::Pt);
    let pt_mkt = PendleMarket::from_definition(&pt_def).unwrap();
    let pt_json = serde_json::to_string(&pt_def).unwrap();

    struct WithSwapLogs {
        inner: RpcLogSource,
        swap_block: u64,
        swap_logs: Vec<RpcLog>,
    }

    impl LogSource for WithSwapLogs {
        async fn logs(
            &self,
            filters: &[serde_json::Value],
            from: u64,
            to: u64,
        ) -> anyhow::Result<Vec<RpcLog>> {
            let mut logs = self.inner.logs(filters, from, to).await?;
            if (from..=to).contains(&self.swap_block) {
                logs.extend(self.swap_logs.iter().cloned());
            }
            Ok(logs)
        }

        async fn block(&self, number: u64) -> anyhow::Result<BlockRef> {
            self.inner.block(number).await
        }
    }

    let swap_block = 180u64;
    let swap_block_hex = format!("0x{swap_block:x}");
    let swap_ts_hex = format!("0x{:x}", BLOCK_TS_S - 1 + (swap_block - 99));
    let mut rate_log = make_log(
        MARKET,
        vec![market_update_implied_rate_topic().to_owned()],
        hex_words(&[uint_word(47_950_000_000_000_000)]),
        0,
        10,
    );
    rate_log.block_number = swap_block_hex.clone();
    rate_log.block_timestamp = Some(swap_ts_hex.clone());
    let mut swap_log = make_log(
        MARKET,
        vec![
            market_swap_topic().to_owned(),
            ROUTER_TOPIC.to_owned(),
            ROUTER_TOPIC.to_owned(),
        ],
        hex_words(&[
            int_word(25_000_000_000_000_000_000_000),
            int_word(-19_680_000_000_000_000_000_000),
            uint_word(4_000_000_000_000_000_000),
            uint_word(3_200_000_000_000_000_000),
        ]),
        0,
        11,
    );
    swap_log.block_number = swap_block_hex;
    swap_log.block_timestamp = Some(swap_ts_hex);

    let source = WithSwapLogs {
        inner: RpcLogSource::new(rpc.clone()),
        swap_block,
        swap_logs: vec![rate_log, swap_log],
    };

    let run_bounded = |root: &Path, start: u64, end: u64| {
        let root = root.to_path_buf();
        let pt_mkt = pt_mkt.clone();
        let pt_json = pt_json.clone();
        let rpc = rpc.clone();
        let source = &source;
        async move {
            let venue = PendleVenue::new(MONAD_CHAIN_ID, vec![pt_mkt], vec![pt_json], rpc, false);
            let settings = EngineSettings {
                root: &root,
                segment_ns: 60 * 1_000_000_000,
                snapshot_ns: 60 * 1_000_000_000,
                batch: 100,
                codec: Codec::Null,
                spool: None,
                follow: false,
                write_in_background: false,
            };
            let mut engine = Engine::open(venue, source, &settings, start).await.unwrap();
            let mut no_live = NoLive;
            engine
                .record_to(source, &settings, &mut no_live, end)
                .await
                .unwrap();
            engine.finish(source, &settings).await.unwrap();
        }
    };

    let control = TempDir::new("pendle_adjacent_control");
    run_bounded(control.path(), 100, 219).await;

    let split = TempDir::new("pendle_adjacent_split");
    run_bounded(split.path(), 100, 200).await;
    run_bounded(split.path(), 201, 219).await;

    let inst = InstrumentId::from("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C");
    let start_ns = BLOCK_TS_S * 1_000_000_000;
    let end_ns = (BLOCK_TS_S + 120) * 1_000_000_000;

    let control_packets = PendleHistoricalSource
        .load_packets(
            control.path(),
            &inst,
            start_ns,
            end_ns,
            true,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();
    let split_packets = PendleHistoricalSource
        .load_packets(
            split.path(),
            &inst,
            start_ns,
            end_ns,
            true,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();

    let count_trades = |packets: &[monte_engine::MarketDataPacket]| {
        packets
            .iter()
            .flat_map(|p| p.updates())
            .filter(|u| u.as_trade_update().is_some())
            .count()
    };
    assert_eq!(count_trades(&control_packets), 1);
    assert_eq!(count_trades(&split_packets), 1);
    assert_eq!(split_packets, control_packets);
}

#[tokio::test]
async fn pendle_mid_window_resume_seeds_newly_deployed_pool_at_requested_block() {
    use crate::onchain::live::LiveSink;
    use serde_json::{Value as JsonValue, json};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    struct NoLive;
    impl LiveSink for NoLive {
        fn publish(
            &mut self,
            _: &str,
            _: &str,
            _: &crate::onchain::MarketKey,
            _: i64,
            _: i64,
            _: Vec<MarketDataUpdate>,
        ) {
        }
    }

    let initial = sample_state();
    let market_a = MARKET;
    let market_b = "0x34280882267ffa6383b363e278b027be083bbe3b";
    let deploy_block_b = 180u64;

    // Minimal JSON-RPC server that serves `market_a` at all blocks and serves
    // `market_b` only at blocks >= `deploy_block_b` (returning empty `0x` before
    // deployment, matching an un-deployed contract on EVM).
    let read_state_payload = read_state_hex(&initial);
    let py_index_payload = words(&[initial.py_index]);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let read_state_payload = read_state_payload.clone();
            let py_index_payload = py_index_payload.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let mut content_len = 0usize;
                    loop {
                        let mut header = String::new();
                        if reader.read_line(&mut header).unwrap_or(0) == 0 || header == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = header.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0u8; content_len];
                    if reader.read_exact(&mut body).is_err() {
                        break;
                    }
                    let req: JsonValue = serde_json::from_slice(&body).unwrap();
                    let handle = |r: &JsonValue| -> JsonValue {
                        let id = r["id"].clone();
                        let params = &r["params"];
                        let result = match r["method"].as_str().unwrap_or_default() {
                            "eth_getBlockByNumber" => {
                                let tag = params[0].as_str().unwrap_or("0x0");
                                let num = u64::from_str_radix(tag.trim_start_matches("0x"), 16)
                                    .unwrap_or(99);
                                let ts = BLOCK_TS_S - 1 + num.saturating_sub(99);
                                json!({
                                    "number": format!("0x{num:x}"),
                                    "hash": format!("0x{num:064x}"),
                                    "parentHash": format!("0x{:064x}", num.saturating_sub(1)),
                                    "timestamp": format!("0x{ts:x}"),
                                })
                            }
                            "eth_getLogs" => json!([]),
                            "eth_call" => {
                                let to =
                                    params[0]["to"].as_str().unwrap_or("").to_ascii_lowercase();
                                let block_tag = params[1].as_str().unwrap_or("latest");
                                let block_num =
                                    u64::from_str_radix(block_tag.trim_start_matches("0x"), 16)
                                        .unwrap_or(230);
                                if to == market_b && block_num < deploy_block_b {
                                    json!("0x")
                                } else if to == market_a || to == market_b {
                                    json!(read_state_payload)
                                } else {
                                    json!(py_index_payload)
                                }
                            }
                            _ => json!(null),
                        };
                        json!({"jsonrpc": "2.0", "id": id, "result": result})
                    };
                    let resp = if let Some(arr) = req.as_array() {
                        JsonValue::Array(arr.iter().map(handle).collect())
                    } else {
                        handle(&req)
                    };
                    let encoded = serde_json::to_vec(&resp).unwrap();
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\n\r\n",
                        encoded.len()
                    );
                    let _ = stream.write_all(&encoded);
                    let _ = stream.flush();
                }
            });
        }
    });

    let rpc = EvmRpcClient::new(format!("http://{addr}"), None, 5).unwrap();
    let source = RpcLogSource::new(rpc.clone());

    let def_a = sample_definition(PendleTokenKind::Pt);
    let mut def_b = sample_definition(PendleTokenKind::Pt);
    def_b.market_address = market_b.to_owned();
    def_b.instrument = "PENDLE.143.PT_SUSDE_28JAN2027_342808".to_owned();
    let mkt_a = PendleMarket::from_definition(&def_a).unwrap();
    let mkt_b = PendleMarket::from_definition(&def_b).unwrap();
    let json_a = serde_json::to_string(&def_a).unwrap();
    let json_b = serde_json::to_string(&def_b).unwrap();

    let tmp = TempDir::new("pendle_mixed_deploy");
    let settings = EngineSettings {
        root: tmp.path(),
        segment_ns: 60 * 1_000_000_000,
        snapshot_ns: 60 * 1_000_000_000,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow: false,
        write_in_background: false,
    };

    // Run 1: record `market_a` across Window 0 (100..=159) and stop mid-Window 1 at 200.
    let venue1 = PendleVenue::new(
        MONAD_CHAIN_ID,
        vec![mkt_a.clone()],
        vec![json_a.clone()],
        rpc.clone(),
        false,
    );
    let mut engine = Engine::open(venue1, &source, &settings, 100).await.unwrap();
    let mut no_live = NoLive;
    engine
        .record_to(&source, &settings, &mut no_live, 200)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();

    // Run 2: continue from block 201..=219 with both `market_a` and newly
    // deployed `market_b` (which did not exist at block 159).
    let venue2 = PendleVenue::new(
        MONAD_CHAIN_ID,
        vec![mkt_a.clone(), mkt_b.clone()],
        vec![json_a, json_b],
        rpc,
        false,
    );
    let mut engine = Engine::open(venue2, &source, &settings, 201)
        .await
        .expect("newly deployed pool must seed at START_BLOCK - 1 rather than pre-deployment window boundary");
    engine
        .record_to(&source, &settings, &mut no_live, 219)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();

    // Both markets replay cleanly across their covered ranges.
    let w1_start_ns = (BLOCK_TS_S + 60) * 1_000_000_000;
    let w1_end_ns = (BLOCK_TS_S + 120) * 1_000_000_000;
    let b_start_ns = (BLOCK_TS_S - 1 + (201 - 99)) * 1_000_000_000;
    let packets_a = PendleHistoricalSource
        .load_packets(
            tmp.path(),
            &InstrumentId::from(def_a.instrument.as_str()),
            w1_start_ns,
            w1_end_ns,
            true,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();
    let packets_b = PendleHistoricalSource
        .load_packets(
            tmp.path(),
            &InstrumentId::from(def_b.instrument.as_str()),
            b_start_ns,
            w1_end_ns,
            true,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();
    assert!(!packets_a.is_empty());
    assert!(!packets_b.is_empty());
}
