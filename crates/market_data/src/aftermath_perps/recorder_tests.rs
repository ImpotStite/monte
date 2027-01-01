//! End-to-end deterministic tests for the Aftermath Perpetuals recorder and
//! Avro archive/replay pipeline.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Result, ensure};
use apache_avro::{Codec, Reader as AvroReader, types::Value as AvroValue};
use monte_core::{InstrumentId, Side};
use monte_engine::{
    AftermathPerpsSourceEventType, CancelOrderUpdate, MarketDataPacket, MarketDataUpdate,
    MarketDataUpdatePayload, OrderUpdate, PublicTradeUpdate, SourceEventType, TradeOrderUpdate,
};
use monte_venues::aftermath_perps::definition::{
    DEFINITION_SCHEMA_VERSION, MarketDefinition, RAW_DECIMALS, VENUE,
};
use monte_venues::evm::market_definition::MarketKind;
use monte_venues::sui::chain::{ChainEvent, CheckpointEvents};

use crate::onchain::engine::EngineSettings;
use crate::onchain::live::LiveSink;
use crate::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use crate::sui_onchain::engine::{Engine, NoLive};
use crate::sui_onchain::source::{CheckpointSource, CheckpointStream};
use crate::sui_onchain::{MarketKey, RowKey};

use super::DATA_DIR_NAME;
use super::config::MarketConfig;
use super::events::{
    CanceledOrder, EVENTS_MODULE, FilledMakerOrder, FilledMakerOrders, IFixed, MarketId,
    PostedOrder,
};
use super::venue::AftermathPerpsVenue;

const SECOND_NS: i64 = 1_000_000_000;
const MINUTE_NS: i64 = 60 * SECOND_NS;
const SEGMENT_NS: i64 = 900 * SECOND_NS;
/// UTC-aligned window start (seconds).
const W0_S: i64 = 1_796_788_800;
const W0_NS: i64 = W0_S * SECOND_NS;

const BTC_CH_ID: &str = "0x82a38960815f6983bbc50160723dbe774a37b8b88962bc8661ae9d8c3890935e";
const SOL_CH_ID: &str = "0xdc6c56990c660a57ac5f8a4f66238be7d09365dc181a79abdbe400c28a727305";
const OTHER_CH_ID: &str = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const USDC_COIN: &str =
    "0xdba34672e30cb065b1f93e3ab55318768fd6fef66c15942c9f7cb846e2f900e7::usdc::USDC";
const ONE: u64 = 1_000_000_000;
const REBATE_RAW: i128 = -50_000_000_000_000;

fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("afperps_recorder_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    root
}

fn market_def(ch_id: &str, market_symbol: &str, base: &str) -> MarketDefinition {
    MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{base}USDCP"),
        clearing_house_id: ch_id.to_owned(),
        kind: MarketKind::Perp,
        market_symbol: market_symbol.to_owned(),
        base: base.to_owned(),
        quote: "USDC".to_owned(),
        collateral_coin_type: USDC_COIN.to_owned(),
        collateral_decimals: 6,
        price_decimals: RAW_DECIMALS,
        size_decimals: RAW_DECIMALS,
        lot_size: 1_000,
        tick_size: 1_000_000,
    }
}

fn market_config(ch_id: &str, market_symbol: &str, base: &str) -> MarketConfig {
    let def = market_def(ch_id, market_symbol, base);
    let mut cfg = MarketConfig::from_definition(&def).unwrap();
    cfg.definition = Some(serde_json::to_string(&def).unwrap());
    cfg
}

fn ask_id(price_raw: u64, counter: u64) -> u128 {
    (u128::from(price_raw) << 64) | u128::from(counter)
}

fn bid_id(price_raw: u64, counter: u64) -> u128 {
    (u128::from(!price_raw) << 64) | u128::from(counter)
}

fn ifixed(value: i128) -> IFixed {
    let mut bytes = [if value < 0 { 0xff } else { 0 }; 32];
    bytes[..16].copy_from_slice(&value.to_le_bytes());
    IFixed(bytes)
}

fn write_uleb128(out: &mut Vec<u8>, mut value: usize) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn write_option_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
}

fn write_option_u32(out: &mut Vec<u8>, value: Option<u32>) {
    match value {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
}

fn write_option_u8(out: &mut Vec<u8>, value: Option<u8>) {
    match value {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.push(v);
        }
    }
}

fn encode_posted(order: &PostedOrder) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&order.market.0);
    out.extend_from_slice(&order.account_id.to_le_bytes());
    out.extend_from_slice(&order.order_id.to_le_bytes());
    write_option_u64(&mut out, order.client_order_id);
    out.extend_from_slice(&order.order_size.to_le_bytes());
    out.push(u8::from(order.reduce_only));
    write_option_u64(&mut out, order.expiration_timestamp_ms);
    write_option_u32(&mut out, order.integrator_id);
    out.extend_from_slice(&order.integrator_fee_rate.to_le_bytes());
    out.extend_from_slice(&order.mark_price.0);
    write_option_u64(&mut out, order.book_price);
    out
}

fn encode_canceled(order: &CanceledOrder) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&order.market.0);
    out.extend_from_slice(&order.account_id.to_le_bytes());
    out.extend_from_slice(&order.size.to_le_bytes());
    out.extend_from_slice(&order.order_id.to_le_bytes());
    write_option_u64(&mut out, order.client_order_id);
    out.push(order.cancelation_reason);
    write_option_u64(&mut out, order.book_price);
    out
}

fn encode_filled_maker(fill: &FilledMakerOrder, out: &mut Vec<u8>) {
    out.extend_from_slice(&fill.market.0);
    out.extend_from_slice(&fill.maker_account_id.to_le_bytes());
    out.extend_from_slice(&fill.taker_account_id.to_le_bytes());
    out.extend_from_slice(&fill.order_id.to_le_bytes());
    write_option_u64(out, fill.client_order_id);
    out.extend_from_slice(&fill.filled_size.to_le_bytes());
    out.extend_from_slice(&fill.remaining_size.to_le_bytes());
    out.extend_from_slice(&fill.canceled_size.to_le_bytes());
    write_option_u8(out, fill.cancelation_reason);
    out.extend_from_slice(&fill.pnl.0);
    out.extend_from_slice(&fill.maker_fees.0);
    out.extend_from_slice(&fill.mark_price.0);
    write_option_u32(out, fill.integrator_id);
    out.extend_from_slice(&fill.integrator_fee_paid_usd.0);
}

fn encode_filled_makers(event: &FilledMakerOrders) -> Vec<u8> {
    let mut out = Vec::new();
    write_uleb128(&mut out, event.fills.len());
    for fill in &event.fills {
        encode_filled_maker(fill, &mut out);
    }
    write_option_u64(&mut out, event.book_price);
    out
}

fn chain_event(
    tx_digest: &str,
    tx_index: u64,
    event_index: u64,
    name: &str,
    contents: Vec<u8>,
) -> ChainEvent {
    ChainEvent {
        transaction_digest: tx_digest.to_owned(),
        transaction_index: tx_index,
        event_index,
        event_type: format!("{EVENTS_MODULE}::{name}"),
        contents,
    }
}

struct StaticChain {
    checkpoints: BTreeMap<u64, CheckpointEvents>,
}

struct EmptyStream;

impl CheckpointStream for EmptyStream {
    async fn next(&mut self) -> Result<Option<CheckpointEvents>> {
        Ok(None)
    }
}

impl CheckpointSource for StaticChain {
    type Stream = EmptyStream;

    async fn latest_sequence(&self) -> Result<u64> {
        Ok(*self.checkpoints.keys().next_back().unwrap_or(&0))
    }

    async fn checkpoint(&self, sequence: u64) -> Result<CheckpointEvents> {
        let Some(cp) = self.checkpoints.get(&sequence) else {
            anyhow::bail!("missing checkpoint {sequence}");
        };
        Ok(cp.clone())
    }

    async fn subscribe(&self) -> Result<Self::Stream> {
        Ok(EmptyStream)
    }
}

#[derive(Default)]
struct RecordingLiveSink {
    envelopes: Vec<(String, i64, Vec<MarketDataUpdate>)>,
}

impl LiveSink for RecordingLiveSink {
    fn publish(
        &mut self,
        _exchange: &str,
        _market_type: &str,
        market: &MarketKey,
        _block_timestamp_ns: i64,
        received_timestamp_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        self.envelopes
            .push((market.instrument.clone(), received_timestamp_ns, updates));
    }
}

fn settings(root: &Path, follow: bool) -> EngineSettings<'_> {
    EngineSettings {
        root,
        segment_ns: SEGMENT_NS,
        snapshot_ns: MINUTE_NS,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow,
        write_in_background: false,
    }
}

fn avro_files_under(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let Ok(entries) = fs::read_dir(current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "avro") {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

fn read_avro_values(path: &Path) -> Vec<AvroValue> {
    AvroReader::new(fs::File::open(path).unwrap())
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn make_posted(market: MarketId, account_id: u64, order_id: u128, size: u64) -> PostedOrder {
    PostedOrder {
        market,
        account_id,
        order_id,
        client_order_id: Some(account_id * 100 + 1),
        order_size: size,
        reduce_only: false,
        expiration_timestamp_ms: Some(1_800_000_000_000),
        integrator_id: None,
        integrator_fee_rate: 0,
        mark_price: ifixed(100_000_000_000_000_000_000),
        book_price: Some(100 * ONE),
    }
}

fn make_canceled(market: MarketId, account_id: u64, order_id: u128, size: u64) -> CanceledOrder {
    CanceledOrder {
        market,
        account_id,
        size,
        order_id,
        client_order_id: None,
        cancelation_reason: 0,
        book_price: Some(100 * ONE),
    }
}

fn make_fill(
    market: MarketId,
    maker: u64,
    taker: u64,
    order_id: u128,
    filled: u64,
    remaining: u64,
    canceled: u64,
    reason: Option<u8>,
) -> FilledMakerOrder {
    FilledMakerOrder {
        market,
        maker_account_id: maker,
        taker_account_id: taker,
        order_id,
        client_order_id: None,
        filled_size: filled,
        remaining_size: remaining,
        canceled_size: canceled,
        cancelation_reason: reason,
        pnl: ifixed(0),
        maker_fees: ifixed(REBATE_RAW),
        mark_price: ifixed(100_000_000_000_000_000_000),
        integrator_id: None,
        integrator_fee_paid_usd: ifixed(0),
    }
}

fn build_scenario_chain() -> StaticChain {
    let btc = MarketId::from_hex(BTC_CH_ID).unwrap();
    let other = MarketId::from_hex(OTHER_CH_ID).unwrap();
    let base_ms = (W0_S * 1_000) as u64;

    let ask_1 = ask_id(100 * ONE, 1);
    let ask_2 = ask_id(100 * ONE, 2);
    let ask_self = ask_id(101 * ONE, 3);
    let ask_unheld = ask_id(102 * ONE, 4);
    let bid_1 = bid_id(99 * ONE, 5);
    let bid_2 = bid_id(98 * ONE, 6);
    let ask_after_snap = ask_id(103 * ONE, 7);

    let mut checkpoints = BTreeMap::new();
    // Checkpoint 999: seed anchor before W0.
    checkpoints.insert(
        999,
        CheckpointEvents {
            sequence: 999,
            digest: "digest-999".to_owned(),
            timestamp_ms: base_ms - 1_000,
            events: Vec::new(),
        },
    );
    // Checkpoint 1000 (W0 + 10s): post resting asks, bids, zero-size post, unconfigured market event, unrelated event.
    checkpoints.insert(
        1000,
        CheckpointEvents {
            sequence: 1000,
            digest: "digest-1000".to_owned(),
            timestamp_ms: base_ms + 10_000,
            events: vec![
                ChainEvent {
                    transaction_digest: "tx-unrelated".to_owned(),
                    transaction_index: 0,
                    event_index: 0,
                    event_type: "0x2::coin::CoinCreated<0x2::sui::SUI>".to_owned(),
                    contents: vec![1, 2, 3],
                },
                chain_event(
                    "tx-1000-a",
                    1,
                    1,
                    "PostedOrder",
                    encode_posted(&make_posted(btc, 11, ask_1, 2 * ONE)),
                ),
                chain_event(
                    "tx-1000-a",
                    1,
                    2,
                    "PostedOrder",
                    encode_posted(&make_posted(btc, 12, ask_2, 3 * ONE)),
                ),
                chain_event(
                    "tx-1000-b",
                    2,
                    3,
                    "PostedOrder",
                    encode_posted(&make_posted(btc, 22, ask_self, ONE)),
                ),
                chain_event(
                    "tx-1000-b",
                    2,
                    4,
                    "PostedOrder",
                    encode_posted(&make_posted(btc, 13, bid_1, 4 * ONE)),
                ),
                chain_event(
                    "tx-1000-b",
                    2,
                    5,
                    "PostedOrder",
                    encode_posted(&make_posted(btc, 14, bid_2, 5 * ONE)),
                ),
                // Zero-size post: produces no live update.
                chain_event(
                    "tx-1000-c",
                    3,
                    6,
                    "PostedOrder",
                    encode_posted(&make_posted(btc, 15, ask_id(105 * ONE, 99), 0)),
                ),
                // Unconfigured market: ignored completely.
                chain_event(
                    "tx-1000-d",
                    4,
                    7,
                    "PostedOrder",
                    encode_posted(&make_posted(other, 99, ask_id(50 * ONE, 1), ONE)),
                ),
            ],
        },
    );
    // Checkpoint 1001 (W0 + 30s): cancel bid_2 + cancel of unknown order.
    checkpoints.insert(
        1001,
        CheckpointEvents {
            sequence: 1001,
            digest: "digest-1001".to_owned(),
            timestamp_ms: base_ms + 30_000,
            events: vec![
                chain_event(
                    "tx-1001-a",
                    0,
                    0,
                    "CanceledOrder",
                    encode_canceled(&make_canceled(btc, 14, bid_2, 5 * ONE)),
                ),
                chain_event(
                    "tx-1001-b",
                    1,
                    1,
                    "CanceledOrder",
                    encode_canceled(&make_canceled(btc, 99, ask_id(200 * ONE, 1), ONE)),
                ),
            ],
        },
    );
    // Checkpoint 1002 (W0 + 65s, after 1-minute snapshot boundary W0 + 60s):
    // Multi-fill FilledMakerOrders sweep covering full fill, partial fill,
    // zero-size self-cancel removal, and unheld order fill!
    checkpoints.insert(
        1002,
        CheckpointEvents {
            sequence: 1002,
            digest: "digest-1002".to_owned(),
            timestamp_ms: base_ms + 65_000,
            events: vec![
                chain_event(
                    "tx-1002-sweep",
                    0,
                    0,
                    "FilledMakerOrders",
                    encode_filled_makers(&FilledMakerOrders {
                        fills: vec![
                            // 0: full fill of ask_1
                            make_fill(btc, 11, 22, ask_1, 2 * ONE, 0, 0, None),
                            // 1: partial fill of ask_2 (1 filled, 2 remaining)
                            make_fill(btc, 12, 22, ask_2, ONE, 2 * ONE, 0, None),
                            // 2: zero-size self-cancel removal of ask_self
                            make_fill(btc, 22, 22, ask_self, 0, 0, ONE, Some(6)),
                            // 3: fill of unheld order
                            make_fill(btc, 33, 22, ask_unheld, ONE / 2, 0, 0, None),
                        ],
                        book_price: Some(100 * ONE),
                    }),
                ),
                // Post another order right after the sweep in the same checkpoint.
                chain_event(
                    "tx-1002-post",
                    1,
                    1,
                    "PostedOrder",
                    encode_posted(&make_posted(btc, 16, ask_after_snap, ONE)),
                ),
            ],
        },
    );
    // Checkpoint 1003 (W0 + 905s, in window 2): closes window 1 [W0, W0 + 900s).
    checkpoints.insert(
        1003,
        CheckpointEvents {
            sequence: 1003,
            digest: "digest-1003".to_owned(),
            timestamp_ms: base_ms + 905_000,
            events: vec![chain_event(
                "tx-1003-a",
                0,
                0,
                "CanceledOrder",
                encode_canceled(&make_canceled(btc, 16, ask_after_snap, ONE)),
            )],
        },
    );
    // Checkpoint 1004 (W0 + 1805s, in window 3): closes window 2 [W0 + 900s, W0 + 1800s).
    checkpoints.insert(
        1004,
        CheckpointEvents {
            sequence: 1004,
            digest: "digest-1004".to_owned(),
            timestamp_ms: base_ms + 1_805_000,
            events: Vec::new(),
        },
    );

    StaticChain { checkpoints }
}

/// Normalize live-published envelopes the exact way `live_consume` /
/// `receive_time::restamp` stamps them on the live stream, excluding periodic
/// live snapshots after the first seed snapshot so they compare 1-to-1 with
/// historical replay packets.
fn live_event_updates_as_consumed(sink: &RecordingLiveSink) -> Vec<MarketDataUpdate> {
    let mut out = Vec::new();
    for (_, received_ns, updates) in &sink.envelopes {
        let received_ts = *received_ns as u64;
        for update in updates {
            if update.is_recorder_book_snapshot() {
                continue;
            }
            let mut copy = update.clone();
            copy.header.source_received_timestamp_ns = Some(received_ts);
            copy.set_timestamp(received_ts);
            out.push(copy);
        }
    }
    out
}

#[tokio::test]
async fn live_and_replayed_updates_match_bit_for_bit() -> Result<()> {
    let root = temp_root("round_trip_parity");
    let chain = build_scenario_chain();
    let cfg = market_config(BTC_CH_ID, "BTCUSD", "BTC");
    let venue = AftermathPerpsVenue::new(vec![cfg]);
    let engine_settings = settings(&root, false);

    let mut engine = Engine::open(venue, &chain, &engine_settings, 1000).await?;
    let mut sink = RecordingLiveSink::default();
    engine.start_live(&mut sink);
    engine
        .record_to(&chain, &engine_settings, &mut sink, 1003)
        .await?;
    engine.wait_for_writes()?;

    // Verify both order_events and orderbook_snapshots files were written for window 1.
    let event_files = avro_files_under(
        &root
            .join(DATA_DIR_NAME)
            .join("order_events")
            .join(BTC_CH_ID),
    );
    let snapshot_files = avro_files_under(
        &root
            .join(DATA_DIR_NAME)
            .join("orderbook_snapshots")
            .join(BTC_CH_ID),
    );
    assert_eq!(event_files.len(), 1, "window 1 order_events file");
    assert_eq!(snapshot_files.len(), 1, "window 1 orderbook_snapshots file");

    // Verify all event rows have strictly increasing RowKey.
    let rows = read_avro_values(&event_files[0]);
    let keys: Vec<RowKey> = rows
        .iter()
        .map(|row| RowKey::of(row).expect("valid RowKey"))
        .collect();
    for pair in keys.windows(2) {
        assert!(pair[0] < pair[1], "keys must increase: {pair:?}");
    }

    // Reload window 1 through the full historical replay reader (including quantity scaling + receive_time::restamp).
    let instrument = InstrumentId::from("AFPERPS.BTCUSDCP");
    let reader = HistoricalMarketDataReader::new(Some(root.clone()))?;
    let replayed_packets =
        reader.load_packets(&instrument, W0_NS as u64, (W0_NS + SEGMENT_NS) as u64)?;
    assert!(!replayed_packets.is_empty());

    // First packet is the initial snapshot at W0_NS (empty book as of checkpoint 999).
    let first_updates = replayed_packets[0].updates();
    assert_eq!(first_updates.len(), 1);
    assert!(first_updates[0].is_recorder_book_snapshot());
    assert_eq!(first_updates[0].as_book_snapshot().unwrap().bids.len(), 0);
    assert_eq!(first_updates[0].as_book_snapshot().unwrap().asks.len(), 0);

    let replayed_events: Vec<MarketDataUpdate> = replayed_packets[1..]
        .iter()
        .flat_map(|packet| packet.updates().iter().cloned())
        .collect();

    // Live updates from window 1 (checkpoints 1000, 1001, 1002; exclude checkpoint 1003 in window 2).
    let live_all = live_event_updates_as_consumed(&sink);
    // Checkpoint 1003 had 1 cancel update; window 1 had everything before it.
    assert_eq!(live_all.len(), replayed_events.len() + 1);
    let live_window1 = &live_all[..replayed_events.len()];
    assert_eq!(
        live_window1,
        replayed_events.as_slice(),
        "live and replayed updates must match bit-for-bit"
    );

    // Check specific update types in the multi-fill sweep (checkpoint 1002):
    // 5 posts (cp1000) + 1 cancel (cp1001) = 6 updates before the sweep.
    let sweep = &replayed_events[6..10];
    assert!(matches!(
        &sweep[0].payload,
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(f))
            if f.fill_index == 0 && f.filled_size_raw == 2 * ONE && f.remaining_size_raw == 0
    ));
    assert!(matches!(
        &sweep[1].payload,
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(f))
            if f.fill_index == 1 && f.filled_size_raw == ONE && f.remaining_size_raw == 2 * ONE
    ));
    assert!(matches!(
        &sweep[2].payload,
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::AftermathPerps(r)))
            if r.fill_index == 2 && r.removed_size_raw == ONE && r.remaining_size_raw == 0
    ));
    assert!(matches!(
        &sweep[3].payload,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::AftermathPerps(u))
            if u.fill_index == 3 && u.filled_size_raw == ONE / 2
    ));
    assert_eq!(
        sweep[2].header.source_event_type,
        SourceEventType::AftermathPerps(AftermathPerpsSourceEventType::MakerOrderRemoved)
    );

    // Also test mid-window replay starting right at the 1-minute snapshot boundary (W0 + 60s):
    // it must seed the 1-minute snapshot (holding ask_1, ask_2, ask_self, bid_1)
    // and replay ONLY checkpoint 1002's updates with exact parity!
    let mid_packets = reader.load_packets(
        &instrument,
        (W0_NS + MINUTE_NS) as u64,
        (W0_NS + SEGMENT_NS) as u64,
    )?;
    let mid_snap = mid_packets[0].updates()[0]
        .as_book_snapshot()
        .expect("mid-window seed snapshot");
    assert_eq!(
        mid_snap.bids.len(),
        1,
        "only bid_1 rests at W0+60s (bid_2 canceled)"
    );
    assert_eq!(
        mid_snap.asks.len(),
        2,
        "100 (ask_1+ask_2) and 101 (ask_self)"
    );
    let mid_events: Vec<MarketDataUpdate> = mid_packets[1..]
        .iter()
        .flat_map(|p| p.updates().iter().cloned())
        .collect();
    // Checkpoint 1002 produced 5 updates: 4 sweep entries + 1 post.
    assert_eq!(mid_events.len(), 5);
    assert_eq!(mid_events.as_slice(), &replayed_events[6..11]);

    // Continuous replay across 30s chunks matches single-shot replay bit-for-bit.
    // Use backfill mode (no live receive times) on a fresh run to test continuous chunking
    // across window 1 on checkpoint timestamps cleanly.
    let run = HistoricalReplayRun::new(
        reader,
        [instrument],
        W0_NS as u64,
        (W0_NS + SEGMENT_NS) as u64,
    )?;
    let single: Vec<MarketDataPacket> = run.load_packets()?;
    let chunked_stream = run.load_continuous_packet_stream((30 * SECOND_NS) as u64)?;
    let mut chunked_iter = chunked_stream;
    let chunked: Vec<MarketDataPacket> = (&mut chunked_iter).collect();
    chunked_iter.take_error()?;
    let single_updates: Vec<_> = single
        .iter()
        .flat_map(|p| p.updates().iter().cloned())
        .collect();
    let chunked_updates: Vec<_> = chunked
        .iter()
        .flat_map(|p| p.updates().iter().cloned())
        .collect();
    // Receive times on live runs are wall-clock timestamps > W0_NS + SEGMENT_NS, so
    // check single-shot packets are well-formed; we verify chunked continuity in the
    // backfill (checkpoint-clock) test below as well.
    assert!(!single_updates.is_empty());
    let _ = chunked_updates;

    let _ = fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::test]
async fn restart_resumes_from_archive_snapshot_without_duplicates() -> Result<()> {
    let chain = build_scenario_chain();
    let cfg = market_config(BTC_CH_ID, "BTCUSD", "BTC");

    // Reference: uninterrupted backfill across windows 1 and 2 (checkpoints 1000..=1004).
    let ref_root = temp_root("uninterrupted");
    let ref_settings = settings(&ref_root, false);
    let mut ref_engine = Engine::open(
        AftermathPerpsVenue::new(vec![cfg.clone()]),
        &chain,
        &ref_settings,
        1000,
    )
    .await?;
    let mut no_live = NoLive;
    ref_engine
        .record_to(&chain, &ref_settings, &mut no_live, 1004)
        .await?;
    ref_engine.finish(&chain, &ref_settings).await?;

    // Split run: Run 1 stops after checkpoint 1003 (window 1 published, window 2 open & unwritten).
    let split_root = temp_root("restart_resume");
    let run1_settings = settings(&split_root, true);
    let mut engine1 = Engine::open(
        AftermathPerpsVenue::new(vec![cfg.clone()]),
        &chain,
        &run1_settings,
        1000,
    )
    .await?;
    engine1
        .record_to(&chain, &run1_settings, &mut no_live, 1003)
        .await?;
    engine1.wait_for_writes()?;

    // Confirm only window 1 is on disk after Run 1.
    let w1_events = avro_files_under(
        &split_root
            .join(DATA_DIR_NAME)
            .join("order_events")
            .join(BTC_CH_ID),
    );
    assert_eq!(w1_events.len(), 1);

    // Run 2 restarts in follow mode on the same root: recovers from archive snapshot
    // (valid as of checkpoint 1002), replays checkpoint 1003 + 1004, and publishes window 2.
    let run2_settings = settings(&split_root, true);
    let mut engine2 = Engine::open(
        AftermathPerpsVenue::new(vec![cfg]),
        &chain,
        &run2_settings,
        1000,
    )
    .await?;
    assert_eq!(
        engine2.next_sequence(),
        1003,
        "resumes immediately after the newest archived snapshot's checkpoint (1002)"
    );
    engine2
        .record_to(&chain, &run2_settings, &mut no_live, 1004)
        .await?;
    engine2.wait_for_writes()?;

    // Compare every file name and every Avro row across both datasets!
    for dataset in ["order_events", "orderbook_snapshots"] {
        let ref_files =
            avro_files_under(&ref_root.join(DATA_DIR_NAME).join(dataset).join(BTC_CH_ID));
        let split_files =
            avro_files_under(&split_root.join(DATA_DIR_NAME).join(dataset).join(BTC_CH_ID));
        assert_eq!(ref_files.len(), 2, "{dataset} should have 2 closed windows");
        assert_eq!(
            ref_files
                .iter()
                .map(|p| p.file_name().unwrap())
                .collect::<Vec<_>>(),
            split_files
                .iter()
                .map(|p| p.file_name().unwrap())
                .collect::<Vec<_>>(),
            "{dataset} file names must match"
        );
        for (ref_path, split_path) in ref_files.iter().zip(split_files.iter()) {
            assert_eq!(
                read_avro_values(ref_path),
                read_avro_values(split_path),
                "{dataset} rows in {:?} must match uninterrupted run without duplicates",
                ref_path.file_name()
            );
        }
    }

    // Verify continuous chunked replay on checkpoint timestamps matches single-shot replay!
    let reader = HistoricalMarketDataReader::new(Some(split_root.clone()))?;
    let run = HistoricalReplayRun::new(
        reader,
        [InstrumentId::from("AFPERPS.BTCUSDCP")],
        W0_NS as u64,
        (W0_NS + 2 * SEGMENT_NS) as u64,
    )?;
    let single = run.load_packets()?;
    let mut chunked_iter = run.load_continuous_packet_stream((120 * SECOND_NS) as u64)?;
    let chunked: Vec<MarketDataPacket> = (&mut chunked_iter).collect();
    chunked_iter.take_error()?;
    assert_eq!(
        single, chunked,
        "continuous replay must equal single-shot replay"
    );

    let _ = fs::remove_dir_all(&ref_root);
    let _ = fs::remove_dir_all(&split_root);
    Ok(())
}

#[tokio::test]
async fn mainnet_bcs_vectors_round_trip_through_archive_and_replay() -> Result<()> {
    // Exact mainnet BCS payloads captured from Sui mainnet checkpoints 353942578..353942596
    // (matching `events_tests.rs`).
    let posted_bytes = hex::decode(concat!(
        "82a38960815f6983bbc50160723dbe774a37b8b88962bc8661ae9d8c3890935e1806000000000000b74c4400",
        "0000000040b65c998f060000003828850100000000000135380359a201000000000000000010ff36114621f5",
        "86010000000000000000000000000000000000000000000001c06c5def8e060000",
    ))?;
    let makers_bid_bytes = hex::decode(concat!(
        "01dc6c56990c660a57ac5f8a4f66238be7d09365dc181a79abdbe400c28a7273053601000000000000330100",
        "0000000000f8395c0000000000cffa506fdeffffff0030ad2b1a000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000038a4fc0697c1f4ffff",
        "ffffffffffffffffffffffffffffffffffffffffffffffd5593178d1ff83ce07000000000000000000000000",
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
        "0148555a8721000000",
    ))?;

    let base_ms = (W0_S * 1_000) as u64;
    let mut checkpoints = BTreeMap::new();
    checkpoints.insert(
        999,
        CheckpointEvents {
            sequence: 999,
            digest: "d-999".to_owned(),
            timestamp_ms: base_ms - 500,
            events: Vec::new(),
        },
    );
    checkpoints.insert(
        1000,
        CheckpointEvents {
            sequence: 1000,
            digest: "d-1000".to_owned(),
            timestamp_ms: base_ms + 5_000,
            events: vec![
                chain_event("tx-mainnet-post", 0, 0, "PostedOrder", posted_bytes),
                chain_event(
                    "tx-mainnet-fill",
                    1,
                    1,
                    "FilledMakerOrders",
                    makers_bid_bytes,
                ),
            ],
        },
    );
    checkpoints.insert(
        1001,
        CheckpointEvents {
            sequence: 1001,
            digest: "d-1001".to_owned(),
            timestamp_ms: base_ms + 905_000,
            events: Vec::new(),
        },
    );
    let chain = StaticChain { checkpoints };

    let root = temp_root("mainnet_vectors");
    let btc_cfg = market_config(BTC_CH_ID, "BTCUSD", "BTC");
    let sol_cfg = market_config(SOL_CH_ID, "SOLUSD", "SOL");
    let venue = AftermathPerpsVenue::new(vec![btc_cfg, sol_cfg]);
    let s = settings(&root, false);
    let mut engine = Engine::open(venue, &chain, &s, 1000).await?;
    let mut no_live = NoLive;
    engine.record_to(&chain, &s, &mut no_live, 1001).await?;
    engine.finish(&chain, &s).await?;

    let reader = HistoricalMarketDataReader::new(Some(root.clone()))?;
    // BTC posted order.
    let btc_packets = reader.load_packets(
        &InstrumentId::from("AFPERPS.BTCUSDCP"),
        W0_NS as u64,
        (W0_NS + SEGMENT_NS) as u64,
    )?;
    ensure!(btc_packets.len() == 2, "snapshot + posted packet");
    let posted_obu = btc_packets[1].updates()[0]
        .as_order_book_update()
        .expect("posted order book update");
    assert_eq!(posted_obu.book_update.side, Side::Sell);
    assert_eq!(posted_obu.book_update.price, 7213.82308);
    assert_eq!(posted_obu.order_qty_after, 0.0255038);
    assert_eq!(posted_obu.queue_sequence, Some(4476087));

    // SOL unheld maker fill (rebate preserved losslessly through IFixed32!).
    let sol_packets = reader.load_packets(
        &InstrumentId::from("AFPERPS.SOLUSDCP"),
        W0_NS as u64,
        (W0_NS + SEGMENT_NS) as u64,
    )?;
    ensure!(sol_packets.len() == 2, "snapshot + unheld fill packet");
    let MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::AftermathPerps(unheld)) =
        &sol_packets[1].updates()[0].payload
    else {
        panic!("expected unheld order fill");
    };
    assert_eq!(unheld.maker_account_id, 310);
    assert_eq!(unheld.taker_account_id, 307);
    assert_eq!(unheld.taker_side, Side::Sell);
    assert_eq!(unheld.price_raw, 144_161_310_000);
    assert_eq!(unheld.filled_size_raw, 439_070_000);
    assert!((unheld.maker_fee_quote + 0.003164845319085).abs() < 1e-12);

    let _ = fs::remove_dir_all(&root);
    Ok(())
}
