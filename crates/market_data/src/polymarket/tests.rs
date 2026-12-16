use super::*;
use crate::level_events::Level;
use crate::recorder_common::AvroCodecChoice;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::{segment_definition, segment_files};
use monte_core::{InstrumentId, Side};
use monte_engine::MarketDataUpdatePayload;
use monte_venues::polymarket::{
    DEFINITION_SCHEMA_VERSION, MarketDefinition, instrument_id, token_id_hash8,
};
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

const YES_TOKEN: &str =
    "63563009510989471204377539732457086916124654411092982704760023438039220215330";
const NO_TOKEN: &str =
    "36342864926284644003283595741257595655709757799681943153551982143131732331338";
const CONDITION_ID: &str = "0xf6e7c89ec4b5d3c887ed9b70dfbcac9392e287367783ce475d32e8c16ed9f61c";

fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn temp_test_dir(label: &str) -> PathBuf {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "monte-polymarket-test-{label}-{}-{seq}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

fn test_schema() -> &'static Schema {
    Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/polymarket_market_event.avsc"))
            .expect("schema"),
    ))
}

fn test_app(config: Config) -> App {
    App::from_config_with_publisher(config, test_schema(), BestEffortNatsPublisher::disabled())
        .expect("app")
}

fn test_market(token_id: &str, slug: &str, outcome: &str) -> MarketConfig {
    let instrument = instrument_id(slug, outcome, token_id).expect("instrument_id");
    let symbol = instrument
        .split_once('.')
        .map(|(_, s)| s.to_string())
        .expect("symbol");
    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: instrument.clone(),
        token_id: token_id.to_string(),
        condition_id: CONDITION_ID.to_string(),
        kind: "prediction".to_string(),
        market_slug: slug.to_string(),
        outcome: outcome.to_string(),
        quote: "USDC".to_string(),
        tick_size: "0.01".to_string(),
        min_order_size: "5".to_string(),
        neg_risk: true,
    };
    MarketConfig {
        token_id: token_id.to_string(),
        instrument_symbol: symbol,
        instrument,
        tick_size: def.tick_size.clone(),
        definition_json: serde_json::to_string(&def).expect("serialize def"),
    }
}

#[test]
fn parses_book_array_price_change_trade_pong_and_ignored_events() {
    assert!(parse_message("PONG").expect("pong").is_empty());
    assert!(parse_message("  ").expect("blank").is_empty());

    // Initial subscribe array (bids ascending, asks descending on the wire).
    let book_array = format!(
        r#"[{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"1796974830866","hash":"3acbc060f7","tick_size":"0.01","bids":[{{"price":"0.30","size":"100"}},{{"price":"0.31","size":"250.5"}}],"asks":[{{"price":"0.33","size":"500"}},{{"price":"0.32","size":"120.25"}}]}}]"#
    );
    let events = parse_message(&book_array).expect("book array");
    assert_eq!(events.len(), 1);
    match &events[0] {
        ParsedEvent::BookSnapshot(snap) => {
            assert_eq!(snap.asset_id, YES_TOKEN);
            assert_eq!(snap.timestamp_ns, 1_796_974_830_866_000_000);
            assert_eq!(snap.hash.as_deref(), Some("3acbc060f7"));
            assert_eq!(snap.tick_size.as_deref(), Some("0.01"));
            assert_eq!(
                snap.bids,
                vec![
                    Level {
                        price: 0.30,
                        size: 100.0
                    },
                    Level {
                        price: 0.31,
                        size: 250.5
                    },
                ]
            );
            assert_eq!(
                snap.asks,
                vec![
                    Level {
                        price: 0.33,
                        size: 500.0
                    },
                    Level {
                        price: 0.32,
                        size: 120.25
                    },
                ]
            );
        }
        other => panic!("expected BookSnapshot, got {other:?}"),
    }

    // Preserve asset and entry order, including empty and omitted BBO fields.
    let pc = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"1796974838017","price_changes":[{{"asset_id":"{NO_TOKEN}","price":"0.65","size":"33290.39","side":"BUY","hash":"aaa","best_bid":"0"}},{{"asset_id":"{YES_TOKEN}","price":"0.35","size":"33290.39","side":"SELL","hash":"bbb","best_bid":"0.31","best_ask":"0.32"}},{{"asset_id":"{YES_TOKEN}","price":"0.32","size":"0","side":"SELL","hash":"ccc","best_bid":"0.30","best_ask":""}}]}}"#
    );
    let events = parse_message(&pc).expect("price_change");
    assert_eq!(events.len(), 1);
    match &events[0] {
        ParsedEvent::PriceChanges(groups) => {
            assert_eq!(groups.len(), 2);
            assert_eq!(groups[0].asset_id, NO_TOKEN);
            let no = &groups[0].changes[0];
            assert_eq!(no.reported_best_bid, ReportedBbo::Empty);
            assert_eq!(no.reported_best_ask, ReportedBbo::Absent);

            assert_eq!(groups[1].asset_id, YES_TOKEN);
            let yes = &groups[1].changes;
            assert_eq!(yes.len(), 2);
            assert_eq!(yes[0].hash.as_deref(), Some("bbb"));
            assert_eq!(yes[0].reported_best_bid, ReportedBbo::Price(0.31));
            assert_eq!(yes[0].reported_best_ask, ReportedBbo::Price(0.32));
            assert_eq!(yes[0].level.side, Side::Sell);
            assert_eq!(yes[0].level.price, 0.35);
            assert_eq!(yes[0].level.size, 33290.39);
            assert_eq!(yes[1].hash.as_deref(), Some("ccc"));
            assert_eq!(yes[1].reported_best_bid, ReportedBbo::Price(0.30));
            assert_eq!(yes[1].reported_best_ask, ReportedBbo::Empty);
            assert_eq!(yes[1].level.price, 0.32);
            assert_eq!(yes[1].level.size, 0.0);
        }
        other => panic!("expected PriceChanges, got {other:?}"),
    }

    let trade = format!(
        r#"{{"event_type":"last_trade_price","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","price":"0.32","size":"76.923077","fee_rate_bps":"0","side":"BUY","timestamp":"1796974853183","transaction_hash":"0xe277a9d5"}}"#
    );
    let events = parse_message(&trade).expect("trade");
    assert_eq!(events.len(), 1);
    match &events[0] {
        ParsedEvent::Trade(t) => {
            assert_eq!(t.asset_id, YES_TOKEN);
            assert_eq!(t.side, Side::Buy);
            assert_eq!(t.price, 0.32);
            assert_eq!(t.size, 76.923077);
            assert_eq!(t.timestamp_ns, 1_796_974_853_183_000_000);
            assert_eq!(t.trade_id, "0xe277a9d5");
            assert_eq!(t.fee_rate_bps.as_deref(), Some("0"));
        }
        other => panic!("expected Trade, got {other:?}"),
    }

    let tick = format!(
        r#"{{"event_type":"tick_size_change","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","old_tick_size":"0.01","new_tick_size":"0.001","timestamp":"1796974855000"}}"#
    );
    match &parse_message(&tick).expect("tick")[0] {
        ParsedEvent::TickSizeChange {
            asset_id,
            old_tick_size,
            new_tick_size,
        } => {
            assert_eq!(asset_id, YES_TOKEN);
            assert_eq!(old_tick_size.as_deref(), Some("0.01"));
            assert_eq!(new_tick_size.as_deref(), Some("0.001"));
        }
        other => panic!("expected TickSizeChange, got {other:?}"),
    }

    let bba = format!(
        r#"{{"event_type":"best_bid_ask","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","best_bid":"0.31","best_ask":"0.32","spread":"0.01","timestamp":"1796974853164"}}"#
    );
    assert!(matches!(
        parse_message(&bba).expect("bba")[0],
        ParsedEvent::Ignored
    ));

    // Malformed payloads and plain-text venue errors must fail loudly.
    for bad in [
        "INVALID OPERATION".to_string(),
        format!(
            r#"{{"event_type":"price_change","timestamp":"1796974838017","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0","size":"10","side":"BUY"}}]}}"#
        ),
        format!(
            r#"{{"event_type":"price_change","timestamp":"1796974838017","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.31","size":"-1","side":"BUY"}}]}}"#
        ),
        format!(
            r#"{{"event_type":"price_change","timestamp":"1796974838017","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.31","size":"1","side":"BUY","best_bid":"-0.01"}}]}}"#
        ),
        format!(
            r#"{{"event_type":"last_trade_price","asset_id":"{YES_TOKEN}","price":"0.32","size":"0","side":"BUY","timestamp":"1796974853183"}}"#
        ),
        format!(
            r#"{{"event_type":"last_trade_price","asset_id":"{YES_TOKEN}","price":"0.32","size":"1","side":"HOLD","timestamp":"1796974853183"}}"#
        ),
        format!(
            r#"{{"event_type":"book","asset_id":"{YES_TOKEN}","timestamp":"0","bids":[],"asks":[]}}"#
        ),
    ] {
        assert!(parse_message(&bad).is_err(), "expected error for {bad}");
    }
}

#[test]
fn bbo_mismatch_unseeds_resubscribes_and_three_mismatches_bail() {
    let dir = temp_test_dir("mismatches");
    let market = test_market(YES_TOKEN, "fed-jan-2027", "Yes");
    let instrument = market.instrument.clone();
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![market],
    };
    let mut app = test_app(config);
    let now_ms = unix_ms();
    let recv_ns = now_ms * 1_000_000;

    let snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{now_ms}","hash":"h1","bids":[{{"price":"0.31","size":"100"}}],"asks":[{{"price":"0.32","size":"100"}}]}}"#
    );
    // Reports best_bid=0.35 while local book still has best_bid=0.31
    let bad_pc = |ts_ms: i64| {
        format!(
            r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{ts_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.31","size":"90","side":"BUY","hash":"h2","best_bid":"0.35","best_ask":"0.32"}}]}}"#
        )
    };
    let next_pc = |ts_ms: i64| {
        format!(
            r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{ts_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.31","size":"85","side":"BUY","hash":"h3","best_bid":"0.35","best_ask":"0.32"}}]}}"#
        )
    };

    // Mismatch 1 -> held at ts, triggers unseed + resubscribe once ts advances
    app.handle_text(&snap, recv_ns).expect("snap 1");
    app.handle_text(&bad_pc(now_ms), recv_ns + 1_000_000)
        .expect("pending 1");
    assert!(app.resubscribe.is_empty());
    app.handle_text(&next_pc(now_ms + 1), recv_ns + 2_000_000)
        .expect("mismatch 1");
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);
    app.resubscribe.clear();

    // Mismatch 2 -> unseed + resubscribe via stale timeout
    app.handle_text(&snap, recv_ns + 3_000_000).expect("snap 2");
    app.handle_text(&bad_pc(now_ms + 2), recv_ns + 4_000_000)
        .expect("pending 2");
    app.expire_stale_pending_batches(recv_ns + 4_000_000 + PENDING_BATCH_TIMEOUT_NS + 1)
        .expect("mismatch 2 timeout");
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);
    app.resubscribe.clear();

    // Mismatch 3 -> bail
    app.handle_text(&snap, recv_ns + 600_000_000)
        .expect("snap 3");
    app.handle_text(&bad_pc(now_ms + 10), recv_ns + 601_000_000)
        .expect("pending 3");
    let err = app
        .handle_text(&next_pc(now_ms + 11), recv_ns + 602_000_000)
        .unwrap_err();
    assert!(
        err.to_string().contains("3 consecutive resync failures")
            && err.to_string().contains("BBO mismatch"),
        "{err}"
    );

    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::from(instrument.as_str()),
            (recv_ns - 60_000_000_000) as u64,
            (recv_ns + 60_000_000_000) as u64,
        )
        .expect("load packets");
    let snapshots: Vec<(usize, usize)> = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| match &u.payload {
            MarketDataUpdatePayload::Snapshot(monte_engine::SnapshotUpdate::BookSnapshot(s)) => {
                Some((s.bids.len(), s.asks.len()))
            }
            _ => None,
        })
        .collect();
    // snap 1, mismatch 1 unseed (0,0), snap 2, mismatch 2 unseed (0,0), snap 3
    assert_eq!(snapshots, vec![(1, 1), (0, 0), (1, 1), (0, 0), (1, 1)]);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_from_fake_websocket_and_replays_from_segment_header() {
    let dir = temp_test_dir("e2e");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let now_ms = unix_ms();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = accept_async(stream).await.expect("handshake");

        // Expect initial market subscribe frame
        let sub = ws.next().await.expect("sub").expect("ok");
        let sub_json: serde_json::Value =
            serde_json::from_str(sub.to_text().expect("text")).expect("json");
        assert_eq!(sub_json["type"], "market");
        assert_eq!(sub_json["assets_ids"], json!([YES_TOKEN]));

        // Send initial book snapshot array (bids ascending, asks descending on wire)
        let snap = format!(
            r#"[{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{now_ms}","hash":"h0","bids":[{{"price":"0.30","size":"50"}},{{"price":"0.31","size":"100"}}],"asks":[{{"price":"0.33","size":"200"}},{{"price":"0.32","size":"150"}}]}}]"#
        );
        ws.send(Message::Text(snap.into())).await.expect("snap");

        // Send price_change containing both subscribed YES token and unsubscribed NO sibling
        let pc = format!(
            r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{NO_TOKEN}","price":"0.68","size":"75","side":"BUY","hash":"hn","best_bid":"0.68","best_ask":"0.69"}},{{"asset_id":"{YES_TOKEN}","price":"0.32","size":"75","side":"SELL","hash":"h1","best_bid":"0.31","best_ask":"0.32"}}]}}"#,
            now_ms + 10
        );
        ws.send(Message::Text(pc.into())).await.expect("pc");

        // Send trade print
        let trade = format!(
            r#"{{"event_type":"last_trade_price","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","price":"0.32","size":"75","fee_rate_bps":"0","side":"BUY","timestamp":"{}","transaction_hash":"0xdeadbeef"}}"#,
            now_ms + 20
        );
        ws.send(Message::Text(trade.into())).await.expect("trade");
        let _ = ws.send(Message::Close(None)).await;
        while ws.next().await.is_some() {}
    });

    let market = test_market(YES_TOKEN, "fed-jan-2027", "Yes");
    let instrument = market.instrument.clone();
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: format!("ws://{addr}"),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![market],
    };
    let app = test_app(config);
    let err = app
        .run()
        .await
        .expect_err("expected Close frame to stop recorder");
    assert!(
        err.to_string().contains("closed by the venue"),
        "unexpected error: {err}"
    );
    server.await.expect("server");

    let segs = segment_files(&dir.join("polymarket").join("events").join(YES_TOKEN));
    assert_eq!(segs.len(), 1);
    let def: MarketDefinition = segment_definition(&segs[0]);
    assert_eq!(def.token_id, YES_TOKEN);
    assert_eq!(
        def.instrument,
        format!("POLYMARKET.FED-JAN-2027_YES_{}", token_id_hash8(YES_TOKEN))
    );

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::from(instrument.as_str()),
            ((now_ms - 60_000) * 1_000_000) as u64,
            ((now_ms + 60_000) * 1_000_000) as u64,
        )
        .expect("replay");

    let mut snap_bids = Vec::new();
    let mut snap_asks = Vec::new();
    let mut level_update_count = 0usize;
    let mut trades = Vec::new();
    for update in packets.iter().flat_map(|p| p.updates()) {
        if let Some(s) = update.as_book_snapshot() {
            snap_bids = s.bids.iter().map(|l| (l.price, l.quantity())).collect();
            snap_asks = s.asks.iter().map(|l| (l.price, l.quantity())).collect();
        } else if let Some(m) = update.as_multi_level_book_update() {
            level_update_count += m.updates.len();
        } else if let Some(t) = update.as_trade_update() {
            trades.push((t.side, t.price, t.size));
        }
    }
    assert_eq!(snap_bids, vec![(0.31, 100.0), (0.30, 50.0)]);
    assert_eq!(snap_asks, vec![(0.32, 150.0), (0.33, 200.0)]);
    assert_eq!(level_update_count, 1);
    assert_eq!(trades, vec![(Side::Buy, 0.32, 75.0)]);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bbo_matching_handles_one_sided_and_epsilon_tolerance() {
    assert!(bbo_matches(
        Some(0.31),
        Some(0.32),
        ReportedBbo::Price(0.31),
        ReportedBbo::Price(0.32),
    ));
    assert!(bbo_matches(
        Some(0.31),
        Some(0.32),
        ReportedBbo::Price(0.31 + 5e-10),
        ReportedBbo::Price(0.32 - 5e-10),
    ));
    assert!(!bbo_matches(
        Some(0.31),
        Some(0.32),
        ReportedBbo::Price(0.31 + 1e-6),
        ReportedBbo::Price(0.32),
    ));
    assert!(bbo_matches(
        None,
        Some(0.32),
        ReportedBbo::Absent,
        ReportedBbo::Price(0.32),
    ));
    assert!(bbo_matches(
        None,
        Some(0.32),
        ReportedBbo::Empty,
        ReportedBbo::Price(0.32),
    ));
    assert!(bbo_matches(
        Some(0.31),
        None,
        ReportedBbo::Price(0.31),
        ReportedBbo::Price(1.0),
    ));
    assert!(!bbo_matches(
        None,
        Some(0.32),
        ReportedBbo::Price(1.0),
        ReportedBbo::Price(0.32),
    ));
    assert!(bbo_matches(
        Some(0.31),
        None,
        ReportedBbo::Price(0.31),
        ReportedBbo::Empty,
    ));
    assert!(!bbo_matches(
        Some(0.31),
        Some(0.32),
        ReportedBbo::Price(0.30),
        ReportedBbo::Price(0.32),
    ));
    assert!(!bbo_matches(
        None,
        Some(0.32),
        ReportedBbo::Price(0.31),
        ReportedBbo::Price(0.32),
    ));
}

#[test]
fn coalesces_same_timestamp_atomic_sweep_without_locking_or_resubscribing() {
    let dir = temp_test_dir("coalesce");
    let market = test_market(YES_TOKEN, "btc-updown-5m", "Up");
    let instrument = market.instrument.clone();
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![market],
    };
    let mut app = test_app(config);
    let now_ms = unix_ms();
    let recv_ns = now_ms * 1_000_000;

    // Initial book: bids 0.35 (50), 0.36 (80); asks 0.37 (100)
    let snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{now_ms}","hash":"h0","bids":[{{"price":"0.35","size":"50"}},{{"price":"0.36","size":"80"}}],"asks":[{{"price":"0.37","size":"100"}}]}}"#
    );
    app.handle_text(&snap, recv_ns).expect("snap");

    // Atomic crossing sell sweeps bid 0.36 and rests 20 on ask 0.36 across two same-ts frames:
    // frame 1 adds SELL 0.36=20 (transiently locking local book at 0.36/0.36),
    // frame 2 removes BUY 0.36=0 (reconciling local book to reported 0.35/0.36).
    let ts_match = now_ms + 5;
    let pc1 = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{ts_match}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.36","size":"20","side":"SELL","hash":"h1","best_bid":"0.35","best_ask":"0.36"}}]}}"#
    );
    let pc2 = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{ts_match}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.36","size":"0","side":"BUY","hash":"h2","best_bid":"0.35","best_ask":"0.36"}}]}}"#
    );
    app.handle_text(&pc1, recv_ns + 5_000_000).expect("pc1");
    assert!(app.resubscribe.is_empty());
    assert!(app.markets[YES_TOKEN].pending.is_some());
    app.handle_text(&pc2, recv_ns + 5_030_000).expect("pc2");
    assert!(app.resubscribe.is_empty());
    assert!(app.markets[YES_TOKEN].pending.is_none());

    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::new(instrument),
            (recv_ns - 60_000_000_000) as u64,
            (recv_ns + 60_000_000_000) as u64,
        )
        .expect("replay");
    let l2s: Vec<_> = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| u.as_multi_level_book_update())
        .collect();
    assert_eq!(l2s.len(), 1, "both frames must coalesce into one L2Update");
    assert_eq!(l2s[0].updates.len(), 2);
    assert_eq!(l2s[0].updates[0].side, Side::Sell);
    assert_eq!(l2s[0].updates[0].price, 0.36);
    assert_eq!(l2s[0].updates[0].qty_after, 20.0);
    assert_eq!(l2s[0].updates[1].side, Side::Buy);
    assert_eq!(l2s[0].updates[1].price, 0.36);
    assert_eq!(l2s[0].updates[1].qty_after, 0.0);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn close_frame_exits_with_error() {
    let dir = temp_test_dir("close_frame");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = accept_async(stream).await.expect("handshake");
        let _ = ws.next().await;
        ws.send(Message::Close(None)).await.expect("send close");
    });

    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: format!("ws://{addr}"),
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market(YES_TOKEN, "fed-jan-2027", "Yes")],
    };
    let app = test_app(config);
    let err = app.run().await.unwrap_err();
    assert!(
        err.to_string().contains("closed by the venue"),
        "expected close error, got {err}"
    );
    server.await.expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_supersedes_pending_batch_cancels_resubscribe_and_caps_pending_len() {
    let dir = temp_test_dir("pending_edge_cases");
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market(YES_TOKEN, "btc-updown-5m", "Up")],
    };
    let mut app = test_app(config);
    let now_ms = unix_ms();
    let recv_ns = now_ms * 1_000_000;

    let snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{now_ms}","hash":"h0","bids":[{{"price":"0.35","size":"50"}}],"asks":[{{"price":"0.37","size":"100"}}]}}"#
    );
    app.handle_text(&snap, recv_ns).expect("seed");

    // Unreconciled same-timestamp frame buffers in `pending`; a fresh `book`
    // snapshot supersedes it without queuing a resubscribe or counting a mismatch.
    let partial = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.36","size":"20","side":"SELL","hash":"h1","best_bid":"0.34","best_ask":"0.36"}}]}}"#,
        now_ms + 1
    );
    app.handle_text(&partial, recv_ns + 1_000_000)
        .expect("partial");
    assert!(app.markets[YES_TOKEN].pending.is_some());
    app.handle_text(&snap, recv_ns + 2_000_000)
        .expect("superseding snap");
    assert!(app.markets[YES_TOKEN].pending.is_none());
    assert!(app.resubscribe.is_empty());
    assert_eq!(app.markets[YES_TOKEN].consecutive_mismatches, 0);

    // Exceeding MAX_PENDING_CHANGES triggers an immediate mismatch + resubscribe.
    let overflow_entries: Vec<String> = (0..=MAX_PENDING_CHANGES)
        .map(|i| {
            format!(
                r#"{{"asset_id":"{YES_TOKEN}","price":"0.35","size":"{}","side":"BUY","best_bid":"0.39","best_ask":"0.37"}}"#,
                50 + i
            )
        })
        .collect();
    let overflow = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{}]}}"#,
        now_ms + 3,
        overflow_entries.join(",")
    );
    app.handle_text(&overflow, recv_ns + 3_000_000)
        .expect("overflow triggers mismatch");
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);
    assert_eq!(app.markets[YES_TOKEN].consecutive_mismatches, 1);

    // An in-flight snapshot cancels the queued resubscribe, keeps the mismatch
    // counter intact, and a subsequent reconciled `price_change` resets it to 0.
    app.handle_text(&snap, recv_ns + 4_000_000)
        .expect("in-flight snap");
    assert!(app.resubscribe.is_empty());
    assert!(app.markets[YES_TOKEN].synced);
    assert_eq!(app.markets[YES_TOKEN].consecutive_mismatches, 1);

    let ok_pc = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.35","size":"60","side":"BUY","hash":"h2","best_bid":"0.35","best_ask":"0.37"}}]}}"#,
        now_ms + 5
    );
    app.handle_text(&ok_pc, recv_ns + 5_000_000).expect("ok_pc");
    assert_eq!(app.markets[YES_TOKEN].consecutive_mismatches, 0);

    app.flush_live().expect("flush");
    app.close_writers().expect("close");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tick_size_is_archived_and_updated_by_tick_size_change_and_book_snapshot() {
    use apache_avro::{Reader, types::Value};

    let dir = temp_test_dir("tick_size");
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market(YES_TOKEN, "btc-updown-5m", "Up")],
    };
    let mut app = test_app(config);
    let now_ms = unix_ms();
    let recv_ns = now_ms * 1_000_000;

    // Initial snapshot without tick_size inherits MarketConfig.tick_size ("0.01").
    let snap1 = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{now_ms}","hash":"h0","bids":[{{"price":"0.96","size":"50"}}],"asks":[{{"price":"0.97","size":"50"}}]}}"#
    );
    app.handle_text(&snap1, recv_ns).expect("snap1");

    let tick_change = format!(
        r#"{{"event_type":"tick_size_change","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","old_tick_size":"0.01","new_tick_size":"0.001","timestamp":"{}"}}"#,
        now_ms + 5
    );
    app.handle_text(&tick_change, recv_ns + 5_000_000)
        .expect("tick_change");

    let pc = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.965","size":"25","side":"BUY","hash":"h1","best_bid":"0.965","best_ask":"0.97"}}]}}"#,
        now_ms + 10
    );
    app.handle_text(&pc, recv_ns + 10_000_000).expect("pc");

    // Snapshot reporting tick_size "0.01" updates subsequent rows again.
    let snap2 = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{}","hash":"h2","tick_size":"0.01","bids":[{{"price":"0.50","size":"50"}}],"asks":[{{"price":"0.51","size":"50"}}]}}"#,
        now_ms + 20
    );
    app.handle_text(&snap2, recv_ns + 20_000_000)
        .expect("snap2");

    let trade = format!(
        r#"{{"event_type":"last_trade_price","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","price":"0.51","size":"10","side":"BUY","fee_rate_bps":"0","timestamp":"{}","transaction_hash":"0x123"}}"#,
        now_ms + 30
    );
    app.handle_text(&trade, recv_ns + 30_000_000)
        .expect("trade");

    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let segs = segment_files(&dir.join("polymarket").join("events").join(YES_TOKEN));
    assert_eq!(segs.len(), 1);
    let file = fs::File::open(&segs[0]).expect("open segment");
    let reader = Reader::new(file).expect("avro reader");
    let tick_sizes: Vec<Option<String>> = reader
        .map(|row| {
            let Value::Record(fields) = row.expect("avro row") else {
                panic!("expected Avro record");
            };
            fields
                .into_iter()
                .find(|(k, _)| k == "tickSize")
                .map(|(_, v)| match v {
                    Value::Union(_, boxed) => match *boxed {
                        Value::Null => None,
                        Value::String(s) => Some(s),
                        other => panic!("unexpected tickSize union value {other:?}"),
                    },
                    other => panic!("unexpected tickSize value {other:?}"),
                })
                .expect("tickSize field")
        })
        .collect();
    assert_eq!(
        tick_sizes,
        vec![
            Some("0.01".to_string()),
            Some("0.001".to_string()),
            Some("0.01".to_string()),
            Some("0.01".to_string()),
        ]
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn write_due_images_stamps_live_envelope_with_last_book_receive_time_and_rotates_cleanly() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let market = test_market(YES_TOKEN, "minute-image-live-ts", "Yes");
    let instrument = market.instrument.clone();
    crate::test_env::with_recorder_env::<serde_json::Value>(
        "polymarket_minute_image_live_ts",
        &[],
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let config = Config {
                data_dir: root.join("polymarket"),
                ws_url: "ws://127.0.0.1:1".to_string(),
                run_seconds: None,
                segment_duration: Some(Duration::from_secs(60)),
                initial_lookback: Duration::from_secs(5),
                avro_codec: AvroCodecChoice::Null,
                markets: vec![market.clone()],
            };
            let mut app = App::from_config(config, test_schema()).expect("app");
            let recv_ns = now_timestamp_ns().expect("now");
            let snap_ms = recv_ns / 1_000_000 - 5;
            let snap = format!(
                r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{snap_ms}","hash":"h0","bids":[{{"price":"0.31","size":"100"}}],"asks":[{{"price":"0.32","size":"150"}}]}}"#
            );
            app.handle_text(&snap, recv_ns).expect("snap");
            app.flush_live().expect("flush initial");

            let due_ns = next_image_ns(recv_ns);
            app.close_expired_writers(due_ns).expect("close expired");
            app.write_due_images(due_ns);
            app.flush_live().expect("flush image");
            app.close_writers().expect("close");

            let collect_envelopes = || {
                payloads
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|payload| {
                        crate::live_consume::parse_market_data_envelope(payload)
                            .ok()
                            .flatten()
                    })
                    .filter(|env| env.meta.instrument.as_str() == instrument)
                    .collect::<Vec<_>>()
            };

            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut envelopes = collect_envelopes();
            while envelopes.len() < 2 && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
                envelopes = collect_envelopes();
            }
            assert_eq!(
                envelopes.len(),
                2,
                "expected initial snapshot + minute image"
            );
            assert_eq!(
                envelopes[1].meta.received_ts_ns,
                Some(recv_ns as u64),
                "live minute image must carry last venue book receive time, not now_ns"
            );
            assert_eq!(
                envelopes[1].packet.as_ref().unwrap().timestamp(),
                recv_ns as u64,
                "live minute image packet timestamp must match last venue book receive time"
            );

            let files = crate::test_env::segment_files(
                &root.join("polymarket").join("events").join(YES_TOKEN),
            );
            assert_eq!(files.len(), 2, "expected 2 rotated segments: {files:?}");
            let reader = HistoricalMarketDataReader::new(Some(root.to_path_buf())).expect("reader");
            let packets = reader
                .load_packets(
                    &InstrumentId::new(instrument.clone()),
                    (recv_ns - 1_000_000_000) as u64,
                    (due_ns + 1_000_000_000) as u64,
                )
                .expect("replay");
            assert_eq!(
                packets.len(),
                2,
                "expected initial snapshot + minute image in replay"
            );
            assert_eq!(packets[0].timestamp(), recv_ns as u64);
            assert_eq!(packets[1].timestamp(), due_ns as u64);
            assert_eq!(
                packets[0].updates()[0].header.venue_timestamp_ns,
                Some((snap_ms * 1_000_000) as u64)
            );
            assert_eq!(
                packets[1].updates()[0].header.venue_timestamp_ns,
                None,
                "synthetic minute image must have venue_timestamp_ns == None"
            );
            assert!(packets[1].updates()[0].as_book_snapshot().is_some());
        },
    );
}

#[tokio::test]
async fn refresh_config_hot_adds_new_token() {
    let dir = temp_test_dir("refresh");
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market(YES_TOKEN, "fed-jan-2027", "Yes")],
    };
    let mut app = test_app(config.clone());
    let mut new_config = config;
    new_config
        .markets
        .push(test_market(NO_TOKEN, "fed-jan-2027", "No"));

    let mut sent: Vec<Message> = Vec::new();
    let mut sink = futures_util::sink::unfold(&mut sent, |buf: &mut Vec<Message>, msg: Message| {
        buf.push(msg);
        futures_util::future::ready(Ok::<_, WsError>(buf))
    });
    app.refresh_config(&mut sink, new_config)
        .await
        .expect("refresh");
    assert!(app.markets.contains_key(NO_TOKEN));
    assert_eq!(sent.len(), 1);
    let sub_json: serde_json::Value =
        serde_json::from_str(sent[0].to_text().unwrap()).expect("json");
    assert_eq!(sub_json["operation"], "subscribe");
    assert_eq!(sub_json["assets_ids"], json!([NO_TOKEN]));

    app.flush_live().expect("flush");
    app.close_writers().expect("close");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn run_from_env_resolves_rest_and_records_segment() {
    use crate::test_env::{
        run_until_done, scripted_socket, segment_rows, serve_json, with_recorder_env,
    };

    let runtime = tokio::runtime::Runtime::new().expect("runtime");

    let rest_url = runtime.block_on(async {
        serve_json(|target, _body| {
            if target == format!("/book?token_id={YES_TOKEN}") {
                (
                    200,
                    json!({
                        "market": CONDITION_ID,
                        "asset_id": YES_TOKEN,
                        "tick_size": "0.01",
                        "min_order_size": "5",
                        "neg_risk": true
                    }),
                )
            } else if target == format!("/markets/{CONDITION_ID}") {
                (
                    200,
                    json!({
                        "condition_id": CONDITION_ID,
                        "market_slug": "fed-jan-2027",
                        "enable_order_book": true,
                        "closed": false,
                        "archived": false,
                        "neg_risk": true,
                        "minimum_tick_size": 0.01,
                        "minimum_order_size": 5,
                        "tokens": [
                            {"token_id": YES_TOKEN, "outcome": "Yes"},
                            {"token_id": NO_TOKEN, "outcome": "No"}
                        ]
                    }),
                )
            } else {
                (404, json!({"error": "not found"}))
            }
        })
        .await
    });

    let now_ms = unix_ms();
    let socket = runtime.block_on(scripted_socket(
        1,
        vec![json!([{
            "event_type": "book",
            "market": CONDITION_ID,
            "asset_id": YES_TOKEN,
            "timestamp": now_ms.to_string(),
            "hash": "h0",
            "bids": [{"price": "0.31", "size": "100"}],
            "asks": [{"price": "0.32", "size": "150"}]
        }])],
    ));

    with_recorder_env(
        "polymarket_run_from_env",
        &[json!({"token_id": YES_TOKEN})],
        &[
            ("POLYMARKET_REST_URL", Some(rest_url.as_str())),
            ("POLYMARKET_WS_URL", Some(socket.url.as_str())),
            ("AVRO_CODEC", Some("null")),
        ],
        |root| {
            let err = run_until_done(&runtime, run_from_env)
                .expect_err("expected scripted socket Close frame to stop recorder");
            assert!(
                err.to_string().contains("closed by the venue"),
                "unexpected error: {err}"
            );
            let files = segment_files(
                &root
                    .join("market_data")
                    .join("polymarket")
                    .join("events")
                    .join(YES_TOKEN),
            );
            assert_eq!(files.len(), 1);
            assert_eq!(segment_rows(&files[0]), 1);
            let def: MarketDefinition = segment_definition(&files[0]);
            assert_eq!(def.token_id, YES_TOKEN);
            assert_eq!(def.condition_id, CONDITION_ID);
            assert_eq!(
                def.instrument,
                format!("POLYMARKET.FED-JAN-2027_YES_{}", token_id_hash8(YES_TOKEN))
            );
        },
    );
}

#[tokio::test]
async fn fetch_definitions_deduplicates_condition_fetches_across_sibling_tokens() {
    use crate::test_env::serve_json;
    use std::sync::{Arc, atomic::AtomicUsize};

    let market_hits = Arc::new(AtomicUsize::new(0));
    let hits = Arc::clone(&market_hits);
    let rest_url = serve_json(move |target, _body| {
        if target == format!("/book?token_id={YES_TOKEN}") {
            (
                200,
                json!({
                    "market": CONDITION_ID,
                    "asset_id": YES_TOKEN,
                    "tick_size": "0.01",
                    "min_order_size": "5",
                    "neg_risk": true
                }),
            )
        } else if target == format!("/book?token_id={NO_TOKEN}") {
            (
                200,
                json!({
                    "market": CONDITION_ID,
                    "asset_id": NO_TOKEN,
                    "tick_size": "0.01",
                    "min_order_size": "5",
                    "neg_risk": true
                }),
            )
        } else if target == format!("/markets/{CONDITION_ID}") {
            hits.fetch_add(1, Ordering::Relaxed);
            (
                200,
                json!({
                    "condition_id": CONDITION_ID,
                    "market_slug": "fed-jan-2027",
                    "enable_order_book": true,
                    "closed": false,
                    "archived": false,
                    "neg_risk": true,
                    "minimum_tick_size": 0.01,
                    "minimum_order_size": 5,
                    "tokens": [
                        {"token_id": YES_TOKEN, "outcome": "Yes"},
                        {"token_id": NO_TOKEN, "outcome": "No"}
                    ]
                }),
            )
        } else {
            (404, json!({"error": "not found"}))
        }
    })
    .await;

    let client = reqwest::Client::new();
    let defs = polymarket::fetch_definitions(
        &client,
        &rest_url,
        &[
            polymarket::MarketId {
                token_id: YES_TOKEN.to_string(),
            },
            polymarket::MarketId {
                token_id: NO_TOKEN.to_string(),
            },
        ],
    )
    .await
    .expect("fetch_definitions");
    assert_eq!(defs.len(), 2);
    assert_eq!(defs[0].outcome, "Yes");
    assert_eq!(defs[1].outcome, "No");
    assert_ne!(defs[0].instrument, defs[1].instrument);
    assert_eq!(
        market_hits.load(Ordering::Relaxed),
        1,
        "sibling tokens on one condition must share a single /markets/{{condition_id}} fetch"
    );
}

#[test]
fn live_updates_match_replayed_recording_for_snapshots_level_updates_and_trades() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let market = test_market(YES_TOKEN, "live-replay-parity", "Yes");
    let instrument = market.instrument.clone();
    crate::test_env::with_recorder_env::<serde_json::Value>(
        "polymarket_live_replay_parity",
        &[],
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let config = Config {
                data_dir: root.join("polymarket"),
                ws_url: "ws://127.0.0.1:1".to_string(),
                run_seconds: None,
                segment_duration: Some(Duration::from_secs(900)),
                initial_lookback: Duration::from_secs(5),
                avro_codec: AvroCodecChoice::Null,
                markets: vec![market.clone()],
            };
            let mut app = App::from_config(config, test_schema()).expect("app");
            let base_ns = now_timestamp_ns().expect("now");
            let base_ms = base_ns / 1_000_000 - 5;

            // 1. Initial book snapshot (wire bids ascending, asks descending).
            let snap = format!(
                r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{base_ms}","hash":"h0","bids":[{{"price":"0.35","size":"50"}},{{"price":"0.36","size":"80"}}],"asks":[{{"price":"0.38","size":"200"}},{{"price":"0.37","size":"100"}}]}}"#
            );
            app.handle_text(&snap, base_ns).expect("snap");
            app.flush_live().expect("flush snap");

            // 2. Two-frame same-timestamp atomic sweep coalesced into one L2Update.
            let sweep_ms = base_ms + 5;
            let frame1 = format!(
                r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{sweep_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.36","size":"20","side":"SELL","hash":"h1","best_bid":"0.35","best_ask":"0.36"}}]}}"#
            );
            let frame2 = format!(
                r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{sweep_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.36","size":"0","side":"BUY","best_bid":"0.35","best_ask":"0.36"}}]}}"#
            );
            app.handle_text(&frame1, base_ns + 5_000_000).expect("f1");
            app.handle_text(&frame2, base_ns + 5_050_000).expect("f2");
            app.flush_live().expect("flush sweep");

            // 3. Trade print.
            let trade_ms = base_ms + 25;
            let trade = format!(
                r#"{{"event_type":"last_trade_price","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","price":"0.36","size":"80","side":"SELL","fee_rate_bps":"0","timestamp":"{trade_ms}","transaction_hash":"0xabc"}}"#
            );
            app.handle_text(&trade, base_ns + 25_000_000)
                .expect("trade");
            app.flush_live().expect("flush trade");
            app.close_writers().expect("close");

            let collect = || {
                payloads
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|raw| {
                        crate::live_consume::parse_market_data_envelope(raw)
                            .ok()
                            .flatten()
                    })
                    .filter(|env| env.meta.instrument.as_str() == instrument)
                    .collect::<Vec<_>>()
            };
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut live_envelopes = collect();
            while live_envelopes.len() < 3 && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
                live_envelopes = collect();
            }
            assert_eq!(live_envelopes.len(), 3, "expected snapshot, sweep, trade");
            let market_types: Vec<_> = payloads
                .lock()
                .unwrap()
                .iter()
                .filter_map(|raw| serde_json::from_slice::<serde_json::Value>(raw).ok())
                .filter(|v| {
                    v.get("instrument").and_then(serde_json::Value::as_str)
                        == Some(market.instrument_symbol.as_str())
                })
                .filter_map(|v| {
                    v.get("market_type")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                })
                .collect();
            assert_eq!(market_types, vec!["prediction", "prediction", "prediction"]);

            let live_items: Vec<_> = live_envelopes
                .into_iter()
                .map(|env| (env.meta.event_ts_ns, env.packet.expect("packet")))
                .collect();

            let reader = HistoricalMarketDataReader::new(Some(root.to_path_buf())).expect("reader");
            let replayed_packets = reader
                .load_packets(
                    &InstrumentId::new(instrument.clone()),
                    (base_ns - 1_000_000_000) as u64,
                    (base_ns + 1_000_000_000) as u64,
                )
                .expect("replay");

            assert_eq!(live_items.len(), replayed_packets.len());
            for ((live_event_ts_ns, live_pkt), replay_pkt) in
                live_items.iter().zip(replayed_packets.iter())
            {
                assert_eq!(live_pkt.timestamp(), replay_pkt.timestamp());
                assert_eq!(live_pkt.updates().len(), replay_pkt.updates().len());
                for (live_upd, replay_upd) in
                    live_pkt.updates().iter().zip(replay_pkt.updates().iter())
                {
                    assert_eq!(live_upd.header.timestamp_ns, replay_upd.header.timestamp_ns);
                    assert_eq!(*live_event_ts_ns, replay_upd.header.venue_timestamp_ns);
                    if let (Some(l), Some(r)) =
                        (live_upd.as_book_snapshot(), replay_upd.as_book_snapshot())
                    {
                        assert_eq!(l.bids.len(), r.bids.len());
                        assert_eq!(l.asks.len(), r.asks.len());
                        for (lb, rb) in l.bids.iter().zip(r.bids.iter()) {
                            assert_eq!((lb.price, lb.quantity()), (rb.price, rb.quantity()));
                        }
                        for (la, ra) in l.asks.iter().zip(r.asks.iter()) {
                            assert_eq!((la.price, la.quantity()), (ra.price, ra.quantity()));
                        }
                    } else if let (Some(l), Some(r)) = (
                        live_upd.as_multi_level_book_update(),
                        replay_upd.as_multi_level_book_update(),
                    ) {
                        assert_eq!(l.updates.len(), r.updates.len());
                        for (lu, ru) in l.updates.iter().zip(r.updates.iter()) {
                            assert_eq!(
                                (lu.side, lu.price, lu.qty_after),
                                (ru.side, ru.price, ru.qty_after)
                            );
                        }
                    } else if let (Some(l), Some(r)) =
                        (live_upd.as_trade_update(), replay_upd.as_trade_update())
                    {
                        assert_eq!((l.side, l.price, l.size), (r.side, r.price, r.size));
                    } else {
                        panic!("live/replay payload mismatch: {live_upd:?} vs {replay_upd:?}");
                    }
                }
            }
        },
    );
}

#[test]
fn locked_or_crossed_book_is_not_treated_as_reconciled() {
    let dir = temp_test_dir("locked_crossed_bbo");
    let market = test_market(YES_TOKEN, "locked-crossed", "Yes");
    let instrument = market.instrument.clone();
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![market],
    };
    let mut app = test_app(config);
    let recv_ns = now_timestamp_ns().expect("now");
    let base_ms = recv_ns / 1_000_000 - 10;

    // Seed book: bid 0.35, ask 0.37.
    let snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{base_ms}","hash":"h0","bids":[{{"price":"0.35","size":"50"}}],"asks":[{{"price":"0.37","size":"100"}}]}}"#
    );
    app.handle_text(&snap, recv_ns).expect("seed");

    // Frame 1 adds an ask at 0.35 (locking the book at 0.35/0.35) while
    // omitting best_bid/best_ask. Must NOT reconcile yet.
    let lock_ms = base_ms + 5;
    let frame1 = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{lock_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.35","size":"20","side":"SELL"}}]}}"#
    );
    app.handle_text(&frame1, recv_ns + 5_000_000).expect("f1");
    assert!(
        app.markets[YES_TOKEN].pending.is_some(),
        "locked book with absent reported BBO must stay pending"
    );

    // Frame 2 removes the 0.35 bid, restoring an uncrossed book (empty bid, ask 0.35).
    let frame2 = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{lock_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.35","size":"0","side":"BUY","best_bid":"","best_ask":"0.35"}}]}}"#
    );
    app.handle_text(&frame2, recv_ns + 5_100_000).expect("f2");
    assert!(app.markets[YES_TOKEN].pending.is_none());
    assert!(app.markets[YES_TOKEN].synced);

    // A frame that crosses the book and reports a crossed/locked BBO also stays
    // pending and times out into an unseed marker with no venue_timestamp_ns.
    let cross_ms = base_ms + 10;
    let cross_recv = recv_ns + 10_000_000;
    let cross = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{cross_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.36","size":"10","side":"BUY","best_bid":"0.36","best_ask":"0.35"}}]}}"#
    );
    app.handle_text(&cross, cross_recv).expect("cross");
    assert!(app.markets[YES_TOKEN].pending.is_some());

    let timeout_ns = cross_recv + PENDING_BATCH_TIMEOUT_NS + 1_000_000;
    app.expire_stale_pending_batches(timeout_ns)
        .expect("expire");
    assert!(!app.markets[YES_TOKEN].synced);
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);

    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::new(instrument),
            (recv_ns - 1_000_000_000) as u64,
            (timeout_ns + 1_000_000_000) as u64,
        )
        .expect("replay");
    // Expect: initial snapshot, coalesced uncrossed L2Update, timeout unseed snapshot.
    assert_eq!(packets.len(), 3);
    let unseed = &packets[2].updates()[0];
    let snap_upd = unseed.as_book_snapshot().expect("empty unseed snapshot");
    assert!(snap_upd.bids.is_empty() && snap_upd.asks.is_empty());
    assert_eq!(
        unseed.header.venue_timestamp_ns, None,
        "synthetic timeout unseed marker must not carry a stale venue_timestamp_ns"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn mid_window_replay_seeds_from_prior_minute_image() {
    let dir = temp_test_dir("mid_window_seed");
    let market = test_market(YES_TOKEN, "mid-window-seed", "Yes");
    let instrument = market.instrument.clone();
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(60)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![market],
    };
    let mut app = test_app(config);
    let recv_ns = now_timestamp_ns().expect("now");
    let base_ms = recv_ns / 1_000_000 - 10;

    let snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{base_ms}","hash":"h0","bids":[{{"price":"0.40","size":"100"}}],"asks":[{{"price":"0.42","size":"120"}}]}}"#
    );
    app.handle_text(&snap, recv_ns).expect("seed");

    let image_ns = app.markets[YES_TOKEN]
        .next_image_ns
        .expect("next_image_ns");
    app.close_expired_writers(image_ns).expect("rotate before image");
    app.write_due_images(image_ns);

    let after_ns = image_ns + 2_000_000_000;
    let after_ms = after_ns / 1_000_000 - 5;
    let delta = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{after_ms}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.41","size":"50","side":"BUY","best_bid":"0.41","best_ask":"0.42"}}]}}"#
    );
    app.handle_text(&delta, after_ns).expect("delta");
    app.flush_live().expect("flush");
    app.close_expired_writers(next_image_ns(after_ns))
        .expect("finalize image segment");
    app.close_writers().expect("close");

    // Start replay strictly after the minute image and before the delta.
    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::new(instrument),
            (image_ns + 500_000_000) as u64,
            (after_ns + 1_000_000_000) as u64,
        )
        .expect("replay");
    assert_eq!(packets.len(), 2, "expected seed minute image + delta");
    let seed = packets[0].updates()[0]
        .as_book_snapshot()
        .expect("seeded from minute image");
    assert_eq!(seed.bids.len(), 1);
    assert_eq!(seed.bids[0].price, 0.40);
    assert_eq!(packets[0].updates()[0].header.venue_timestamp_ns, None);
    assert!(packets[1].updates()[0].as_multi_level_book_update().is_some());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn live_and_replay_parity_for_same_timestamp_l2_updates_and_unseed_marker() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let market = test_market(YES_TOKEN, "same-ts-unseed-parity", "Yes");
    let instrument = market.instrument.clone();
    crate::test_env::with_recorder_env::<serde_json::Value>(
        "polymarket_same_ts_unseed_parity",
        &[],
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let config = Config {
                data_dir: root.join("polymarket"),
                ws_url: "ws://127.0.0.1:1".to_string(),
                run_seconds: None,
                segment_duration: Some(Duration::from_secs(900)),
                initial_lookback: Duration::from_secs(5),
                avro_codec: AvroCodecChoice::Null,
                markets: vec![market.clone()],
            };
            let mut app = App::from_config(config, test_schema()).expect("app");
            let base_ns = now_timestamp_ns().expect("now");
            let base_ms = base_ns / 1_000_000 - 10;

            let snap = format!(
                r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{base_ms}","hash":"h0","bids":[{{"price":"0.35","size":"50"}}],"asks":[{{"price":"0.37","size":"100"}}]}}"#
            );
            app.handle_text(&snap, base_ns).expect("snap");

            // Two reconciled price_change frames sharing one receive timestamp.
            let same_recv = base_ns + 5_000_000;
            let pc1 = format!(
                r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.35","size":"60","side":"BUY","best_bid":"0.35","best_ask":"0.37"}}]}}"#,
                base_ms + 1
            );
            let pc2 = format!(
                r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.37","size":"90","side":"SELL","best_bid":"0.35","best_ask":"0.37"}}]}}"#,
                base_ms + 2
            );
            app.handle_text(&pc1, same_recv).expect("pc1");
            app.handle_text(&pc2, same_recv).expect("pc2");

            // Mismatch + timeout emits an empty-snapshot unseed marker.
            let bad_recv = base_ns + 10_000_000;
            let bad = format!(
                r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.35","size":"70","side":"BUY","best_bid":"0.36","best_ask":"0.37"}}]}}"#,
                base_ms + 3
            );
            app.handle_text(&bad, bad_recv).expect("bad");
            let timeout_ns = bad_recv + PENDING_BATCH_TIMEOUT_NS + 1_000_000;
            app.expire_stale_pending_batches(timeout_ns)
                .expect("expire");

            app.flush_live().expect("flush");
            app.close_writers().expect("close");

            let collect = || {
                payloads
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|raw| {
                        crate::live_consume::parse_market_data_envelope(raw)
                            .ok()
                            .flatten()
                    })
                    .filter(|env| env.meta.instrument.as_str() == instrument)
                    .map(|env| env.packet.expect("packet"))
                    .collect::<Vec<_>>()
            };
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut live_pkts = collect();
            while live_pkts.len() < 3 && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
                live_pkts = collect();
            }

            let reader = HistoricalMarketDataReader::new(Some(root.to_path_buf())).expect("reader");
            let replay_pkts = reader
                .load_packets(
                    &InstrumentId::new(instrument),
                    (base_ns - 1_000_000_000) as u64,
                    (timeout_ns + 1_000_000_000) as u64,
                )
                .expect("replay");

            assert_eq!(live_pkts.len(), replay_pkts.len());
            assert_eq!(replay_pkts.len(), 3);
            assert_eq!(replay_pkts[1].updates().len(), 2);
            for (lp, rp) in live_pkts.iter().zip(replay_pkts.iter()) {
                assert_eq!(lp.timestamp(), rp.timestamp());
                assert_eq!(lp.updates().len(), rp.updates().len());
            }
            let live_unseed = live_pkts[2].updates()[0]
                .as_book_snapshot()
                .expect("live unseed snapshot");
            let replay_unseed = replay_pkts[2].updates()[0]
                .as_book_snapshot()
                .expect("replay unseed snapshot");
            assert!(live_unseed.bids.is_empty() && live_unseed.asks.is_empty());
            assert!(replay_unseed.bids.is_empty() && replay_unseed.asks.is_empty());
        },
    );
}

#[tokio::test]
async fn resubscribe_lost_books_sends_unsubscribe_then_subscribe_frames() {
    use futures_util::sink;

    let dir = temp_test_dir("resubscribe_frames");
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market(YES_TOKEN, "resub-frames", "Yes")],
    };
    let mut app = test_app(config);
    app.resubscribe.push(YES_TOKEN.to_string());

    let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
    let sent_clone = sent.clone();
    let mut ws = Box::pin(sink::unfold((), move |(), msg: Message| {
        let sent_clone = sent_clone.clone();
        async move {
            if let Message::Text(text) = msg {
                sent_clone
                    .lock()
                    .unwrap()
                    .push(serde_json::from_str(&text).expect("json"));
            }
            Ok::<_, WsError>(())
        }
    }));

    app.resubscribe_lost_books(&mut ws)
        .await
        .expect("resubscribe");
    assert!(app.resubscribe.is_empty());

    let frames = sent.lock().unwrap();
    assert_eq!(frames.len(), 2);
    assert_eq!(
        frames[0],
        serde_json::json!({"assets_ids": [YES_TOKEN], "operation": "unsubscribe"})
    );
    assert_eq!(
        frames[1],
        serde_json::json!({"assets_ids": [YES_TOKEN], "operation": "subscribe"})
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn initial_lookback_drops_stale_trades_and_keeps_recent_trades() {
    let dir = temp_test_dir("initial_lookback_trades");
    let market = test_market(YES_TOKEN, "lookback-trades", "Yes");
    let instrument = market.instrument.clone();
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![market],
    };
    let mut app = test_app(config);
    let recv_ns = now_timestamp_ns().expect("now");
    let stale_ms = (recv_ns - 10_000_000_000) / 1_000_000;
    let fresh_ms = recv_ns / 1_000_000 - 1_000;

    let stale_trade = format!(
        r#"{{"event_type":"last_trade_price","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","price":"0.50","size":"10","side":"BUY","fee_rate_bps":"0","timestamp":"{stale_ms}","transaction_hash":"0xold"}}"#
    );
    let fresh_trade = format!(
        r#"{{"event_type":"last_trade_price","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","price":"0.51","size":"20","side":"SELL","fee_rate_bps":"0","timestamp":"{fresh_ms}","transaction_hash":"0xnew"}}"#
    );
    app.handle_text(&stale_trade, recv_ns).expect("stale");
    app.handle_text(&fresh_trade, recv_ns + 1_000_000)
        .expect("fresh");
    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::new(instrument),
            (recv_ns - 1_000_000_000) as u64,
            (recv_ns + 1_000_000_000) as u64,
        )
        .expect("replay");
    assert_eq!(packets.len(), 1);
    let trade = packets[0].updates()[0]
        .as_trade_update()
        .expect("fresh trade");
    assert_eq!(trade.price, 0.51);
    assert_eq!(trade.size, 20.0);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn nex_epoch_and_seq_tracking_handles_duplicates_stale_books_gaps_and_restarts() {
    let dir = temp_test_dir("nex_epoch_seq");
    let market = test_market(YES_TOKEN, "nex-seq-test", "Yes");
    let config = Config {
        data_dir: dir.join("polymarket"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![market],
    };
    let mut app = test_app(config);
    let now_ms = unix_ms();
    let recv_ns = now_ms * 1_000_000;

    // 1. Cached initial book snapshot without epoch/seq (and empty hash as after Dec 29).
    let cached_snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{now_ms}","hash":"","bids":[{{"price":"0.31","size":"100"}}],"asks":[{{"price":"0.32","size":"100"}}]}}"#
    );
    app.handle_text(&cached_snap, recv_ns).expect("cached snap");
    assert_eq!(app.markets[YES_TOKEN].cursor, BookCursor::Unsequenced);

    // 2. First sequenced price_change adopts (epoch-1, seq=10) and applies.
    let pc_10 = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.30","size":"50.123456","side":"BUY","hash":"","epoch":"epoch-1","seq":10,"best_bid":"0.31","best_ask":"0.32"}}]}}"#,
        now_ms + 1
    );
    app.handle_text(&pc_10, recv_ns + 1_000_000).expect("pc 10");
    assert_eq!(
        app.markets[YES_TOKEN].cursor,
        BookCursor::Sequenced {
            epoch: "epoch-1".to_string(),
            seq: 10
        }
    );

    // 3. Consecutive seq=11 (including string-encoded seq) applies; mixed-seq frame
    // with accepted seq=12 followed by stale duplicate seq=10 carrying old BBO does
    // not pollute BBO verification (F11).
    let pc_11 = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.29","size":"25","side":"BUY","hash":"","epoch":"epoch-1","seq":"11","best_bid":"0.31","best_ask":"0.32"}}]}}"#,
        now_ms + 2
    );
    app.handle_text(&pc_11, recv_ns + 2_000_000).expect("pc 11");
    app.handle_text(&pc_11, recv_ns + 3_000_000)
        .expect("dup 11 ignored");
    let pc_mixed = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.315","size":"15","side":"BUY","hash":"","epoch":"epoch-1","seq":12,"best_bid":"0.315","best_ask":"0.32"}},{{"asset_id":"{YES_TOKEN}","price":"0.30","size":"50","side":"BUY","hash":"","epoch":"epoch-1","seq":10,"best_bid":"0.31","best_ask":"0.32"}}]}}"#,
        now_ms + 3
    );
    app.handle_text(&pc_mixed, recv_ns + 4_000_000)
        .expect("mixed seq=12 + dup seq=10");
    assert!(app.resubscribe.is_empty());
    assert_eq!(app.markets[YES_TOKEN].book.best_bid(), Some(0.315));
    assert_eq!(
        app.markets[YES_TOKEN].cursor,
        BookCursor::Sequenced {
            epoch: "epoch-1".to_string(),
            seq: 12
        }
    );

    // 4. Stale book snapshot from the same epoch (seq=9 < 12) is ignored.
    let stale_snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{}","hash":"","epoch":"epoch-1","seq":9,"bids":[{{"price":"0.10","size":"1"}}],"asks":[{{"price":"0.90","size":"1"}}]}}"#,
        now_ms + 4
    );
    app.handle_text(&stale_snap, recv_ns + 5_000_000)
        .expect("stale snap ignored");
    assert_eq!(app.markets[YES_TOKEN].book.best_bid(), Some(0.315));
    assert_eq!(
        app.markets[YES_TOKEN].cursor,
        BookCursor::Sequenced {
            epoch: "epoch-1".to_string(),
            seq: 12
        }
    );

    // 5. A gap unseeds the book. A delayed snapshot below the last observed seq must
    // neither cancel the request nor seed the book after we send it.
    let pc_gap = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.28","size":"10","side":"BUY","hash":"","epoch":"epoch-1","seq":14,"best_bid":"0.315","best_ask":"0.32"}},{{"asset_id":"{YES_TOKEN}","price":"0.27","size":"5","side":"BUY","epoch":"epoch-1","seq":15,"best_bid":"0.315","best_ask":"0.32"}}]}}"#,
        now_ms + 5
    );
    app.handle_text(&pc_gap, recv_ns + 6_000_000)
        .expect("gap triggers resync");
    assert!(!app.markets[YES_TOKEN].synced);
    assert_eq!(
        app.markets[YES_TOKEN].cursor,
        BookCursor::Sequenced {
            epoch: "epoch-1".to_string(),
            seq: 15
        }
    );
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);

    let stale_inflight_snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{}","hash":"","epoch":"epoch-1","seq":11,"bids":[{{"price":"0.10","size":"1"}}],"asks":[{{"price":"0.90","size":"1"}}]}}"#,
        now_ms + 6
    );
    app.handle_text(&stale_inflight_snap, recv_ns + 6_500_000)
        .expect("stale in-flight snap ignored during resync");
    assert!(!app.markets[YES_TOKEN].synced);
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);

    let newer = stale_inflight_snap.replace(r#""seq":11"#, r#""seq":13"#);
    app.handle_text(&newer, recv_ns + 6_600_000).unwrap();
    assert!(!app.markets[YES_TOKEN].synced);
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);
    let mut ws = futures_util::sink::unfold((), |(), _: Message| {
        futures_util::future::ready(Ok::<_, WsError>(()))
    });
    app.resubscribe_lost_books(&mut ws).await.unwrap();
    let behind_batch = stale_inflight_snap.replace(r#""seq":11"#, r#""seq":14"#);
    app.handle_text(&behind_batch, recv_ns + 6_700_000).unwrap();
    assert!(!app.markets[YES_TOKEN].synced);

    // A separate frame while waiting raises the floor without applying depth.
    let dropped = pc_11.replace(r#""seq":"11""#, r#""seq":16"#);
    app.handle_text(&dropped, recv_ns + 6_800_000).unwrap();
    assert_eq!(app.markets[YES_TOKEN].book.best_bid(), None);
    let behind_frame = stale_inflight_snap.replace(r#""seq":11"#, r#""seq":15"#);
    app.handle_text(&behind_frame, recv_ns + 6_900_000).unwrap();
    assert!(!app.markets[YES_TOKEN].synced);

    // 6. Re-seed with sequenced snapshot (epoch-1, seq=16), then 3 consecutive
    // publisher restarts (epoch-2, epoch-3, epoch-4) without intervening
    // price_change do NOT bail the recorder (F12).
    let reseed_snap = format!(
        r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{}","hash":"","epoch":"epoch-1","seq":16,"bids":[{{"price":"0.31","size":"100"}}],"asks":[{{"price":"0.32","size":"100"}}]}}"#,
        now_ms + 7
    );
    app.handle_text(&reseed_snap, recv_ns + 7_000_000)
        .expect("reseed");
    assert!(app.markets[YES_TOKEN].synced);
    assert!(app.resubscribe.is_empty());

    for (idx, next_epoch) in ["epoch-2", "epoch-3", "epoch-4"].iter().enumerate() {
        let offset = (idx as i64) * 2;
        let pc_new_epoch = format!(
            r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.30","size":"10","side":"BUY","hash":"","epoch":"{next_epoch}","seq":10,"best_bid":"0.31","best_ask":"0.32"}}]}}"#,
            now_ms + 8 + offset
        );
        app.handle_text(&pc_new_epoch, recv_ns + (8 + offset) * 1_000_000)
            .expect("epoch restart should not bail");
        assert!(!app.markets[YES_TOKEN].synced);
        assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);

        app.handle_text(&reseed_snap, recv_ns + (8 + offset) * 1_000_000)
            .unwrap();
        assert!(!app.markets[YES_TOKEN].synced);
        app.resubscribe_lost_books(&mut ws).await.unwrap();
        let snap_new_epoch = format!(
            r#"{{"event_type":"book","market":"{CONDITION_ID}","asset_id":"{YES_TOKEN}","timestamp":"{}","hash":"","epoch":"{next_epoch}","seq":10,"bids":[{{"price":"0.31","size":"100"}}],"asks":[{{"price":"0.32","size":"100"}}]}}"#,
            now_ms + 9 + offset
        );
        let older = snap_new_epoch.replace(r#""seq":10"#, r#""seq":9"#);
        app.handle_text(&older, recv_ns + (8 + offset) * 1_000_000)
            .unwrap();
        assert!(!app.markets[YES_TOKEN].synced);
        app.handle_text(&snap_new_epoch, recv_ns + (9 + offset) * 1_000_000)
            .expect("reseed on new epoch");
        assert!(app.markets[YES_TOKEN].synced);
        assert!(app.resubscribe.is_empty());
    }

    // 7. Unsequenced price_change after Sequenced cursor triggers resync.
    let pc_unseq = format!(
        r#"{{"event_type":"price_change","market":"{CONDITION_ID}","timestamp":"{}","price_changes":[{{"asset_id":"{YES_TOKEN}","price":"0.30","size":"10","side":"BUY","best_bid":"0.31","best_ask":"0.32"}}]}}"#,
        now_ms + 20
    );
    app.handle_text(&pc_unseq, recv_ns + 20_000_000)
        .expect("unsequenced after sequenced triggers resync");
    assert!(!app.markets[YES_TOKEN].synced);
    assert_eq!(app.resubscribe, vec![YES_TOKEN.to_string()]);

    let _ = fs::remove_dir_all(&dir);
}
