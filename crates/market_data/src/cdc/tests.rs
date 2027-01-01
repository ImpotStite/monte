use super::*;
use crate::level_events::Level;
use crate::recorder_common::AvroCodecChoice;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::{segment_definition, segment_files};
use monte_core::{InstrumentId, Side};
use monte_engine::MarketDataUpdatePayload;
use monte_venues::cdc::{DEFINITION_SCHEMA_VERSION, MarketDefinition, MarketKind};
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_test_dir(label: &str) -> PathBuf {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "monte-cdc-test-{label}-{}-{seq}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

fn test_schema() -> &'static Schema {
    Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/cdc_market_event.avsc")).expect("schema"),
    ))
}

fn test_market(instrument_name: &str, kind: MarketKind, symbol: &str) -> MarketConfig {
    let instrument = format!("CDC.{symbol}");
    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: instrument.clone(),
        kind,
        instrument_name: instrument_name.to_string(),
        base: "BTC".to_string(),
        quote: "USD".to_string(),
        tick_size: "0.1".to_string(),
        qty_step: "0.0001".to_string(),
        price_decimals: 1,
        qty_decimals: 4,
    };
    MarketConfig {
        kind,
        instrument_name: instrument_name.to_string(),
        instrument_symbol: symbol.to_string(),
        instrument,
        definition_json: serde_json::to_string(&def).expect("serialize def"),
    }
}

#[test]
fn parses_book_snapshot_delta_trades_heartbeat_and_errors() {
    // Heartbeat
    let hb = r#"{"id":1587523073344,"method":"public/heartbeat","code":0}"#;
    assert!(matches!(
        parse_message(hb).expect("parse hb"),
        ParsedMessage::Heartbeat(1587523073344)
    ));

    // Subscription ack
    let ack = r#"{"id":1,"method":"subscribe","code":0,"channel":"book.BTC_USD.50"}"#;
    assert!(matches!(
        parse_message(ack).expect("parse ack"),
        ParsedMessage::Control
    ));

    // Benign control frames with null data or missing result header fields
    for control in [
        r#"{"id":1,"method":"subscribe","code":0,"result":null}"#,
        r#"{"id":1,"method":"subscribe","code":0,"result":{}}"#,
        r#"{"id":1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USD","channel":"book","data":null}}"#,
    ] {
        assert!(
            matches!(
                parse_message(control).expect("parse control"),
                ParsedMessage::Control
            ),
            "{control}"
        );
    }

    // Error response
    let err = r#"{"id":1,"method":"subscribe","code":40003,"channel":"book.BTC_USD.150","message":"Unsupported depth/interval combination"}"#;
    match parse_message(err).expect("parse err") {
        ParsedMessage::Error(msg) => {
            assert!(
                msg.contains("40003") && msg.contains("book.BTC_USD.150"),
                "{msg}"
            );
        }
        other => panic!("expected Error, got {other:?}"),
    }

    // Initial 50-trade subscribe response (id > 0) must be dropped as Control
    let initial_trades = r#"{"id":2,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USD","subscription":"trade.BTC_USD","channel":"trade","data":[{"d":"1796661093648582626","t":1796661093648,"p":"47517.86","q":"0.00107","s":"SELL","i":"BTC_USD","m":"4611686018763032977"}]}}"#;
    assert!(matches!(
        parse_message(initial_trades).expect("parse initial trades"),
        ParsedMessage::Control
    ));

    // Live trades (id: -1), newest-first in wire payload
    let live_trades = r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USD","subscription":"trade.BTC_USD","channel":"trade","data":[{"d":"1796661093862516771","t":1796661093862,"p":"47519.95","q":"0.00005","s":"BUY","i":"BTC_USD","m":"4611686018763032978"},{"d":"1796661093862516770","t":1796661093862,"p":"47519.95","q":"0.02000","s":"SELL","i":"BTC_USD","m":"4611686018763032978"}]}}"#;
    match parse_message(live_trades).expect("parse live trades") {
        ParsedMessage::Trades(trades) => {
            assert_eq!(trades.len(), 2);
            assert_eq!(trades[0].trade_id, "1796661093862516771");
            assert_eq!(trades[0].side, Side::Buy);
            assert_eq!(trades[1].trade_id, "1796661093862516770");
            assert_eq!(trades[1].side, Side::Sell);
            assert_eq!(trades[1].price, 47519.95);
            assert_eq!(trades[1].size, 0.02);
            assert_eq!(trades[1].timestamp_ns, 1_796_661_093_862_000_000);
        }
        other => panic!("expected Trades, got {other:?}"),
    }

    // Book snapshot
    let snap = r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTCUSD-PERP","subscription":"book.BTCUSD-PERP.50","channel":"book","depth":50,"data":[{"asks":[["47562.9","0.2727","2"]],"bids":[["47555.3","0.0001","1"]],"t":1796661110523,"tt":1796661110518,"u":401942755191904,"cs":1608688936}]}}"#;
    match parse_message(snap).expect("parse snap") {
        ParsedMessage::BookSnapshots(snaps) => {
            assert_eq!(snaps.len(), 1);
            let s = &snaps[0];
            assert_eq!(s.instrument_name, "BTCUSD-PERP");
            assert_eq!(s.update_id, 401942755191904);
            assert_eq!(s.timestamp_ns, 1_796_661_110_518_000_000);
            assert_eq!(s.event_timestamp_ns, Some(1_796_661_110_523_000_000));
            assert_eq!(
                s.bids,
                vec![Level {
                    price: 47555.3,
                    size: 0.0001
                }]
            );
            assert_eq!(
                s.asks,
                vec![Level {
                    price: 47562.9,
                    size: 0.2727
                }]
            );
        }
        other => panic!("expected BookSnapshots, got {other:?}"),
    }

    // Book delta (including multi-entry batch in `data`)
    let delta = r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTCUSD-PERP","subscription":"book.BTCUSD-PERP.50","channel":"book.update","depth":50,"data":[{"update":{"asks":[["47562.9","0","0"]],"bids":[["47555.3","0.5000","2"]]},"t":1796661110533,"tt":1796661110527,"u":401942755302592,"pu":401942755191904,"cs":355880647},{"update":{"bids":[["47555.4","1.0000","1"]]},"t":1796661110543,"tt":1796661110537,"u":401942755302593,"pu":401942755302592,"cs":355880648}]}}"#;
    match parse_message(delta).expect("parse delta") {
        ParsedMessage::BookDeltas(deltas) => {
            assert_eq!(deltas.len(), 2);
            let d = &deltas[0];
            assert_eq!(d.instrument_name, "BTCUSD-PERP");
            assert_eq!(d.prev_update_id, 401942755191904);
            assert_eq!(d.update_id, 401942755302592);
            assert_eq!(d.timestamp_ns, 1_796_661_110_527_000_000);
            assert_eq!(d.event_timestamp_ns, Some(1_796_661_110_533_000_000));
            assert_eq!(
                d.bids,
                vec![Level {
                    price: 47555.3,
                    size: 0.5
                }]
            );
            assert_eq!(
                d.asks,
                vec![Level {
                    price: 47562.9,
                    size: 0.0
                }]
            );
            assert_eq!(deltas[1].prev_update_id, 401942755302592);
            assert_eq!(deltas[1].update_id, 401942755302593);
            assert_eq!(
                deltas[1].bids,
                vec![Level {
                    price: 47555.4,
                    size: 1.0
                }]
            );
        }
        other => panic!("expected BookDeltas, got {other:?}"),
    }
}

#[test]
fn sequence_gap_triggers_resubscribe_and_three_gaps_bail() {
    let _env = crate::test_env::recorder_env();
    let dir = temp_test_dir("gaps");
    let config = Config {
        data_dir: dir.join("cdc"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        book_depth: 50,
        book_update_frequency_ms: 10,
        subscribe_delay: Duration::ZERO,
        run_seconds: None,
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market("BTCUSD-PERP", MarketKind::Perp, "BTCUSDP")],
    };
    let mut app = App::from_config(config, test_schema()).expect("app");
    let now_ms = unix_ms() as i64;
    let recv_ns = now_ms * 1_000_000;

    let snap = |u: i64| {
        format!(
            r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTCUSD-PERP","subscription":"book.BTCUSD-PERP.50","channel":"book","depth":50,"data":[{{"asks":[["50001.0","1.0","1"]],"bids":[["50000.0","1.0","1"]],"t":{now_ms},"tt":{now_ms},"u":{u}}}]}}}}"#
        )
    };
    let gap = |pu: i64, u: i64| {
        format!(
            r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTCUSD-PERP","subscription":"book.BTCUSD-PERP.50","channel":"book.update","depth":50,"data":[{{"update":{{"bids":[["50000.0","2.0","1"]]}},"t":{now_ms},"tt":{now_ms},"u":{u},"pu":{pu}}}]}}}}"#
        )
    };

    // Gap 1 -> resubscribe
    app.handle_text(&snap(100), recv_ns).expect("snap 1");
    app.handle_text(&gap(105, 110), recv_ns + 1_000_000)
        .expect("gap 1");
    assert_eq!(app.resubscribe, vec!["BTCUSD-PERP".to_string()]);
    app.resubscribe.clear();

    // Gap 2 -> resubscribe
    app.handle_text(&snap(200), recv_ns + 2_000_000)
        .expect("snap 2");
    app.handle_text(&gap(205, 210), recv_ns + 3_000_000)
        .expect("gap 2");
    assert_eq!(app.resubscribe, vec!["BTCUSD-PERP".to_string()]);
    app.resubscribe.clear();

    // Gap 3 -> bail
    app.handle_text(&snap(300), recv_ns + 4_000_000)
        .expect("snap 3");
    let err = app
        .handle_text(&gap(305, 310), recv_ns + 5_000_000)
        .unwrap_err();
    assert!(
        err.to_string().contains("3 consecutive sequence gaps"),
        "{err}"
    );

    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::from("CDC.BTCUSDP"),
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
    // snap 1, gap 1 unseed (empty), snap 2, gap 2 unseed (empty), snap 3 (gap 3 bailed)
    assert_eq!(snapshots, vec![(1, 1), (0, 0), (1, 1), (0, 0), (1, 1)]);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_from_fake_websocket_and_replays_from_segment_header() {
    let _env = crate::test_env::recorder_env();
    let dir = temp_test_dir("e2e");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let now_ms = unix_ms() as i64;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = accept_async(stream).await.expect("handshake");

        // Expect 2 subscribe frames (book + trade)
        let sub_book = ws.next().await.expect("sub book").expect("ok");
        let sub_book_json: serde_json::Value =
            serde_json::from_str(sub_book.to_text().expect("text")).expect("json");
        assert_eq!(sub_book_json["method"], "subscribe");
        assert_eq!(
            sub_book_json["params"]["book_subscription_type"],
            "SNAPSHOT_AND_UPDATE"
        );
        assert_eq!(sub_book_json["params"]["book_update_frequency"], 10);

        let sub_trade = ws.next().await.expect("sub trade").expect("ok");
        let sub_trade_json: serde_json::Value =
            serde_json::from_str(sub_trade.to_text().expect("text")).expect("json");
        assert_eq!(sub_trade_json["method"], "subscribe");

        // Send heartbeat and verify reply
        ws.send(Message::Text(
            r#"{"id":999,"method":"public/heartbeat","code":0}"#.into(),
        ))
        .await
        .expect("send hb");
        let hb_reply = ws.next().await.expect("hb reply").expect("ok");
        let hb_json: serde_json::Value =
            serde_json::from_str(hb_reply.to_text().expect("text")).expect("json");
        assert_eq!(hb_json["method"], "public/respond-heartbeat");
        assert_eq!(hb_json["id"], 999);

        // Send initial historical trade snapshot (id: 2) -> should be ignored
        let hist_trade = format!(
            r#"{{"id":2,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"trade.BTC_USD","channel":"trade","data":[{{"d":"1","t":{},"p":"40000.00","q":"1.0","s":"SELL","i":"BTC_USD"}}]}}}}"#,
            now_ms - 100
        );
        ws.send(Message::Text(hist_trade.into()))
            .await
            .expect("send hist");

        // Send book snapshot, contiguous delta, and live trade
        let snap = format!(
            r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.50","channel":"book","depth":50,"data":[{{"asks":[["50001.00","2.5","1"]],"bids":[["50000.00","1.5","1"]],"t":{},"tt":{},"u":100}}]}}}}"#,
            now_ms,
            now_ms - 5
        );
        ws.send(Message::Text(snap.into()))
            .await
            .expect("send snap");

        let delta = format!(
            r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.50","channel":"book.update","depth":50,"data":[{{"update":{{"bids":[["50000.50","3.0","1"]]}},"t":{},"tt":{},"u":101,"pu":100}}]}}}}"#,
            now_ms + 10,
            now_ms + 5
        );
        ws.send(Message::Text(delta.into()))
            .await
            .expect("send delta");

        let trade = format!(
            r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"trade.BTC_USD","channel":"trade","data":[{{"d":"9","t":{},"p":"50002.00","q":"0.10","s":"BUY","i":"BTC_USD"}},{{"d":"42","t":{},"p":"50001.00","q":"0.25","s":"BUY","i":"BTC_USD"}}]}}}}"#,
            now_ms + 16,
            now_ms + 15
        );
        ws.send(Message::Text(trade.into()))
            .await
            .expect("send trade");

        // Hold the socket open until the client closes at run_seconds so CI
        // scheduling jitter cannot race a fixed server sleep.
        while ws.next().await.is_some() {}
    });

    let config = Config {
        data_dir: dir.join("cdc"),
        ws_url: format!("ws://{addr}"),
        book_depth: 50,
        book_update_frequency_ms: 10,
        subscribe_delay: Duration::ZERO,
        run_seconds: Some(Duration::from_millis(400)),
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Zstandard { level: 0 },
        markets: vec![test_market("BTC_USD", MarketKind::Spot, "BTCUSD")],
    };
    let app = App::from_config(config, test_schema()).expect("app");
    app.run().await.expect("run");
    server.await.expect("server");

    // Verify segment exists under cdc/events/BTC_USD/YYYY/MM/DD/*.avro and carries market_definition
    let market_dir = dir.join("cdc/events/BTC_USD");
    let avro_files = segment_files(&market_dir);
    assert_eq!(avro_files.len(), 1);
    let name = avro_files[0].file_name().unwrap().to_str().unwrap();
    assert!(name.contains('_'), "segment not finalized: {name}");
    let def: MarketDefinition = segment_definition(&avro_files[0]);
    assert_eq!(def.instrument, "CDC.BTCUSD");
    assert_eq!(def.instrument_name, "BTC_USD");
    assert!(!market_dir.join("legacy-market.json").exists());

    // Execution time takes priority over ID. Keep newer ID 9 first on disk.
    let raw = crate::test_env::archived_rows(&avro_files[0]);
    assert_eq!(raw[2]["payload"]["tradeId"], "9");
    assert_eq!(raw[3]["payload"]["tradeId"], "42");

    // Replay through HistoricalMarketDataReader (reads market_definition from segment header)
    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let start_ns = ((now_ms - 60_000) * 1_000_000) as u64;
    let end_ns = ((now_ms + 60_000) * 1_000_000) as u64;
    let packets = reader
        .load_packets(&InstrumentId::new("CDC.BTCUSD"), start_ns, end_ns)
        .expect("replay packets");
    let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
    assert_eq!(
        updates.len(),
        4,
        "expected snapshot, delta, and 2 live trades (initial trade dropped)"
    );
    assert!(matches!(
        updates[0].payload,
        MarketDataUpdatePayload::Snapshot(_)
    ));
    assert!(matches!(
        updates[1].payload,
        MarketDataUpdatePayload::Level(_)
    ));
    assert_eq!(updates[3].as_trade_update().unwrap().price, 50002.0);
    match &updates[2].payload {
        MarketDataUpdatePayload::PublicTrade(monte_engine::PublicTradeUpdate::TradeUpdate(tr)) => {
            assert_eq!(tr.side, Side::Buy);
            assert_eq!(tr.price, 50001.0);
            assert_eq!(tr.size, 0.25);
        }
        other => panic!("expected PublicTrade, got {other:?}"),
    }

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn close_frame_exits_with_error() {
    let _env = crate::test_env::recorder_env();
    let dir = temp_test_dir("close_frame");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = accept_async(stream).await.expect("handshake");
        let _ = ws.next().await;
        let _ = ws.next().await;
        ws.send(Message::Close(None)).await.expect("send close");
    });

    let config = Config {
        data_dir: dir.join("cdc"),
        ws_url: format!("ws://{addr}"),
        book_depth: 50,
        book_update_frequency_ms: 10,
        subscribe_delay: Duration::ZERO,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market("BTC_USD", MarketKind::Spot, "BTCUSD")],
    };
    let app = App::from_config(config, test_schema()).expect("app");
    let err = app.run().await.unwrap_err();
    assert!(
        err.to_string().contains("closed by the venue"),
        "expected close error, got {err}"
    );
    server.await.expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn write_due_images_emits_minute_snapshot_without_venue_time() {
    let _env = crate::test_env::recorder_env();
    let dir = temp_test_dir("minute_image");
    let config = Config {
        data_dir: dir.join("cdc"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        book_depth: 50,
        book_update_frequency_ms: 10,
        subscribe_delay: Duration::ZERO,
        run_seconds: None,
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market("BTC_USD", MarketKind::Spot, "BTCUSD")],
    };
    let mut app = App::from_config(config, test_schema()).expect("app");
    let recv_ns = now_timestamp_ns().expect("now");
    let snap_t_ms = recv_ns / 1_000_000;
    let snap_tt_ms = snap_t_ms - 5;
    let snap = format!(
        r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.50","channel":"book","depth":50,"data":[{{"asks":[["50001.00","2.5","1"]],"bids":[["50000.00","1.5","1"]],"t":{snap_t_ms},"tt":{snap_tt_ms},"u":100}}]}}}}"#
    );
    app.handle_text(&snap, recv_ns).expect("snap");
    let due_ns = next_image_ns(recv_ns);
    app.write_due_images(due_ns).expect("write image");
    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::new("CDC.BTCUSD"),
            (recv_ns - 1_000_000_000) as u64,
            (due_ns + 1_000_000_000) as u64,
        )
        .expect("replay");
    let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
    assert_eq!(updates.len(), 2, "expected initial snapshot + minute image");
    assert_eq!(
        updates[0].header.venue_timestamp_ns,
        Some((snap_tt_ms * 1_000_000) as u64)
    );
    assert_eq!(
        updates[1].header.venue_timestamp_ns, None,
        "synthetic minute image must have venue_timestamp_ns == None"
    );
    assert!(matches!(
        updates[1].payload,
        MarketDataUpdatePayload::Snapshot(_)
    ));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn write_due_images_stamps_live_envelope_with_last_book_receive_time_and_rotates_cleanly() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    crate::test_env::with_recorder_env::<serde_json::Value>(
        "cdc_minute_image_live_ts",
        &[],
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let config = Config {
                data_dir: root.join("cdc"),
                ws_url: "ws://127.0.0.1:1".to_string(),
                book_depth: 50,
                book_update_frequency_ms: 10,
                subscribe_delay: Duration::ZERO,
                run_seconds: None,
                segment_duration: Some(Duration::from_secs(60)),
                initial_lookback: Duration::from_secs(5),
                avro_codec: AvroCodecChoice::Null,
                markets: vec![test_market("BTC_USD", MarketKind::Spot, "BTCUSD")],
            };
            let mut app = App::from_config(config, test_schema()).expect("app");
            let recv_ns = now_timestamp_ns().expect("now");
            let snap_t_ms = recv_ns / 1_000_000;
            let snap_tt_ms = snap_t_ms - 5;
            let snap = format!(
                r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.50","channel":"book","depth":50,"data":[{{"asks":[["50001.00","2.5","1"]],"bids":[["50000.00","1.5","1"]],"t":{snap_t_ms},"tt":{snap_tt_ms},"u":100}}]}}}}"#
            );
            app.handle_text(&snap, recv_ns).expect("snap");
            app.flush_live().expect("flush initial");

            // Cross a 60 s segment boundary and finalize the previous segment before
            // emitting the minute image for the stalled market.
            let due_ns = next_image_ns(recv_ns);
            app.close_expired_writers(due_ns).expect("close expired");
            app.write_due_images(due_ns).expect("write image");
            app.flush_live().expect("flush image");
            app.close_writers().expect("close");

            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while std::time::Instant::now() < deadline {
                if payloads.lock().unwrap().len() >= 2 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }

            let envelopes = crate::test_env::decoded_envelopes(&payloads);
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

            // Verify segment rotation produced two finalized segments and the
            // archived minute image still carries `due_ns` for replay ordering.
            let files = crate::test_env::segment_files(&root.join("cdc/events/BTC_USD"));
            assert_eq!(files.len(), 2, "expected 2 rotated segments: {files:?}");
            let reader = HistoricalMarketDataReader::new(Some(root.to_path_buf())).expect("reader");
            let packets = reader
                .load_packets(
                    &InstrumentId::new("CDC.BTCUSD"),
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
        },
    );
}

#[tokio::test]
async fn refresh_config_hot_adds_new_market() {
    let _env = crate::test_env::recorder_env();
    let dir = temp_test_dir("refresh");
    let config = Config {
        data_dir: dir.join("cdc"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        book_depth: 50,
        book_update_frequency_ms: 10,
        subscribe_delay: Duration::ZERO,
        run_seconds: None,
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market("BTC_USD", MarketKind::Spot, "BTCUSD")],
    };
    let mut app = App::from_config(config.clone(), test_schema()).expect("app");
    let mut new_config = config;
    new_config
        .markets
        .push(test_market("BTCUSD-PERP", MarketKind::Perp, "BTCUSDP"));

    let mut sent: Vec<Message> = Vec::new();
    let mut sink = futures_util::sink::unfold(&mut sent, |buf: &mut Vec<Message>, msg: Message| {
        buf.push(msg);
        futures_util::future::ready(Ok::<_, WsError>(buf))
    });
    app.refresh_config(&mut sink, new_config)
        .await
        .expect("refresh");
    assert!(app.markets.contains_key("BTCUSD-PERP"));
    assert_eq!(
        sent.len(),
        2,
        "expected book + trade subscribe for hot-added market"
    );
    assert!(sent[0].to_text().unwrap().contains("book.BTCUSD-PERP.50"));
    assert!(sent[1].to_text().unwrap().contains("trade.BTCUSD-PERP"));

    app.flush_live().expect("flush");
    app.close_writers().expect("close");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn run_from_env_resolves_rest_and_records_segment() {
    use crate::test_env::{run_until_done, serve_json, with_recorder_env};
    use serde_json::json;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");

    let rest_url = runtime.block_on(async {
        serve_json(|target, _body| {
            if target == "/public/get-instruments" {
                (
                    200,
                    json!({
                        "code": 0,
                        "result": {
                            "data": [{
                                "symbol": "BTC_USD",
                                "inst_type": "CCY_PAIR",
                                "base_ccy": "BTC",
                                "quote_ccy": "USD",
                                "quote_decimals": 2,
                                "quantity_decimals": 5,
                                "price_tick_size": "0.01",
                                "qty_tick_size": "0.00001"
                            }]
                        }
                    }),
                )
            } else {
                (404, json!({"error": "not found"}))
            }
        })
        .await
    });

    let now_ms = unix_ms() as i64;
    let ws_url = runtime.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = accept_async(stream).await.expect("handshake");
            let _ = ws.next().await;
            let _ = ws.next().await;
            let snap = format!(
                r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.50","channel":"book","depth":50,"data":[{{"asks":[["50001.00","2.5","1"]],"bids":[["50000.00","1.5","1"]],"t":{},"tt":{},"u":10}}]}}}}"#,
                now_ms,
                now_ms - 5
            );
            let _ = ws.send(Message::Text(snap.into())).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
            let _ = ws.send(Message::Close(None)).await;
        });
        format!("ws://{addr}")
    });

    with_recorder_env(
        "cdc_run_from_env",
        &[json!({"instrument_name": "BTC_USD"})],
        &[
            ("CDC_REST_URL", Some(&rest_url)),
            ("CDC_WS_URL", Some(&ws_url)),
            ("RUN_SECONDS", Some("5")),
        ],
        |root| {
            let _ = run_until_done(&runtime, run_from_env);
            let market_dir = root.join("market_data/cdc/events/BTC_USD");
            let files = segment_files(&market_dir);
            assert_eq!(files.len(), 1, "expected 1 finalized segment");
            let def: MarketDefinition = segment_definition(&files[0]);
            assert_eq!(def.instrument, "CDC.BTCUSD");
        },
    );
}

#[test]
fn book_snapshot_strips_zero_size_levels_from_book_and_replay() {
    let _env = crate::test_env::recorder_env();
    let dir = temp_test_dir("zero_size_snapshot");
    let config = Config {
        data_dir: dir.join("cdc"),
        ws_url: "ws://127.0.0.1:1".to_string(),
        book_depth: 50,
        book_update_frequency_ms: 10,
        subscribe_delay: Duration::ZERO,
        run_seconds: None,
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(5),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![test_market("BTC_USD", MarketKind::Spot, "BTCUSD")],
    };
    let mut app = App::from_config(config, test_schema()).expect("app");
    let now_ms = unix_ms() as i64;
    let recv_ns = now_ms * 1_000_000;

    let snap = format!(
        r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.50","channel":"book","depth":50,"data":[{{"asks":[["101.0","0","0"],["101.5","2.0","1"]],"bids":[["100.0","0","0"],["99.5","1.5","1"]],"t":{now_ms},"tt":{now_ms},"u":100}}]}}}}"#
    );
    app.handle_text(&snap, recv_ns).expect("snapshot");

    let (bids, asks) = app.markets["BTC_USD"].book.image();
    assert_eq!(
        bids,
        vec![Level {
            price: 99.5,
            size: 1.5
        }]
    );
    assert_eq!(
        asks,
        vec![Level {
            price: 101.5,
            size: 2.0
        }]
    );

    app.flush_live().expect("flush");
    app.close_writers().expect("close");

    let reader = HistoricalMarketDataReader::new(Some(dir.clone())).expect("reader");
    let packets = reader
        .load_packets(
            &InstrumentId::from("CDC.BTCUSD"),
            (recv_ns - 60_000_000_000) as u64,
            (recv_ns + 60_000_000_000) as u64,
        )
        .expect("load packets");
    assert_eq!(packets.len(), 1);
    let updates = packets[0].updates();
    assert_eq!(updates.len(), 1);
    match &updates[0].payload {
        MarketDataUpdatePayload::Snapshot(monte_engine::SnapshotUpdate::BookSnapshot(snapshot)) => {
            assert_eq!(snapshot.bids.len(), 1);
            assert_eq!(snapshot.bids[0].price, 99.5);
            assert_eq!(snapshot.bids[0].quantity(), 1.5);
            assert_eq!(snapshot.asks.len(), 1);
            assert_eq!(snapshot.asks[0].price, 101.5);
            assert_eq!(snapshot.asks[0].quantity(), 2.0);
        }
        other => panic!("expected BookSnapshot, got {other:?}"),
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn live_envelopes_carry_spot_and_perp_market_types() {
    use crate::test_env::{capturing_nats, with_recorder_env};
    use serde_json::Value;

    let (nats_url, payloads) = capturing_nats();
    with_recorder_env(
        "cdc_live_market_types",
        &Vec::<Value>::new(),
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let config = Config {
                data_dir: root.join("market_data/cdc"),
                ws_url: "ws://127.0.0.1:1".to_string(),
                book_depth: 50,
                book_update_frequency_ms: 10,
                subscribe_delay: Duration::ZERO,
                run_seconds: None,
                segment_duration: crate::test_env::ONE_SEGMENT,
                initial_lookback: Duration::from_secs(5),
                avro_codec: AvroCodecChoice::Null,
                markets: vec![
                    test_market("BTC_USD", MarketKind::Spot, "BTCUSD"),
                    test_market("BTCUSD-PERP", MarketKind::Perp, "BTCUSDP"),
                ],
            };
            let mut app = App::from_config(config, test_schema()).expect("app");
            let now_ms = unix_ms() as i64;
            let recv_ns = now_ms * 1_000_000;

            let spot_snap = format!(
                r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.50","channel":"book","depth":50,"data":[{{"asks":[["50001.0","1.0","1"]],"bids":[["50000.0","1.0","1"]],"t":{now_ms},"tt":{now_ms},"u":1}}]}}}}"#
            );
            let perp_snap = format!(
                r#"{{"id":-1,"method":"subscribe","code":0,"result":{{"instrument_name":"BTCUSD-PERP","subscription":"book.BTCUSD-PERP.50","channel":"book","depth":50,"data":[{{"asks":[["50002.0","2.0","1"]],"bids":[["50001.0","2.0","1"]],"t":{now_ms},"tt":{now_ms},"u":1}}]}}}}"#
            );
            app.handle_text(&spot_snap, recv_ns).expect("spot snap");
            app.handle_text(&perp_snap, recv_ns).expect("perp snap");
            app.flush_live().expect("flush");
            app.close_writers().expect("close");

            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while std::time::Instant::now() < deadline {
                if payloads.lock().unwrap().len() >= 2 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }

            let captured = payloads.lock().unwrap();
            let mut market_types = std::collections::BTreeMap::new();
            for raw in captured.iter() {
                let Ok(value) = serde_json::from_slice::<Value>(raw) else {
                    continue;
                };
                if let (Some(inst), Some(mt)) = (
                    value.get("instrument").and_then(Value::as_str),
                    value.get("market_type").and_then(Value::as_str),
                ) {
                    market_types.insert(inst.to_string(), mt.to_string());
                }
            }
            assert_eq!(
                market_types.get("BTCUSD").map(String::as_str),
                Some("spot"),
                "expected spot market_type on BTCUSD envelope: {market_types:?}"
            );
            assert_eq!(
                market_types.get("BTCUSDP").map(String::as_str),
                Some("perp"),
                "expected perp market_type on BTCUSDP envelope: {market_types:?}"
            );
        },
    );
}

#[test]
fn live_trades_keep_their_venue_time() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    crate::test_env::with_recorder_env::<serde_json::Value>(
        "cdc_live_trade_time",
        &[],
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let config = Config {
                data_dir: root.join("cdc"),
                ws_url: "ws://127.0.0.1:1".to_string(),
                book_depth: 50,
                book_update_frequency_ms: 10,
                subscribe_delay: Duration::ZERO,
                run_seconds: None,
                segment_duration: crate::test_env::ONE_SEGMENT,
                initial_lookback: Duration::from_secs(60),
                avro_codec: AvroCodecChoice::Null,
                markets: vec![test_market("BTC_USD", MarketKind::Spot, "BTCUSD")],
            };
            let mut app = App::from_config(config, test_schema()).unwrap();
            let received_ns = now_timestamp_ns().unwrap();
            let first_ms = received_ns / 1_000_000 - 50;
            let trades = |rows: &[(i64, i64)]| {
                let rows: Vec<_> = rows
                    .iter()
                    .map(|(id, ms)| {
                        serde_json::json!({"d": id.to_string(), "t": first_ms + ms, "p": "50001.0",
                            "q": "0.25", "s": "BUY", "i": "BTC_USD"})
                    })
                    .collect();
                serde_json::json!({"id": -1, "method": "subscribe", "code": 0, "result": {
                    "instrument_name": "BTC_USD", "subscription": "trade.BTC_USD",
                    "channel": "trade", "data": rows}})
                .to_string()
            };
            app.handle_text(&trades(&[(1, 0), (2, 1)]), received_ns)
                .unwrap();
            app.handle_text(&trades(&[(3, 1)]), received_ns + 1_000_000)
                .unwrap();
            app.flush_live().unwrap();
            app.close_writers().unwrap();
            crate::test_env::assert_live_matches_archive(&payloads, root, "CDC.BTCUSD");
        },
    );
}
