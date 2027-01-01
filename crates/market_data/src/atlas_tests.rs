use super::*;
use crate::test_env::{
    replay_recent, scripted_socket, segment_definition, segment_files, segment_rows, serve_json,
};
use std::path::Path;

/// An HTTP API serving a trimmed mainnet `atlas.getSymbols`.
async fn fake_symbols() -> String {
    serve_json(|target, body| {
        if target != "/market/rpc" || body["method"] != "atlas.getSymbols" {
            return (404, json!({"message": "NotFound"}));
        }
        let row = |symbol: &str, id: u64, base: &str, kind: &str, multiplier: &str| {
            json!({"symbol": symbol, "marketId": id, "baseAsset": base, "quoteAsset": "USDT",
                   "kind": kind, "tickSize": "1", "lotSize": "0.00001",
                   "minOrderSize": "0.00001", "maxOrderSize": "100", "minOrderNotional": "10",
                   "maxOrderNotional": "500000", "multiplier": multiplier,
                   "aggressiveCollarBps": 125})
        };
        (
            200,
            json!({"jsonrpc": "2.0", "id": body["id"], "result": [
                row("BTCUSDT-PERP", 4294967297, "BTC", "perp", "1"),
                row("ZRO/USDT", 1, "ZRO", "spot", "1"),
                row("ODDUSDT-PERP", 4294967299, "ODD", "perp", "10"),
            ]}),
        )
    })
    .await
}

fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    market_ids: &[u64],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let api_url = runtime.block_on(fake_symbols());
    let entries: Vec<JsonValue> = market_ids
        .iter()
        .map(|id| json!({"market_id": id}))
        .collect();
    let mut all_vars = vec![
        ("ATLAS_API_URL", Some(api_url.as_str())),
        ("ATLAS_WS_URL", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

fn frame(stream: &str, subscription: &str, seq: u64, snapshot: bool, data: JsonValue) -> JsonValue {
    json!({"jsonrpc": "2.0", "method": format!("stream.{stream}"),
           "params": {"subscriptionId": subscription, "seq": seq.to_string(),
                      "snapshot": snapshot, "data": data}})
}

/// The host lists the market ID; the recorder names the market by the
/// checked-in rule and writes the definition into the segment. The book's
/// snapshot and a delta are recorded; a delta whose `prevUpdateId` is past
/// the book's is dropped (the recorder resubscribes); the trades snapshot is
/// history and skipped; a new trade is recorded. Replay reads them back.
#[test]
fn a_recording_carries_the_definition_and_drops_a_gapped_delta() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    let book = |update: &str, prev: Option<&str>, bids: JsonValue, asks: JsonValue| {
        let mut data = json!({"marketId": 4294967297u64, "symbol": "BTCUSDT-PERP",
                              "updateId": update, "bids": bids, "asks": asks, "timestamp": now});
        if let Some(prev) = prev {
            data["prevUpdateId"] = json!(prev);
        }
        data
    };
    let trade = |id: &str| {
        json!({"marketId": 4294967297u64, "symbol": "BTCUSDT-PERP", "price": "70280",
               "size": "0.1", "side": "buy", "timestamp": now, "tradeId": id})
    };
    let messages = vec![
        json!({"jsonrpc": "2.0", "id": 1, "result": {"subscriptionId": "b1", "snapshotSupported": true}}),
        json!({"jsonrpc": "2.0", "id": 2, "result": {"subscriptionId": "t1", "snapshotSupported": true}}),
        frame(
            "order_book",
            "b1",
            1,
            true,
            book(
                "100",
                None,
                json!([["70200", "0.3"]]),
                json!([["70300", "1.2"]]),
            ),
        ),
        frame(
            "order_book",
            "b1",
            2,
            false,
            book(
                "105",
                Some("100"),
                json!([]),
                json!([["70300", "0"], ["70400", "1.2"]]),
            ),
        ),
        // Older than the book: skipped, not a gap.
        frame(
            "order_book",
            "b1",
            3,
            false,
            book("104", Some("99"), json!([]), json!([])),
        ),
        // Names a message the recorder never saw: a gap.
        frame(
            "order_book",
            "b1",
            4,
            false,
            book("120", Some("110"), json!([["70250", "1"]]), json!([])),
        ),
        frame(
            "trades",
            "t1",
            1,
            true,
            json!([trade("core:1:1"), trade("core:1:0")]),
        ),
        frame("trades", "t1", 2, false, json!([trade("core:1:2")])),
    ];
    let socket = runtime.block_on(scripted_socket(3, messages));
    with_recorder_env(
        &runtime,
        "atlas_definition",
        &[4294967297],
        &[("ATLAS_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(error.to_string().contains("closed"), "{error:#}");
            let files = segment_files(&root.join("market_data/atlas/perp/events/BTCUSDTP"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "ATLAS.BTCUSDTP");
            assert_eq!(definition.market_id, 4294967297);
            assert_eq!(
                segment_rows(&files[0]),
                4,
                "the snapshot, one delta, unseed snapshot on gap, and one trade"
            );

            let packets = replay_recent(&root.join("market_data"), "ATLAS.BTCUSDTP").unwrap();
            let updates: usize = packets.iter().map(|packet| packet.updates().len()).sum();
            // The snapshot, the delta, the empty unseed snapshot, and the trade.
            assert_eq!(updates, 4, "{packets:?}");
        },
    );
}

#[test]
fn markets_the_venue_does_not_list_or_size_in_base_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "atlas_unlisted",
        &[4294967297, 4294967999],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(
                format!("{error:#}").contains("ATLAS lists no market 4294967999"),
                "{error:#}"
            );
        },
    );
    with_recorder_env(&runtime, "atlas_units", &[4294967299], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("not base units"), "{error:#}");
    });
    with_recorder_env(&runtime, "atlas_twice", &[1, 1], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    });
}

/// A delta without `prevUpdateId` drops the subscription immediately (so a
/// same-batch follow-up delta is ignored and a matching `stream.closed` does
/// not fail the recorder).
#[test]
fn missing_prev_update_id_resubscribes_and_ignores_matching_stream_closed() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    let messages = vec![
        json!({"jsonrpc": "2.0", "id": 1, "result": {"subscriptionId": "b1", "snapshotSupported": true}}),
        json!({"jsonrpc": "2.0", "id": 2, "result": {"subscriptionId": "t1", "snapshotSupported": true}}),
        frame(
            "order_book",
            "b1",
            1,
            true,
            json!({"marketId": 4294967297u64, "symbol": "BTCUSDT-PERP", "updateId": "100",
                   "bids": [["70200", "0.3"]], "asks": [["70300", "1.2"]], "timestamp": now}),
        ),
        // Delta missing prevUpdateId -> drops b1 immediately.
        frame(
            "order_book",
            "b1",
            2,
            false,
            json!({"marketId": 4294967297u64, "symbol": "BTCUSDT-PERP", "updateId": "105",
                   "bids": [["70250", "1"]], "asks": [], "timestamp": now}),
        ),
        // Same-batch follow-up delta on b1 must be ignored (not archived).
        frame(
            "order_book",
            "b1",
            3,
            false,
            json!({"marketId": 4294967297u64, "symbol": "BTCUSDT-PERP", "updateId": "106",
                   "prevUpdateId": "100", "bids": [["70260", "1"]], "asks": [], "timestamp": now}),
        ),
        // Matching stream.closed for intentionally dropped b1 must be ignored.
        json!({"jsonrpc": "2.0", "method": "stream.closed", "params": {"subscriptionId": "b1"}}),
    ];
    let socket = runtime.block_on(scripted_socket(3, messages));
    with_recorder_env(
        &runtime,
        "atlas_missing_prev",
        &[4294967297],
        &[("ATLAS_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            // Should end from websocket EOF, NOT from stream.closed on b1.
            assert!(
                !error.to_string().contains("ATLAS closed a subscription"),
                "{error:#}"
            );
            let files = segment_files(&root.join("market_data/atlas/perp/events/BTCUSDTP"));
            assert_eq!(files.len(), 1, "{files:?}");
            // Initial snapshot + empty unseed snapshot on gap; both post-gap deltas were dropped.
            assert_eq!(segment_rows(&files[0]), 2);
        },
    );
}

#[test]
fn typed_ws_parsers_handle_fast_path_reordered_keys_and_numeric_variants() {
    // Fast-path book notification with numeric seq/updateId and string timestamp.
    let book_fast = r#"{"jsonrpc":"2.0","method":"stream.order_book","params":{"subscriptionId":"b1","seq":1,"snapshot":true,"data":{"updateId":100,"timestamp":"1796856163116","bids":[["70200","0.3"]],"asks":[["70300","1.2"]]}}}"#;
    let parsed_book: WsBookNotification<'_> = serde_json::from_str(book_fast).unwrap();
    assert_eq!(parsed_book.params.subscription_id.as_deref(), Some("b1"));
    assert_eq!(parsed_book.params.seq, Some(1));
    assert_eq!(parsed_book.params.snapshot, Some(true));
    assert_eq!(parsed_book.params.data.update_id, Some(100));
    assert_eq!(
        parse_timestamp_ns(parsed_book.params.data.timestamp, 999).unwrap(),
        1_796_856_163_116_000_000
    );
    assert_eq!(parsed_book.params.data.bids.as_ref().unwrap().len(), 1);
    assert_eq!(parsed_book.params.data.asks.as_ref().unwrap().len(), 1);

    // Reordered-key route fallback with null timestamp, null snapshot, and null bids.
    let book_reordered = r#"{"params":{"data":{"asks":[["70400","0"]],"bids":null,"prevUpdateId":100,"timestamp":null,"updateId":"105"},"seq":"2","snapshot":null,"subscriptionId":"b1"},"method":"stream.order_book","jsonrpc":"2.0"}"#;
    let route: WsRoute<'_> = serde_json::from_str(book_reordered).unwrap();
    assert_eq!(route.method.as_deref(), Some("stream.order_book"));
    let params: WsBookParams<'_> = serde_json::from_str(route.params.unwrap().get()).unwrap();
    assert_eq!(params.seq, Some(2));
    assert_eq!(params.snapshot, None);
    assert_eq!(params.data.update_id, Some(105));
    assert_eq!(params.data.prev_update_id, Some(100));
    assert_eq!(parse_timestamp_ns(params.data.timestamp, 42).unwrap(), 42);
    assert!(params.data.bids.is_none());
    assert_eq!(params.data.asks.as_ref().unwrap().len(), 1);

    // Trades notification with numeric tradeId and nullable liquidation.
    let trades_fast = r#"{"jsonrpc":"2.0","method":"stream.trades","params":{"subscriptionId":"t1","seq":"2","snapshot":false,"data":[{"price":"70280","size":"0.1","side":"sell","timestamp":1796856163116,"tradeId":98765,"liquidation":null}]}}"#;
    let parsed_trades: WsTradesNotification<'_> = serde_json::from_str(trades_fast).unwrap();
    let trades = parsed_trades.params.data.unwrap();
    assert_eq!(trades.len(), 1);
    assert_eq!(
        parse_buy_sell_side(VENUE, trades[0].side.as_deref().unwrap()).unwrap(),
        Side::Sell
    );
    assert_eq!(trades[0].trade_id.unwrap().get(), "98765");
    assert!(trades[0].liquidation.is_none());
}

#[test]
fn handle_text_routes_fallback_frames_and_rejects_malformed_or_mismatched_streams() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let now_ns = now_ms * 1_000_000;
    with_recorder_env(
        &runtime,
        "atlas_handle_text_fallback",
        &[4294967297],
        &[],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema: &'static Schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/atlas_market_event.avsc")).unwrap(),
            ));
            let mut app = App::from_config(config, schema).unwrap();
            app.pending.insert(1, (4294967297, Stream::OrderBook));
            app.pending.insert(2, (4294967297, Stream::Trades));

            assert!(
                app.handle_text(
                    r#"{"jsonrpc":"2.0","id":1,"result":{"subscriptionId":"b1"}}"#,
                    now_ns,
                )
                .unwrap()
                .is_none()
            );
            assert!(
                app.handle_text(
                    r#"{"jsonrpc":"2.0","id":2,"result":{"subscriptionId":"t1"}}"#,
                    now_ns,
                )
                .unwrap()
                .is_none()
            );

            // Reordered keys force the WsRoute fallback for stream.order_book.
            let reordered_snapshot = format!(
                r#"{{"params":{{"subscriptionId":"b1","seq":1,"snapshot":true,"data":{{"updateId":100,"timestamp":"{now_ms}","bids":[["70200","0.3"]],"asks":[["70300","1.2"]]}}}},"method":"stream.order_book","jsonrpc":"2.0"}}"#
            );
            assert!(
                app.handle_text(&reordered_snapshot, now_ns)
                    .unwrap()
                    .is_none()
            );

            // Leading whitespace forces the WsRoute fallback for stream.order_book delta with null bids.
            let spaced_delta = r#" { "jsonrpc":"2.0","method":"stream.order_book","params":{"subscriptionId":"b1","seq":"2","snapshot":null,"data":{"updateId":"105","prevUpdateId":100,"timestamp":null,"bids":null,"asks":[["70300","0"]]}}}"#;
            assert!(app.handle_text(spaced_delta, now_ns).unwrap().is_none());

            // Reordered keys force the WsRoute fallback for stream.trades with numeric tradeId and null liquidation.
            let reordered_trade = format!(
                r#"{{"params":{{"subscriptionId":"t1","seq":"1","snapshot":false,"data":[{{"price":"70280","size":"0.1","side":"sell","timestamp":{now_ms},"tradeId":98765,"liquidation":null}}]}},"method":"stream.trades","jsonrpc":"2.0"}}"#
            );
            assert!(app.handle_text(&reordered_trade, now_ns).unwrap().is_none());

            // Fast-path prefix with malformed params must fall through to WsRoute and return an error.
            let bad_fast_path = r#"{"jsonrpc":"2.0","method":"stream.order_book","params":{"subscriptionId":"b1","seq":3,"snapshot":false,"data":{"updateId":106,"prevUpdateId":105,"timestamp":"not-a-ts","bids":[],"asks":[]}}}"#;
            let err = app.handle_text(bad_fast_path, now_ns).unwrap_err();
            assert!(
                format!("{err:#}").contains("bad ATLAS order_book params"),
                "{err:#}"
            );

            // Mismatched stream method for a subscription must error (not silently mis-dispatch in release).
            let mismatched = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.order_book","params":{{"subscriptionId":"t1","seq":2,"snapshot":false,"data":{{"updateId":107,"prevUpdateId":105,"timestamp":{now_ms},"bids":[],"asks":[]}}}}}}"#
            );
            let err = app.handle_text(&mismatched, now_ns).unwrap_err();
            assert!(
                format!("{err:#}")
                    .contains("ATLAS order_book frame arrived for trades subscription"),
                "{err:#}"
            );

            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let files = segment_files(&root.join("market_data/atlas/perp/events/BTCUSDTP"));
            assert_eq!(files.len(), 1, "{files:?}");
            assert_eq!(segment_rows(&files[0]), 3, "snapshot, delta, and trade");
        },
    );
}

#[test]
fn parse_trade_core_seq_extracts_core_sequence() {
    assert_eq!(parse_trade_core_seq("core:724044047:0"), Some(724044047));
    assert_eq!(parse_trade_core_seq("core:558607545:3"), Some(558607545));
    assert_eq!(parse_trade_core_seq("core:0:0"), Some(0));
    assert_eq!(parse_trade_core_seq("core:724044047"), None);
    assert_eq!(parse_trade_core_seq("98765"), None);
    assert_eq!(parse_trade_core_seq("core:abc:0"), None);
    assert_eq!(parse_trade_core_seq("null"), None);
}

/// Real-time `bbo` updates arbitrate over 50 ms `order_book` frames, including
/// multiple `bbo` updates within the same millisecond and clearing swept touch
/// levels; the next 50 ms `order_book` flush reconciles cleanly; and a `bbo`
/// gap falls back to `order_book` without unseeding.
#[test]
fn bbo_arbitrates_over_order_book_and_reconciles_on_50ms_flush() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    with_recorder_env(
        &runtime,
        "atlas_bbo_arbitration",
        &[4294967297],
        &[],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/atlas_market_event.avsc")).unwrap(),
            ));
            let mut app = App::from_config(config, schema).unwrap();
            app.subscriptions.insert(
                "b1".to_owned(),
                Subscription {
                    market_id: 4294967297,
                    stream: Stream::OrderBook,
                    seq: None,
                },
            );
            app.subscriptions.insert(
                "q1".to_owned(),
                Subscription {
                    market_id: 4294967297,
                    stream: Stream::Bbo,
                    seq: None,
                },
            );
            let t0_ns = now_ms * 1_000_000;

            // 1. Initial 50 ms order_book snapshot at now_ms.
            let snap = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.order_book","params":{{"subscriptionId":"b1","seq":1,"snapshot":true,"data":{{"updateId":"100","timestamp":{now_ms},"bids":[["70200","1.0"],["70190","2.0"]],"asks":[["70210","0.5"],["70220","3.0"]]}}}}}}"#
            );
            assert!(app.handle_text(&snap, t0_ns).unwrap().is_none());

            // 2. Two real-time bbo updates within the SAME millisecond (now_ms + 12):
            //    first reduces best ask size; second sweeps 70210 away and lifts ask to 70220.
            let bbo1 = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.bbo","params":{{"subscriptionId":"q1","seq":1,"snapshot":false,"data":{{"b":"70200","B":"1.0","a":"70210","A":"0.2","T":{}}}}}}}"#,
                now_ms + 12
            );
            let bbo2 = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.bbo","params":{{"subscriptionId":"q1","seq":2,"snapshot":false,"data":{{"b":"70200","B":"1.0","a":"70220","A":"2.5","T":{}}}}}}}"#,
                now_ms + 12
            );
            assert!(
                app.handle_text(&bbo1, t0_ns + 12_000_000)
                    .unwrap()
                    .is_none()
            );
            assert!(
                app.handle_text(&bbo2, t0_ns + 12_500_000)
                    .unwrap()
                    .is_none()
            );

            // 3. Next 50 ms order_book flush at now_ms + 50 confirms the sweep and adds deeper bid.
            let delta = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.order_book","params":{{"subscriptionId":"b1","seq":2,"snapshot":false,"data":{{"updateId":"140","prevUpdateId":"100","timestamp":{},"bids":[["70180","4.0"]],"asks":[["70210","0"],["70220","2.5"]]}}}}}}"#,
                now_ms + 50
            );
            assert!(
                app.handle_text(&delta, t0_ns + 50_000_000)
                    .unwrap()
                    .is_none()
            );

            // 4. Lost bbo frame (seq jumps 2 -> 4): drops bbo and falls back to order_book without unseeding.
            let bbo_gap = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.bbo","params":{{"subscriptionId":"q1","seq":4,"snapshot":false,"data":{{"b":"70200","B":"1.0","a":"70220","A":"2.5","T":{}}}}}}}"#,
                now_ms + 60
            );
            let lost = app.handle_text(&bbo_gap, t0_ns + 60_000_000).unwrap();
            assert_eq!(lost, Some(("q1".to_owned(), 4294967297, Stream::Bbo)));

            app.flush_live().unwrap();
            app.close_writers().unwrap();

            // Replay through MarketDataEngine and check the book at each step.
            let packets = replay_recent(&root.join("market_data"), "ATLAS.BTCUSDTP").unwrap();
            let instrument = monte_core::InstrumentId::from("ATLAS.BTCUSDTP");
            let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
                &[],
                vec![instrument.clone()],
                &monte_signals::SignalRegistry::new(),
            )
            .unwrap();

            // Packet 0: snapshot -> ask 70210 @ 0.5
            for u in packets[0].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert_eq!(
                engine.feeds[&instrument].sell_book().quantity_at(70210.0),
                0.5
            );

            // Packet 1: bbo1 (same ms) -> ask 70210 reduced to 0.2
            for u in packets[1].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert_eq!(
                engine.feeds[&instrument].sell_book().quantity_at(70210.0),
                0.2
            );

            // Packet 2: bbo2 (same ms!) -> ask 70210 cleared, best ask now 70220 @ 2.5
            for u in packets[2].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert_eq!(
                engine.feeds[&instrument].sell_book().quantity_at(70210.0),
                0.0
            );
            assert_eq!(
                engine.feeds[&instrument].sell_book().quantity_at(70220.0),
                2.5
            );

            // Remaining packets: 50 ms flush adds 70180 @ 4.0 and book stays valid after bbo gap.
            for packet in &packets[3..] {
                for u in packet.updates().iter().cloned() {
                    engine.on_update(u);
                }
            }
            assert!(engine.feeds[&instrument].is_valid());
            assert_eq!(
                engine.feeds[&instrument].buy_book().quantity_at(70180.0),
                4.0
            );
            assert_eq!(
                engine.feeds[&instrument].sell_book().quantity_at(70220.0),
                2.5
            );
        },
    );
}

/// Sequence-gated trade cleaning on ATLAS:
/// - A leading trade (`core_seq > book.updateId` and `trade_ts > book_ts`)
///   cleans the stale 50 ms book immediately.
/// - A book-first trade (`core_seq <= book.updateId`) is NOT double-subtracted.
/// - A trade arriving after a real-time `bbo` update (`bbo_ts >= trade_ts`)
///   is NOT double-subtracted even though `bbo` has no `updateId`.
#[test]
fn sequence_gated_trade_cleaning_cleans_leading_and_skips_book_first_and_bbo_first() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    with_recorder_env(
        &runtime,
        "atlas_seq_gated_trades",
        &[4294967297],
        &[],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/atlas_market_event.avsc")).unwrap(),
            ));
            let mut app = App::from_config(config, schema).unwrap();
            app.subscriptions.insert(
                "b1".to_owned(),
                Subscription {
                    market_id: 4294967297,
                    stream: Stream::OrderBook,
                    seq: None,
                },
            );
            app.subscriptions.insert(
                "t1".to_owned(),
                Subscription {
                    market_id: 4294967297,
                    stream: Stream::Trades,
                    seq: None,
                },
            );
            app.subscriptions.insert(
                "q1".to_owned(),
                Subscription {
                    market_id: 4294967297,
                    stream: Stream::Bbo,
                    seq: None,
                },
            );
            let t0_ns = now_ms * 1_000_000;

            // 1. Book snapshot at uid=100, ts=now_ms: ask 70300 @ 1.0, bid 70200 @ 2.0.
            let snap = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.order_book","params":{{"subscriptionId":"b1","seq":1,"snapshot":true,"data":{{"updateId":"100","timestamp":{now_ms},"bids":[["70200","2.0"]],"asks":[["70300","1.0"]]}}}}}}"#
            );
            app.handle_text(&snap, t0_ns + 80_000_000).unwrap();

            // 2. Leading trade: core:105:0 at now_ms+20 (uid 105 > 100, ts > now_ms) -> should subtract 0.3 from ask 70300 -> 0.7.
            let tr_lead = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.trades","params":{{"subscriptionId":"t1","seq":1,"snapshot":false,"data":[{{"price":"70300","size":"0.3","side":"buy","timestamp":{},"tradeId":"core:105:0"}}]}}}}"#,
                now_ms + 20
            );
            app.handle_text(&tr_lead, t0_ns + 105_000_000).unwrap();

            // 3. 50 ms book flush at uid=120, ts=now_ms+50 ALREADY reflects both trade 105 (-0.3) and trade 118 (-0.2) -> ask 70300 @ 0.5.
            let flush = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.order_book","params":{{"subscriptionId":"b1","seq":2,"snapshot":false,"data":{{"updateId":"120","prevUpdateId":"100","timestamp":{},"bids":[],"asks":[["70300","0.5"]]}}}}}}"#,
                now_ms + 50
            );
            app.handle_text(&flush, t0_ns + 130_000_000).unwrap();

            // 4. Book-first trade: core:118:0 at now_ms+47 arrives AFTER uid=120 -> must NOT double-subtract!
            let tr_late = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.trades","params":{{"subscriptionId":"t1","seq":2,"snapshot":false,"data":[{{"price":"70300","size":"0.2","side":"buy","timestamp":{},"tradeId":"core:118:0"}}]}}}}"#,
                now_ms + 47
            );
            app.handle_text(&tr_late, t0_ns + 134_000_000).unwrap();

            // 5. Real-time bbo at now_ms+70 ALREADY reflects a sell of 0.4 against bid 70200 (2.0 -> 1.6).
            let bbo = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.bbo","params":{{"subscriptionId":"q1","seq":1,"snapshot":false,"data":{{"b":"70200","B":"1.6","a":"70300","A":"0.5","T":{}}}}}}}"#,
                now_ms + 70
            );
            app.handle_text(&bbo, t0_ns + 151_000_000).unwrap();

            // 6. Trade core:130:0 at now_ms+70 arrives 5 ms after bbo (uid 130 > 120, but trade_ts <= bbo_ts) -> must NOT double-subtract!
            let tr_after_bbo = format!(
                r#"{{"jsonrpc":"2.0","method":"stream.trades","params":{{"subscriptionId":"t1","seq":3,"snapshot":false,"data":[{{"price":"70200","size":"0.4","side":"sell","timestamp":{},"tradeId":"core:130:0"}}]}}}}"#,
                now_ms + 70
            );
            app.handle_text(&tr_after_bbo, t0_ns + 156_000_000).unwrap();

            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let packets = replay_recent(&root.join("market_data"), "ATLAS.BTCUSDTP").unwrap();
            assert_eq!(packets.len(), 6, "{packets:?}");
            let instrument = monte_core::InstrumentId::from("ATLAS.BTCUSDTP");
            let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
                &[],
                vec![instrument.clone()],
                &monte_signals::SignalRegistry::new(),
            )
            .unwrap();

            // After snapshot: ask 70300 = 1.0
            for u in packets[0].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert!(
                (engine.feeds[&instrument].sell_book().quantity_at(70300.0) - 1.0).abs() < 1e-9
            );

            // After leading trade (105 > 100): ask 70300 cleaned to 0.7
            for u in packets[1].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert!(
                (engine.feeds[&instrument].sell_book().quantity_at(70300.0) - 0.7).abs() < 1e-9
            );

            // After 50 ms flush (uid=120): ask 70300 = 0.5
            for u in packets[2].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert!(
                (engine.feeds[&instrument].sell_book().quantity_at(70300.0) - 0.5).abs() < 1e-9
            );

            // After book-first trade (118 <= 120): ask 70300 STILL 0.5 (not 0.3!)
            for u in packets[3].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert!(
                (engine.feeds[&instrument].sell_book().quantity_at(70300.0) - 0.5).abs() < 1e-9
            );

            // After real-time bbo (T=now_ms+70): bid 70200 = 1.6
            for u in packets[4].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert!((engine.feeds[&instrument].buy_book().quantity_at(70200.0) - 1.6).abs() < 1e-9);

            // After trade arriving behind bbo (ts=now_ms+70 <= bbo_ts): bid 70200 STILL 1.6 (not 1.2!)
            for u in packets[5].updates().iter().cloned() {
                engine.on_update(u);
            }
            assert!((engine.feeds[&instrument].buy_book().quantity_at(70200.0) - 1.6).abs() < 1e-9);
        },
    );
}

/// Edge cases:
/// - `bbo` arriving before `order_book` snapshot seeds depth 1, and a slightly
///   older `order_book` snapshot preserves `bbo`'s fresher top-of-book and
///   fresher venue timestamp.
/// - `order_book` gap while `bbo` stays synced does NOT unseed the book; a
///   subsequent `bbo` gap then emits the empty unseed snapshot.
/// - `parse_bbo_side` ignores missing/empty/zero sides, `stream.bbo` routes
///   via `WsRoute` fallback, and `LiveBatcher` flushes between events with
///   distinct `(event_ts_ns, source_sequence)` in the same socket read.
#[test]
fn bbo_edge_cases_gap_fallback_and_same_read_live_batcher_isolation() {
    assert!(parse_bbo_side(None, Some("1.0")).unwrap().is_empty());
    assert!(parse_bbo_side(Some(""), Some("1.0")).unwrap().is_empty());
    assert!(parse_bbo_side(Some("70000"), Some("0")).unwrap().is_empty());
    assert_eq!(
        parse_bbo_side(Some("70000"), Some("1.5")).unwrap(),
        vec![Level {
            price: 70_000.0,
            size: 1.5
        }]
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    with_recorder_env(&runtime, "atlas_bbo_edges", &[4294967297], &[], |root| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/atlas_market_event.avsc")).unwrap(),
        ));
        let mut app = App::from_config(config, schema).unwrap();
        app.subscriptions.insert(
            "b1".to_owned(),
            Subscription {
                market_id: 4294967297,
                stream: Stream::OrderBook,
                seq: None,
            },
        );
        app.subscriptions.insert(
            "q1".to_owned(),
            Subscription {
                market_id: 4294967297,
                stream: Stream::Bbo,
                seq: None,
            },
        );
        app.subscriptions.insert(
            "t1".to_owned(),
            Subscription {
                market_id: 4294967297,
                stream: Stream::Trades,
                seq: None,
            },
        );
        let t0_ns = now_ms * 1_000_000;

        // 1. bbo arrives BEFORE order_book snapshot, via WsRoute fallback (reordered keys), at T = now_ms + 25.
        let bbo_first = format!(
            r#"{{"params":{{"subscriptionId":"q1","seq":"1","snapshot":true,"data":{{"b":"70205","B":"1.5","a":"70215","A":"0.8","T":{}}}}},"method":"stream.bbo","jsonrpc":"2.0"}}"#,
            now_ms + 25
        );
        assert!(
            app.handle_text(&bbo_first, t0_ns + 100_000_000)
                .unwrap()
                .is_none()
        );

        // 2. Older order_book snapshot (T = now_ms, uid=100) arrives in the SAME socket read (same received_ns!).
        //    LiveBatcher must flush before adding so bbo and order_book get separate sequences/envelopes.
        let book_snap = format!(
            r#"{{"jsonrpc":"2.0","method":"stream.order_book","params":{{"subscriptionId":"b1","seq":1,"snapshot":true,"data":{{"updateId":"100","timestamp":{now_ms},"bids":[["70200","1.0"],["70190","2.0"]],"asks":[["70210","0.5"],["70220","3.0"]]}}}}}}"#
        );
        assert!(
            app.handle_text(&book_snap, t0_ns + 100_000_000)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            app.markets[&4294967297].live.sequences_taken(),
            2,
            "distinct metadata in same read must open separate live envelopes"
        );

        // 3. order_book gaps while bbo is still synced -> removes deeper levels, keeps bbo live (no unseed).
        let book_gap = format!(
            r#"{{"jsonrpc":"2.0","method":"stream.order_book","params":{{"subscriptionId":"b1","seq":3,"snapshot":false,"data":{{"updateId":"150","prevUpdateId":"140","timestamp":{},"bids":[],"asks":[]}}}}}}"#,
            now_ms + 50
        );
        assert_eq!(
            app.handle_text(&book_gap, t0_ns + 150_000_000).unwrap(),
            Some(("b1".to_owned(), 4294967297, Stream::OrderBook))
        );

        // 4. bbo also gaps -> now neither depth is synced, emitting an empty unseed Snapshot.
        let bbo_gap = format!(
            r#"{{"jsonrpc":"2.0","method":"stream.bbo","params":{{"subscriptionId":"q1","seq":3,"snapshot":false,"data":{{"b":"70205","B":"1.5","a":"70215","A":"0.8","T":{}}}}}}}"#,
            now_ms + 60
        );
        assert_eq!(
            app.handle_text(&bbo_gap, t0_ns + 160_000_000).unwrap(),
            Some(("q1".to_owned(), 4294967297, Stream::Bbo))
        );

        app.flush_live().unwrap();
        app.close_writers().unwrap();

        let packets = replay_recent(&root.join("market_data"), "ATLAS.BTCUSDTP").unwrap();
        let instrument = monte_core::InstrumentId::from("ATLAS.BTCUSDTP");
        let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
            &[],
            vec![instrument.clone()],
            &monte_signals::SignalRegistry::new(),
        )
        .unwrap();

        // Packet 0 holds bbo_first + book_snap (same received_ns): merged snapshot keeps bbo's fresher
        // touch (70205 / 70215) AND stamps venue_timestamp_ns with max(book_ts, bbo_ts) = now_ms + 25.
        let snap_update = packets[0].updates().last().unwrap();
        assert_eq!(
            snap_update.header.venue_timestamp_ns,
            Some(((now_ms + 25) * 1_000_000) as u64)
        );
        for u in packets[0].updates().iter().cloned() {
            engine.on_update(u);
        }
        assert!(engine.feeds[&instrument].is_valid());
        assert_eq!(
            engine.feeds[&instrument].buy_book().quantity_at(70205.0),
            1.5
        );
        assert_eq!(
            engine.feeds[&instrument].sell_book().quantity_at(70215.0),
            0.8
        );

        // Packet 1 (order_book gap): deeper levels removed, bbo still valid.
        for u in packets[1].updates().iter().cloned() {
            engine.on_update(u);
        }
        assert!(engine.feeds[&instrument].is_valid());
        assert_eq!(
            engine.feeds[&instrument].buy_book().quantity_at(70190.0),
            0.0
        );
        assert_eq!(
            engine.feeds[&instrument].buy_book().quantity_at(70205.0),
            1.5
        );

        // Packet 2 (bbo gap): empty Snapshot unseeds the feed.
        for u in packets[2].updates().iter().cloned() {
            engine.on_update(u);
        }
        assert!(!engine.feeds[&instrument].is_valid());
    });
}
