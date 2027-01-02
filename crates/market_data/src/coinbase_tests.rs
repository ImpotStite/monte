use super::*;
use crate::test_env::{
    replay_recent, scripted_socket, segment_definition, segment_files, segment_rows, serve_json,
};
use std::path::Path;

/// A products API serving trimmed live `/products`.
async fn fake_products() -> String {
    serve_json(|target, _| {
        let product = |id: &str, base: &str, price: &str, size: &str| {
            json!({
                "id": id, "base_currency": base, "quote_currency": "USD",
                "quote_increment": price, "base_increment": size,
                "display_name": id, "status": "online", "trading_disabled": false
            })
        };
        if target != "/products" {
            return (404, json!({"message": "NotFound"}));
        }
        (
            200,
            json!([
                product("MON-USD", "MON", "0.000001", "1"),
                product("BTC-USD", "BTC", "0.01", "0.00000001"),
                product("AAVE-USD", "AAVE", "0.01", "0.001"),
            ]),
        )
    })
    .await
}

/// A level2 snapshot of `product_id`, timestamped now.
fn snapshot(product_id: &str) -> JsonValue {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    json!({
        "channel": "l2_data",
        "timestamp": now,
        "sequence_num": 1,
        "events": [{
            "type": "snapshot",
            "product_id": product_id,
            "updates": [
                {"side": "bid", "event_time": now, "price_level": "101.5", "new_quantity": "2.25"},
                {"side": "offer", "event_time": now, "price_level": "101.75", "new_quantity": "1.5"}
            ]
        }]
    })
}

/// Run `body` over a scratch root with the fake products API and
/// `product_ids` as the recorded instruments.
pub(super) fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    product_ids: &[&str],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let rest_url = runtime.block_on(fake_products());
    let entries: Vec<JsonValue> = product_ids
        .iter()
        .map(|id| json!({"product_id": id}))
        .collect();
    let mut all_vars = vec![
        ("COINBASE_REST_URL", Some(rest_url.as_str())),
        ("COINBASE_WS_URL", None),
        ("COINBASE_EXCHANGE_WS_URL", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

/// Record `product_id` from a socket that sends one snapshot of it and
/// closes; returns the archive root's `market_data`.
fn record_one_snapshot(runtime: &tokio::runtime::Runtime, root: &Path) {
    let result = runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(20), run_from_env()).await });
    let error = result
        .expect("the recorder ends")
        .expect_err("the venue closed");
    assert!(
        error.to_string().contains("closed by the venue"),
        "{error:#}"
    );
    assert!(root.join("market_data").exists());
}

/// The host lists only the product ID; the recorder names the market by the
/// checked-in rule and writes the definition it looked up into the segment.
/// A product no sidecar names replays by that name.
#[test]
fn a_recording_carries_the_definition_it_looked_up_and_replays_by_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Two subscribes on Advanced Trade: level2, heartbeats (no market_trades).
    let l2_socket = runtime.block_on(scripted_socket(2, vec![snapshot("AAVE-USD")]));
    // One subscribe on Exchange: matches + heartbeat.
    let exchange_socket = runtime.block_on(scripted_socket(1, vec![]));
    with_recorder_env(
        &runtime,
        "coinbase_definition",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_socket.url.as_str())),
            (
                "COINBASE_EXCHANGE_WS_URL",
                Some(exchange_socket.url.as_str()),
            ),
        ],
        |root| {
            record_one_snapshot(&runtime, root);
            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            let rows = segment_rows(&files[0]);
            assert_eq!(definition.instrument, "COINBASE.AAVEUSD");
            assert_eq!(definition.product_id, "AAVE-USD");
            assert_eq!(definition.base_increment, "0.001");
            assert_eq!(rows, 1, "the one snapshot");

            let packets = replay_recent(&root.join("market_data"), "COINBASE.AAVEUSD").unwrap();
            assert_eq!(packets.len(), 1, "the one snapshot");
            let error = replay_recent(&root.join("market_data"), "COINBASE.NOPEUSD").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Coinbase market recorded under"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_product_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_unlisted",
        &["MON-USD", "NOPE-USD"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(
                format!("{error:#}").contains("Coinbase lists no product NOPE-USD"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn the_recorded_instruments_file_lists_products_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_twice",
        &["MON-USD", "MON-USD"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
        },
    );
    // An instrument ID is not a product entry.
    with_recorder_env(&runtime, "coinbase_ids", &["MON-USD"], &[], |root| {
        crate::test_env::write_recorded_instruments(root, &["COINBASE.MONUSD"]);
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_reload",
        &["MON-USD", "BTC-USD"],
        &[],
        |_| {
            let (config, _) = crate::test_env::startup_and_reload(
                || runtime.block_on(Config::from_env()),
                |config| &config.data_dir,
            );
            let symbols: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.symbol.as_str())
                .collect();
            assert_eq!(symbols, ["MONUSD", "BTCUSD"]);
        },
    );
}

fn sample_events() -> Vec<CoinbaseEvent> {
    vec![
        CoinbaseEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            product_id: "MON-USD".to_string(),
            source_sequence: Some(42),
            payload: CoinbasePayload::Snapshot {
                bids: crate::test_env::sample_levels(),
                asks: crate::test_env::sample_levels(),
            },
        },
        CoinbaseEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            product_id: "MON-USD".to_string(),
            source_sequence: Some(42),
            payload: CoinbasePayload::L2Update {
                changes: crate::test_env::sample_level_changes(),
            },
        },
        CoinbaseEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            product_id: "MON-USD".to_string(),
            source_sequence: Some(42),
            payload: CoinbasePayload::Trade {
                side: Side::Sell,
                price: 100.5,
                size: 1.5,
                trade_id: "t1".to_string(),
                extra: CoinbaseTradeExtra {
                    taker_order_id: Some("3b8085b7-11e9-4c89-bb08-014d60c44700".to_string()),
                    maker_order_id: Some("4656216c-0d32-49eb-8e2f-38a6342fa01b".to_string()),
                },
            },
        },
        CoinbaseEvent {
            timestamp_ns: 1_001,
            received_timestamp_ns: 2_001,
            product_id: "MON-USD".to_string(),
            source_sequence: Some(43),
            payload: CoinbasePayload::Trade {
                side: Side::Buy,
                price: 100.25,
                size: 0.5,
                trade_id: "t2".to_string(),
                extra: CoinbaseTradeExtra {
                    taker_order_id: None,
                    maker_order_id: None,
                },
            },
        },
    ]
}

#[test]
fn recorded_events_match_the_schema() {
    crate::test_env::assert_event_schema(
        include_str!("../schemas/coinbase_market_event.avsc"),
        sample_events(),
        CoinbaseEvent::to_avro,
    );
}

/// Book snapshots and updates older than `min_event_timestamp_ns` must not be
/// dropped, while stale trades older than the lookback are still filtered.
#[test]
fn book_messages_older_than_lookback_are_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_time = (chrono::Utc::now() - chrono::Duration::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let old_update_time = (chrono::Utc::now() - chrono::Duration::hours(1)
        + chrono::Duration::milliseconds(100))
    .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let old_snapshot = json!({
        "channel": "l2_data",
        "timestamp": old_time,
        "sequence_num": 1,
        "events": [{
            "type": "snapshot",
            "product_id": "AAVE-USD",
            "updates": [
                {"side": "bid", "event_time": old_time, "price_level": "101.5", "new_quantity": "2.25"},
                {"side": "offer", "event_time": old_time, "price_level": "101.75", "new_quantity": "1.5"}
            ]
        }]
    });
    let old_update = json!({
        "channel": "l2_data",
        "timestamp": old_update_time,
        "sequence_num": 2,
        "events": [{
            "type": "update",
            "product_id": "AAVE-USD",
            "updates": [
                {"side": "bid", "event_time": old_update_time, "price_level": "101.5", "new_quantity": "3.0"}
            ]
        }]
    });
    let stale_trade = json!({
        "type": "match",
        "trade_id": 1,
        "maker_order_id": "11111111-1111-1111-1111-111111111111",
        "taker_order_id": "22222222-2222-2222-2222-222222222222",
        "side": "buy",
        "size": "0.5",
        "price": "101.6",
        "product_id": "AAVE-USD",
        "sequence": 3,
        "time": old_time
    });
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let l2_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for _ in 0..2 {
                let _ = ws.next().await;
            }
            ws.send(Message::Text(old_snapshot.to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(old_update.to_string().into()))
                .await
                .unwrap();
            let _ = done_rx.await;
            let _ = ws.send(Message::Close(None)).await;
        });
        url
    });
    let now_time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let fresh_trade = json!({
        "type": "match",
        "trade_id": 2,
        "maker_order_id": "33333333-3333-3333-3333-333333333333",
        "taker_order_id": "44444444-4444-4444-4444-444444444444",
        "side": "sell",
        "size": "0.25",
        "price": "101.7",
        "product_id": "AAVE-USD",
        "sequence": 4,
        "time": now_time
    });
    let exchange_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws.next().await;
            ws.send(Message::Text(stale_trade.to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(fresh_trade.to_string().into()))
                .await
                .unwrap();
            ping_barrier(&mut ws).await;
            let _ = done_tx.send(());
        });
        url
    });
    with_recorder_env(
        &runtime,
        "coinbase_lookback",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_url.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange_url.as_str())),
        ],
        |root| {
            record_one_snapshot(&runtime, root);
            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            let mut event_types = crate::test_env::segment_event_types(&files[0]);
            event_types.sort();
            assert_eq!(
                event_types,
                vec![
                    "L2Update".to_string(),
                    "Snapshot".to_string(),
                    "Trade".to_string(),
                ],
                "book snapshot and update must be kept even when older than the lookback, while only stale trade is dropped"
            );
            let trades = read_trade_rows(&files[0], None);
            assert_eq!(trades.len(), 1);
            assert_eq!(trades[0].trade_id, "2");
        },
    );
}

/// Synchronize a mock WebSocket server with the recorder: `drain_ready_frames`
/// processes frames in FIFO order and answers `Ping` with `Pong`, so receiving
/// `Pong` proves every preceding frame has been handled.
async fn ping_barrier<S>(ws: &mut S)
where
    S: Sink<Message, Error = WsError>
        + futures_util::Stream<Item = std::result::Result<Message, WsError>>
        + Unpin,
{
    ws.send(Message::Ping(b"sync".to_vec().into()))
        .await
        .unwrap();
    while let Some(frame) = ws.next().await {
        if matches!(frame.unwrap(), Message::Pong(_)) {
            return;
        }
    }
    panic!("websocket closed before Pong barrier");
}

#[derive(Debug, PartialEq)]
struct DecodedTradeRow {
    side: String,
    price: f64,
    size: f64,
    trade_id: String,
    taker_order_id: Option<String>,
    maker_order_id: Option<String>,
    source_sequence: Option<i64>,
}

fn read_trade_rows(path: &Path, reader_schema: Option<&Schema>) -> Vec<DecodedTradeRow> {
    let file = std::fs::File::open(path).unwrap();
    let reader = match reader_schema {
        Some(schema) => apache_avro::Reader::with_schema(schema, file).unwrap(),
        None => apache_avro::Reader::new(file).unwrap(),
    };
    let mut trades = Vec::new();
    for row in reader {
        let Value::Record(fields) = row.unwrap() else {
            panic!("expected record");
        };
        let mut source_sequence = None;
        let mut payload = None;
        for (name, value) in fields {
            match name.as_str() {
                "sourceSequence" => {
                    source_sequence = match value {
                        Value::Union(_, inner) => match *inner {
                            Value::Null => None,
                            Value::Long(seq) => Some(seq),
                            other => panic!("unexpected sourceSequence {other:?}"),
                        },
                        other => panic!("unexpected sourceSequence union {other:?}"),
                    };
                }
                "payload" => payload = Some(value),
                _ => {}
            }
        }
        let Value::Union(2, inner) = payload.unwrap() else {
            continue;
        };
        let Value::Record(tfields) = *inner else {
            panic!("expected TradePayload record");
        };
        let mut side = None;
        let mut price = None;
        let mut size = None;
        let mut trade_id = None;
        let mut taker_order_id = None;
        let mut maker_order_id = None;
        for (name, value) in tfields {
            match name.as_str() {
                "side" => {
                    let Value::Enum(_, label) = value else {
                        panic!("expected TradeSide enum");
                    };
                    side = Some(label);
                }
                "price" => {
                    let Value::Double(v) = value else {
                        panic!("expected double price");
                    };
                    price = Some(v);
                }
                "size" => {
                    let Value::Double(v) = value else {
                        panic!("expected double size");
                    };
                    size = Some(v);
                }
                "tradeId" => {
                    let Value::String(s) = value else {
                        panic!("expected string tradeId");
                    };
                    trade_id = Some(s);
                }
                "takerOrderId" => {
                    taker_order_id = match value {
                        Value::Union(_, inner) => match *inner {
                            Value::Null => None,
                            Value::String(s) => Some(s),
                            other => panic!("unexpected takerOrderId {other:?}"),
                        },
                        other => panic!("unexpected takerOrderId union {other:?}"),
                    };
                }
                "makerOrderId" => {
                    maker_order_id = match value {
                        Value::Union(_, inner) => match *inner {
                            Value::Null => None,
                            Value::String(s) => Some(s),
                            other => panic!("unexpected makerOrderId {other:?}"),
                        },
                        other => panic!("unexpected makerOrderId union {other:?}"),
                    };
                }
                _ => {}
            }
        }
        trades.push(DecodedTradeRow {
            side: side.unwrap(),
            price: price.unwrap(),
            size: size.unwrap(),
            trade_id: trade_id.unwrap(),
            taker_order_id,
            maker_order_id,
            source_sequence,
        });
    }
    trades
}

/// Exchange `matches` populates `takerOrderId` and `makerOrderId` (including
/// linking multiple fills from one aggressive taker order), handles missing
/// order IDs as `null`, skips `last_match`, and never subscribes to
/// `market_trades` on Advanced Trade.
#[test]
fn exchange_matches_record_order_ids_and_skip_last_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let (l2_subs_tx, l2_subs_rx) = tokio::sync::oneshot::channel::<Vec<JsonValue>>();
    let (ex_subs_tx, ex_subs_rx) = tokio::sync::oneshot::channel::<JsonValue>();

    let l2_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut subs = Vec::new();
            for _ in 0..2 {
                let Message::Text(text) = ws.next().await.unwrap().unwrap() else {
                    panic!("expected text subscribe");
                };
                subs.push(serde_json::from_str(&text).unwrap());
            }
            let _ = l2_subs_tx.send(subs);
            ws.send(Message::Text(snapshot("AAVE-USD").to_string().into()))
                .await
                .unwrap();
            let _ = done_rx.await;
            let _ = ws.send(Message::Close(None)).await;
        });
        url
    });

    let exchange_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let Message::Text(text) = ws.next().await.unwrap().unwrap() else {
                panic!("expected text subscribe");
            };
            let _ = ex_subs_tx.send(serde_json::from_str(&text).unwrap());
            let frames = vec![
                json!({"type": "subscriptions", "channels": [{"name": "matches", "product_ids": ["AAVE-USD"]}]}),
                json!({"type": "heartbeat", "last_trade_id": 100, "product_id": "AAVE-USD", "sequence": 10, "time": now}),
                // Must be skipped (pre-subscribe snapshot).
                json!({
                    "type": "last_match",
                    "trade_id": 100,
                    "maker_order_id": "old-maker",
                    "taker_order_id": "old-taker",
                    "side": "buy",
                    "size": "1.0",
                    "price": "101.5",
                    "product_id": "AAVE-USD",
                    "sequence": 10,
                    "time": now
                }),
                // Two fills from one aggressive buy sweeping resting sells.
                json!({
                    "type": "match",
                    "trade_id": 101,
                    "maker_order_id": "maker-1",
                    "taker_order_id": "taker-sweep",
                    "side": "sell",
                    "size": "0.75",
                    "price": "101.75",
                    "product_id": "AAVE-USD",
                    "sequence": 11,
                    "time": now
                }),
                json!({
                    "type": "match",
                    "trade_id": 102,
                    "maker_order_id": "maker-2",
                    "taker_order_id": "taker-sweep",
                    "side": "sell",
                    "size": "1.25",
                    "price": "101.80",
                    "product_id": "AAVE-USD",
                    "sequence": 12,
                    "time": now
                }),
                // Missing order IDs should serialize as Avro null.
                json!({
                    "type": "match",
                    "trade_id": 103,
                    "side": "buy",
                    "size": "0.5",
                    "price": "101.50",
                    "product_id": "AAVE-USD",
                    "sequence": 13,
                    "time": now
                }),
            ];
            for frame in frames {
                ws.send(Message::Text(frame.to_string().into()))
                    .await
                    .unwrap();
            }
            ping_barrier(&mut ws).await;
            let _ = done_tx.send(());
        });
        url
    });

    with_recorder_env(
        &runtime,
        "coinbase_exchange_matches",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_url.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange_url.as_str())),
        ],
        |root| {
            record_one_snapshot(&runtime, root);
            let l2_subs = l2_subs_rx.blocking_recv().unwrap();
            let channels: Vec<&str> = l2_subs
                .iter()
                .map(|sub| sub["channel"].as_str().unwrap())
                .collect();
            assert_eq!(channels, vec!["level2", "heartbeats"]);

            let ex_sub = ex_subs_rx.blocking_recv().unwrap();
            assert_eq!(ex_sub["type"], "subscribe");
            assert_eq!(ex_sub["product_ids"], json!(["AAVE-USD"]));
            assert_eq!(ex_sub["channels"], json!(["matches", "heartbeat"]));

            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            let trades = read_trade_rows(&files[0], None);
            assert_eq!(
                trades,
                vec![
                    DecodedTradeRow {
                        side: "Sell".to_string(),
                        price: 101.75,
                        size: 0.75,
                        trade_id: "101".to_string(),
                        taker_order_id: Some("taker-sweep".to_string()),
                        maker_order_id: Some("maker-1".to_string()),
                        source_sequence: Some(11),
                    },
                    DecodedTradeRow {
                        side: "Sell".to_string(),
                        price: 101.80,
                        size: 1.25,
                        trade_id: "102".to_string(),
                        taker_order_id: Some("taker-sweep".to_string()),
                        maker_order_id: Some("maker-2".to_string()),
                        source_sequence: Some(12),
                    },
                    DecodedTradeRow {
                        side: "Buy".to_string(),
                        price: 101.50,
                        size: 0.5,
                        trade_id: "103".to_string(),
                        taker_order_id: None,
                        maker_order_id: None,
                        source_sequence: Some(13),
                    },
                ]
            );

            // Replay decodes the new schema and inverts maker side to aggressor side.
            let packets = replay_recent(&root.join("market_data"), "COINBASE.AAVEUSD").unwrap();
            let replayed_trades: Vec<(Side, f64, f64)> = packets
                .iter()
                .flat_map(|packet| packet.updates())
                .filter_map(|update| update.as_trade_update().map(|t| (t.side, t.price, t.size)))
                .collect();
            assert_eq!(
                replayed_trades,
                vec![
                    (Side::Buy, 101.75, 0.75),
                    (Side::Buy, 101.80, 1.25),
                    (Side::Sell, 101.50, 0.5),
                ]
            );
        },
    );
}

/// If the Exchange matches socket disconnects, the recorder reconnects in place
/// without tearing down the Advanced Trade L2 book connection.
#[test]
fn exchange_websocket_reconnects_in_place_without_restarting_l2() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();

    let l2_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for _ in 0..2 {
                let _ = ws.next().await;
            }
            ws.send(Message::Text(snapshot("AAVE-USD").to_string().into()))
                .await
                .unwrap();
            let _ = done_rx.await;
            let _ = ws.send(Message::Close(None)).await;
        });
        url
    });

    let exchange_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            // First Exchange connection: send match 1, then drop the socket.
            let (stream1, _) = listener.accept().await.unwrap();
            let mut ws1 = tokio_tungstenite::accept_async(stream1).await.unwrap();
            let _ = ws1.next().await;
            ws1.send(Message::Text(
                json!({
                    "type": "match",
                    "trade_id": 201,
                    "maker_order_id": "m1",
                    "taker_order_id": "t1",
                    "side": "sell",
                    "size": "1.0",
                    "price": "101.75",
                    "product_id": "AAVE-USD",
                    "sequence": 21,
                    "time": now
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            let _ = ws1.send(Message::Close(None)).await;
            drop(ws1);

            // Second Exchange connection after reconnect: send match 2.
            let (stream2, _) = listener.accept().await.unwrap();
            let mut ws2 = tokio_tungstenite::accept_async(stream2).await.unwrap();
            let _ = ws2.next().await;
            ws2.send(Message::Text(
                json!({
                    "type": "match",
                    "trade_id": 202,
                    "maker_order_id": "m2",
                    "taker_order_id": "t2",
                    "side": "buy",
                    "size": "2.0",
                    "price": "101.50",
                    "product_id": "AAVE-USD",
                    "sequence": 22,
                    "time": now
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            ping_barrier(&mut ws2).await;
            let _ = done_tx.send(());
        });
        url
    });

    with_recorder_env(
        &runtime,
        "coinbase_exchange_reconnect",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_url.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange_url.as_str())),
        ],
        |root| {
            record_one_snapshot(&runtime, root);
            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            let trades = read_trade_rows(&files[0], None);
            let ids: Vec<(&str, Option<&str>, Option<&str>)> = trades
                .iter()
                .map(|t| {
                    (
                        t.trade_id.as_str(),
                        t.taker_order_id.as_deref(),
                        t.maker_order_id.as_deref(),
                    )
                })
                .collect();
            assert_eq!(
                ids,
                vec![
                    ("201", Some("t1"), Some("m1")),
                    ("202", Some("t2"), Some("m2")),
                ]
            );
        },
    );
}

/// Losing the book connection replaces it in process: the archive and the live
/// stream both get an empty book, and the segment stays whole. Meanwhile the
/// Exchange connection is still read, and replaced if lost too: its trades are
/// published before the book is back, and leave the feed invalid.
#[test]
fn a_lost_book_connection_reconnects_in_process_and_keeps_the_trades() {
    use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
    use crate::test_env::{
        assert_live_replay_equivalence, captured_envelopes, capturing_nats, decoded_envelopes,
        parity_signals, reconnect_books, run_until_done,
    };
    use tokio::sync::oneshot::channel;
    let (nats_url, payloads) = capturing_nats();
    let published = payloads.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (seeded_tx, seeded_rx) = channel::<()>();
    let (first_trade_tx, first_trade_rx) = channel::<()>();
    let (gap_trades_tx, gap_trades_rx) = channel::<()>();

    let l2_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let accept = async || {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                let subscribe = ws.next().await.unwrap().unwrap().into_text().unwrap();
                assert!(subscribe.contains("level2") && subscribe.contains("AAVE-USD"));
                assert!(ws.next().await.unwrap().unwrap().is_text());
                ws
            };
            let mut ws = accept().await;
            let first = snapshot("AAVE-USD").to_string();
            ws.send(Message::Text(first.into())).await.unwrap();
            ping_barrier(&mut ws).await;
            seeded_tx.send(()).unwrap();
            first_trade_rx.await.unwrap();
            drop(ws);

            // No handshake is answered until the gap's trades were read.
            gap_trades_rx.await.unwrap();
            let mut ws = accept().await;
            let second = snapshot("AAVE-USD").to_string().replace("101.5", "100.5");
            ws.send(Message::Text(second.into())).await.unwrap();
            ping_barrier(&mut ws).await;
            // Every later connection is refused.
        });
        url
    });
    let exchange_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let accept = async || {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                ws.next().await.unwrap().unwrap();
                ws
            };
            let mut ws = accept().await;
            let trade = |id: u64| {
                let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
                let trade = json!({
                    "type": "match", "trade_id": id, "maker_order_id": "m", "taker_order_id": "t",
                    "side": "sell", "size": "1.0", "price": "101.75", "product_id": "AAVE-USD",
                    "sequence": id, "time": now
                });
                Message::Text(trade.to_string().into())
            };
            seeded_rx.await.unwrap();
            ws.send(trade(301)).await.unwrap();
            ping_barrier(&mut ws).await;
            first_trade_tx.send(()).unwrap();
            // The snapshot, the trade, then the empty snapshot of the loss.
            while decoded_envelopes(&published).len() < 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            ws.send(trade(302)).await.unwrap();
            ping_barrier(&mut ws).await;
            drop(ws);
            let mut ws = accept().await;
            ws.send(trade(303)).await.unwrap();
            ping_barrier(&mut ws).await;
            gap_trades_tx.send(()).unwrap();
            while let Some(Ok(_)) = ws.next().await {}
        });
        url
    });

    with_recorder_env(
        &runtime,
        "coinbase_reconnect",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_url.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange_url.as_str())),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
            (RECONNECT_LIMIT_ENV, Some("2")),
        ],
        |root| {
            let before = now_timestamp_ns().unwrap() as u64;
            let error = run_until_done(&runtime, run_from_env).expect_err("gave up");
            assert_eq!(
                error.to_string(),
                "gave up after 2 reconnects in a row",
                "{error:#}"
            );
            let events = root.join("market_data/coinbase/events/AAVE-USD");
            let rows = reconnect_books(&events);
            assert_eq!(
                rows,
                [
                    "Snapshot [101.5]",
                    "Trade []",
                    "Snapshot []",
                    "Trade []",
                    "Trade []",
                    "Snapshot [100.5]",
                    "Snapshot []"
                ]
            );
            let trades = read_trade_rows(&segment_files(&events)[0], None);
            let ids: Vec<&str> = trades.iter().map(|trade| trade.trade_id.as_str()).collect();
            assert_eq!(ids, ["301", "302", "303"]);

            let name = "COINBASE.AAVEUSD";
            let instrument = monte_core::InstrumentId::from(name);
            let live = captured_envelopes(&payloads, name, rows.len());
            let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
                &parity_signals(name),
                [instrument.clone()],
                &monte_signals::SignalRegistry::with_builtins(),
            )
            .unwrap();
            let valid: Vec<bool> = captured_envelopes(&payloads, name, rows.len())
                .into_iter()
                .map(|envelope| {
                    engine.on_packet(envelope.packet.unwrap());
                    engine.feed_is_valid(&instrument)
                })
                .collect();
            assert_eq!(valid, [true, true, false, false, false, true, false]);
            let replay =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap()
                    .load_packets(&instrument, before, before + 60_000_000_000)
                    .unwrap();
            assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
        },
    );
}

/// Book messages past the healthy threshold start the retry count over;
/// heartbeats and acknowledgements do not.
#[test]
fn only_book_messages_make_the_book_connection_healthy() {
    use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
    use crate::test_env::{
        Hangup, Pace, assert_idle_unhealthy, frames, reconnecting_socket, run_until_done,
        silent_socket,
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let exchange = runtime.block_on(silent_socket());
    let record = |url: &str| {
        let mut ended = None;
        let vars = [
            ("COINBASE_WS_URL", Some(url)),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange.url.as_str())),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ];
        with_recorder_env(&runtime, "coinbase_health", &["AAVE-USD"], &vars, |_| {
            ended = Some(run_until_done(&runtime, run_from_env));
        });
        ended.unwrap()
    };
    let controls = vec![frames([
        json!({"channel": "heartbeats", "events": []}),
        json!({"channel": "subscriptions", "events": []}),
        json!({"channel": "l2_data", "events": []}),
    ])];
    let lost = "Coinbase websocket closed by the venue";
    assert_idle_unhealthy(&runtime, (2, Hangup::Away, lost), controls, record);

    let scripts = vec![(frames([snapshot("AAVE-USD")]), Hangup::Away); 3];
    let socket = runtime.block_on(reconnecting_socket(2, Pace::Idle, scripts));
    let error = record(&socket.url).expect_err("gave up");
    assert_eq!(
        error.to_string(),
        "gave up after 1 reconnects in a row",
        "{error:#}"
    );
    assert_eq!(
        socket.connections.load(std::sync::atomic::Ordering::SeqCst),
        3
    );
}

/// Hot-adding a market subscribes to `level2` on Advanced Trade and `matches` +
/// `heartbeat` on Exchange without subscribing to `market_trades`.
#[test]
fn refresh_config_subscribes_new_markets_on_both_websockets() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_hot_reload",
        &["AAVE-USD"],
        &[],
        |_root| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc")).unwrap(),
            ));
            let initial_config = runtime.block_on(Config::from_env()).unwrap();
            let mut app = App::new(initial_config.clone(), schema).unwrap();

            let (l2_server_rx, l2_ws_url) = runtime.block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("ws://{}", listener.local_addr().unwrap());
                let (tx, rx) = tokio::sync::oneshot::channel::<JsonValue>();
                tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    let Message::Text(text) = ws.next().await.unwrap().unwrap() else {
                        panic!("expected text");
                    };
                    let _ = tx.send(serde_json::from_str(&text).unwrap());
                });
                (rx, url)
            });

            let (ex_server_rx, ex_ws_url) = runtime.block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("ws://{}", listener.local_addr().unwrap());
                let (tx, rx) = std::sync::mpsc::channel::<JsonValue>();
                tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while let Some(Ok(Message::Text(text))) = ws.next().await {
                        let _ = tx.send(serde_json::from_str(&text).unwrap());
                    }
                });
                (rx, url)
            });

            let (mut l2_ws, _) = runtime.block_on(connect_websocket(&l2_ws_url)).unwrap();
            let (ex_ws, ex_clock) = runtime.block_on(connect_websocket(&ex_ws_url)).unwrap();
            let mut exchange = ExchangeState::Connected(ExchangeConnection::new(
                ex_ws,
                ex_clock,
                EXCHANGE_RECONNECT_INITIAL_DELAY,
            ));

            let mut updated_config = initial_config;
            let btc_def = MarketDefinition {
                schema_version: 1,
                instrument: "COINBASE.BTCUSD".to_string(),
                product_id: "BTC-USD".to_string(),
                kind: "spot".to_string(),
                base: "BTC".to_string(),
                quote: "USD".to_string(),
                quote_increment: "0.01".to_string(),
                base_increment: "0.00000001".to_string(),
                base_min_size: None,
                quote_min_size: None,
            };
            updated_config
                .markets
                .push(MarketConfig::new(btc_def).unwrap());

            runtime
                .block_on(app.refresh_config(&mut l2_ws, &mut exchange, updated_config.clone()))
                .unwrap();

            let l2_sub = l2_server_rx.blocking_recv().unwrap();
            assert_eq!(l2_sub["channel"], "level2");
            assert_eq!(l2_sub["product_ids"], json!(["BTC-USD"]));

            let subscribed = || {
                let sub = ex_server_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(sub["channels"], json!(["matches", "heartbeat"]));
                sub["product_ids"].clone()
            };
            assert_eq!(subscribed(), json!(["BTC-USD"]));
            assert!(app.markets.contains_key("BTC-USD"));

            // The trade connection outlives a lost book connection, so it must
            // be subscribed even when the book subscribe fails.
            runtime.block_on(l2_ws.close(None)).unwrap();
            updated_config.markets[0].product_id = "ETH-USD".to_string();
            runtime
                .block_on(app.refresh_config(&mut l2_ws, &mut exchange, updated_config))
                .unwrap_err();
            assert_eq!(subscribed(), json!(["ETH-USD"]));
            assert!(app.markets.contains_key("ETH-USD"));

            app.close_writers().unwrap();
        },
    );
}

/// Old Coinbase Avro segments written before `takerOrderId` and `makerOrderId`
/// existed must decode cleanly both with the new reader schema (defaulting both
/// fields to `null`) and through historical replay.
#[test]
fn old_segments_without_order_ids_decode_backwards_compatibly() {
    let old_schema_str = r#"{
      "type": "record",
      "name": "MarketEvent",
      "namespace": "io.coinbase.marketdata.v1",
      "fields": [
        {"name": "eventType", "type": {"type": "enum", "name": "EventType", "symbols": ["Reserved0", "Snapshot", "L2Update", "Trade"]}},
        {"name": "sequenceNumber", "type": "long"},
        {"name": "sourceSequence", "type": ["null", "long"], "default": null},
        {"name": "timestampNs", "type": "long"},
        {"name": "receivedTimestampNs", "type": "long"},
        {"name": "productId", "type": "string"},
        {
          "name": "payload",
          "type": [
            {
              "type": "record",
              "name": "SnapshotPayload",
              "fields": [
                {"name": "bids", "type": {"type": "array", "items": {"type": "record", "name": "SnapshotBidLevel", "fields": [{"name": "price", "type": "double"}, {"name": "size", "type": "double"}]}}},
                {"name": "asks", "type": {"type": "array", "items": {"type": "record", "name": "SnapshotAskLevel", "fields": [{"name": "price", "type": "double"}, {"name": "size", "type": "double"}]}}}
              ]
            },
            {
              "type": "record",
              "name": "L2UpdatePayload",
              "fields": [
                {"name": "changes", "type": {"type": "array", "items": {"type": "record", "name": "LevelChange", "fields": [{"name": "side", "type": {"type": "enum", "name": "BookSide", "symbols": ["Reserved0", "Buy", "Sell"]}}, {"name": "price", "type": "double"}, {"name": "size", "type": "double"}]}}}
              ]
            },
            {
              "type": "record",
              "name": "TradePayload",
              "fields": [
                {"name": "side", "type": {"type": "enum", "name": "TradeSide", "symbols": ["Reserved0", "Buy", "Sell"]}},
                {"name": "price", "type": "double"},
                {"name": "size", "type": "double"},
                {"name": "tradeId", "type": "string"}
              ]
            }
          ]
        }
      ]
    }"#;

    let old_schema = Schema::parse_str(old_schema_str).unwrap();
    let new_schema =
        Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc")).unwrap();

    let root = std::env::temp_dir().join(format!(
        "coinbase_compat_{}_{}",
        std::process::id(),
        now_timestamp_ns().unwrap()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let now_ns = now_timestamp_ns().unwrap();
    let day = chrono::Utc::now().format("%Y/%m/%d").to_string();
    let seg_dir = root.join("coinbase/events/AAVE-USD").join(day);
    std::fs::create_dir_all(&seg_dir).unwrap();
    let seg_path = seg_dir.join(format!(
        "{}_{}.avro",
        now_ns - 1_000_000,
        now_ns + 1_000_000
    ));

    let def_json = serde_json::to_string(&json!({
        "instrument": "COINBASE.AAVEUSD",
        "product_id": "AAVE-USD",
        "kind": "spot",
        "base": "AAVE",
        "quote": "USD",
        "quote_increment": "0.01",
        "base_increment": "0.001"
    }))
    .unwrap();

    {
        let file = std::fs::File::create(&seg_path).unwrap();
        let mut writer = apache_avro::Writer::new(&old_schema, file);
        writer
            .add_user_metadata("market_definition".to_string(), def_json)
            .unwrap();
        let trade = Value::Record(vec![
            ("eventType".to_string(), Value::Enum(3, "Trade".to_string())),
            ("sequenceNumber".to_string(), Value::Long(1)),
            ("sourceSequence".to_string(), optional_long_value(Some(7))),
            ("timestampNs".to_string(), Value::Long(now_ns)),
            ("receivedTimestampNs".to_string(), Value::Long(now_ns)),
            (
                "productId".to_string(),
                Value::String("AAVE-USD".to_string()),
            ),
            (
                "payload".to_string(),
                Value::Union(
                    2,
                    Box::new(Value::Record(vec![
                        ("side".to_string(), Value::Enum(2, "Sell".to_string())),
                        ("price".to_string(), Value::Double(101.75)),
                        ("size".to_string(), Value::Double(2.5)),
                        ("tradeId".to_string(), Value::String("legacy-1".to_string())),
                    ])),
                ),
            ),
        ]);
        writer.append(trade).unwrap();
        writer.flush().unwrap();
    }

    // Decoding the old segment with the new reader schema defaults both new fields to null.
    let trades = read_trade_rows(&seg_path, Some(&new_schema));
    assert_eq!(
        trades,
        vec![DecodedTradeRow {
            side: "Sell".to_string(),
            price: 101.75,
            size: 2.5,
            trade_id: "legacy-1".to_string(),
            taker_order_id: None,
            maker_order_id: None,
            source_sequence: Some(7),
        }]
    );

    // Replay reads the old segment cleanly and preserves aggressor side inversion.
    let packets = replay_recent(&root, "COINBASE.AAVEUSD").unwrap();
    let replayed_trades: Vec<(Side, f64, f64)> = packets
        .iter()
        .flat_map(|packet| packet.updates())
        .filter_map(|update| update.as_trade_update().map(|t| (t.side, t.price, t.size)))
        .collect();
    assert_eq!(replayed_trades, vec![(Side::Buy, 101.75, 2.5)]);

    let _ = std::fs::remove_dir_all(&root);
}

/// Canonical `{"type":"..."}` Exchange frames hit the prefix fast path, while
/// non-canonical Advanced Trade frames fall back to `WsRoute`.
#[test]
fn fast_path_and_fallback_routing_handle_canonical_and_reordered_frames() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_fast_path_routing",
        &["AAVE-USD"],
        &[],
        |root| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc")).unwrap(),
            ));
            let config = runtime.block_on(Config::from_env()).unwrap();
            let mut app = App::new(config, schema).unwrap();
            let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
            let recv_ns = now_timestamp_ns().unwrap();

            // Canonical `{"type":"..."}` Exchange fast-path frames (note `json!`
            // sorts keys alphabetically so it only exercises the fallback).
            let canonical_match = format!(
                r#"{{"type":"match","trade_id":"301","maker_order_id":"  ","taker_order_id":" taker-fast ","side":"sell","size":"0.25","price":"102.0","product_id":"AAVE-USD","sequence":55,"time":"{now}"}}"#
            );
            let canonical_last_match = format!(
                r#"{{"type":"last_match","trade_id":300,"side":"buy","size":"9.0","price":"100.0","product_id":"AAVE-USD","sequence":54,"time":"{now}"}}"#
            );
            let canonical_heartbeat = format!(
                r#"{{"type":"heartbeat","last_trade_id":301,"product_id":"AAVE-USD","sequence":55,"time":"{now}"}}"#
            );
            let canonical_error = r#"{"type":"error","message":"bad product"}"#;

            assert!(
                app.handle_exchange_text(&canonical_last_match, recv_ns)
                    .is_ok()
            );
            assert!(
                app.handle_exchange_text(&canonical_heartbeat, recv_ns)
                    .is_ok()
            );
            assert!(app.handle_exchange_text(&canonical_match, recv_ns).is_ok());
            assert!(app.handle_exchange_text(canonical_error, recv_ns).is_err());

            // Non-canonical key order on Advanced Trade (does not start with `{"channel":"`)
            // must take the `WsRoute` fallback and still record the snapshot.
            let reordered_l2 = format!(
                r#"{{"sequence_num":9,"timestamp":"{now}","channel":"l2_data","events":[{{"type":"snapshot","product_id":"AAVE-USD","updates":[{{"side":"bid","event_time":"{now}","price_level":"101.5","new_quantity":"2.0"}}]}}]}}"#
            );
            app.handle_advanced_text(&reordered_l2, recv_ns).unwrap();
            assert!(
                app.handle_advanced_text(r#"{"type":"error","message":"rejected"}"#, recv_ns)
                    .is_err()
            );

            app.close_writers().unwrap();

            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            let trades = read_trade_rows(&files[0], None);
            assert_eq!(
                trades,
                vec![DecodedTradeRow {
                    side: "Sell".to_string(),
                    price: 102.0,
                    size: 0.25,
                    trade_id: "301".to_string(),
                    taker_order_id: Some("taker-fast".to_string()),
                    maker_order_id: None,
                    source_sequence: Some(55),
                }]
            );
            // 1 Trade + 1 Snapshot from the reordered L2 frame.
            assert_eq!(segment_rows(&files[0]), 2);
        },
    );
}

/// If the Exchange socket connects and immediately fails with a venue error,
/// reconnect backoff must escalate rather than resetting to the initial delay.
/// Each loss and recovery is logged, but not the first connection.
#[test]
fn exchange_backoff_escalates_on_immediate_post_connect_errors() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let (gaps_tx, gaps_rx) = tokio::sync::oneshot::channel::<Vec<Duration>>();

    let l2_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for _ in 0..2 {
                let _ = ws.next().await;
            }
            ws.send(Message::Text(snapshot("AAVE-USD").to_string().into()))
                .await
                .unwrap();
            let _ = done_rx.await;
            let _ = ws.send(Message::Close(None)).await;
        });
        url
    });

    let exchange_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut accepted_at = Vec::new();
            for attempt in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                accepted_at.push(Instant::now());
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                let _ = ws.next().await;
                if attempt < 2 {
                    ws.send(Message::Text(
                        r#"{"type":"error","message":"rate limited"}"#.into(),
                    ))
                    .await
                    .unwrap();
                } else {
                    ws.send(Message::Text(
                        format!(
                            r#"{{"type":"match","trade_id":501,"side":"buy","size":"1.0","price":"101.5","product_id":"AAVE-USD","sequence":1,"time":"{now}"}}"#
                        )
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ping_barrier(&mut ws).await;
                }
            }
            let gaps = accepted_at
                .windows(2)
                .map(|w| w[1].saturating_duration_since(w[0]))
                .collect();
            let _ = gaps_tx.send(gaps);
            let _ = done_tx.send(());
        });
        url
    });

    with_recorder_env(
        &runtime,
        "coinbase_exchange_backoff",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_url.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange_url.as_str())),
        ],
        |root| {
            let recording = crate::events::recording::Recording::start();
            record_one_snapshot(&runtime, root);
            let events = recording.take();
            let logged: Vec<_> = events
                .iter()
                .filter(|event| {
                    event
                        .get("connection")
                        .is_some_and(|name| name == "exchange")
                })
                .map(|event| &*event["event"])
                .collect();
            let outage = ["market_data.feed.dropped", "market_data.feed.restored"];
            // The venue drops its last connection as the test ends, which the
            // recorder may see, and log, before it stops.
            assert_eq!(logged[..4.min(logged.len())], [outage, outage].concat());
            let gaps = gaps_rx.blocking_recv().unwrap();
            assert_eq!(gaps.len(), 2, "{gaps:?}");
            // Initial test delay is 50 ms; second immediate post-connect error
            // must back off to ~100 ms rather than resetting to 50 ms.
            assert!(
                gaps[0] >= Duration::from_millis(40),
                "first retry too fast: {gaps:?}"
            );
            assert!(
                gaps[1] >= Duration::from_millis(85),
                "second retry did not back off after post-connect error: {gaps:?}"
            );
        },
    );
}

/// An Exchange connection that cannot open at startup is an outage like any
/// other: one `dropped`, a `reconnect_failed` for each further failure, and a
/// `restored` once it opens.
#[test]
fn a_failed_exchange_startup_is_logged_as_one_outage() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let (l2_url, exchange_url) = runtime.block_on(async move {
        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let exchange = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let urls = [&l2, &exchange].map(|it| format!("ws://{}", it.local_addr().unwrap()));
        tokio::spawn(async move {
            let (stream, _) = l2.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for _ in 0..2 {
                let _ = ws.next().await;
            }
            ws.send(Message::Text(snapshot("AAVE-USD").to_string().into()))
                .await
                .unwrap();
            let _ = done_rx.await;
            let _ = ws.send(Message::Close(None)).await;
        });
        tokio::spawn(async move {
            // Hang up on two handshakes before accepting one.
            for _ in 0..2 {
                drop(exchange.accept().await.unwrap());
            }
            let (stream, _) = exchange.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws.next().await;
            ping_barrier(&mut ws).await;
            let _ = done_tx.send(());
            // Stay open until the recorder leaves.
            while let Some(Ok(_)) = ws.next().await {}
        });
        let [l2_url, exchange_url] = urls;
        (l2_url, exchange_url)
    });
    with_recorder_env(
        &runtime,
        "coinbase_exchange_startup_outage",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_url.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange_url.as_str())),
        ],
        |root| {
            let recording = crate::events::recording::Recording::start();
            record_one_snapshot(&runtime, root);
            let events = recording.take();
            let logged: Vec<_> = events
                .iter()
                .filter(|event| {
                    event
                        .get("connection")
                        .is_some_and(|name| name == "exchange")
                })
                .map(|event| &*event["event"])
                .collect();
            assert_eq!(
                logged,
                [
                    "market_data.feed.dropped",
                    "market_data.feed.reconnect_failed",
                    "market_data.feed.restored",
                ]
            );
        },
    );
}

/// If the Exchange endpoint is unreachable at startup, L2 still records without
/// crashing; a malformed Exchange URL still fails fast at startup.
#[test]
fn startup_exchange_unreachable_still_records_l2_and_bad_url_fails_fast() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let l2_socket = runtime.block_on(scripted_socket(2, vec![snapshot("AAVE-USD")]));
    // Bind and immediately drop a listener to get an unused local port.
    let closed_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let unreachable_exchange = format!("ws://127.0.0.1:{closed_port}");
    with_recorder_env(
        &runtime,
        "coinbase_exchange_startup_unreachable",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_socket.url.as_str())),
            (
                "COINBASE_EXCHANGE_WS_URL",
                Some(unreachable_exchange.as_str()),
            ),
        ],
        |root| {
            record_one_snapshot(&runtime, root);
            let files = segment_files(&root.join("market_data/coinbase/events/AAVE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            assert_eq!(segment_rows(&files[0]), 1);
        },
    );

    let l2_socket_bad = runtime.block_on(scripted_socket(2, vec![snapshot("AAVE-USD")]));
    with_recorder_env(
        &runtime,
        "coinbase_exchange_bad_url",
        &["AAVE-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_socket_bad.url.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some("http://127.0.0.1:1")),
        ],
        |_root| {
            let err = runtime.block_on(run_from_env()).unwrap_err();
            assert!(
                err.to_string().contains("must use ws:// or wss://"),
                "{err:#}"
            );
        },
    );
}

/// Hot-reloading when the Exchange socket subscribe fails transitions Exchange
/// to `Reconnecting` without failing L2, and hot-reloading while `Reconnecting`
/// or `Connecting` still adds the market cleanly.
#[test]
fn refresh_config_handles_exchange_subscribe_failure_and_reconnecting_states() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "coinbase_hot_reload_exchange_states",
        &["AAVE-USD"],
        &[],
        |_root| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/coinbase_market_event.avsc")).unwrap(),
            ));
            let initial_config = runtime.block_on(Config::from_env()).unwrap();
            let mut app = App::new(initial_config.clone(), schema).unwrap();

            let l2_ws_url = runtime.block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("ws://{}", listener.local_addr().unwrap());
                tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while ws.next().await.is_some() {}
                });
                url
            });
            let ex_ws_url = runtime.block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("ws://{}", listener.local_addr().unwrap());
                tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    let _ = ws.send(Message::Close(None)).await;
                });
                url
            });

            let (mut l2_ws, _) = runtime.block_on(connect_websocket(&l2_ws_url)).unwrap();
            let (mut ex_ws, ex_clock) = runtime.block_on(connect_websocket(&ex_ws_url)).unwrap();
            // Close the client side so the next `ws.send` fails deterministically.
            runtime.block_on(ex_ws.close(None)).unwrap();
            let mut exchange = ExchangeState::Connected(ExchangeConnection::new(
                ex_ws,
                ex_clock,
                EXCHANGE_RECONNECT_INITIAL_DELAY,
            ));

            let mut updated_config = initial_config.clone();
            updated_config.markets.push(
                MarketConfig::new(MarketDefinition {
                    schema_version: 1,
                    instrument: "COINBASE.BTCUSD".to_string(),
                    product_id: "BTC-USD".to_string(),
                    kind: "spot".to_string(),
                    base: "BTC".to_string(),
                    quote: "USD".to_string(),
                    quote_increment: "0.01".to_string(),
                    base_increment: "0.00000001".to_string(),
                    base_min_size: None,
                    quote_min_size: None,
                })
                .unwrap(),
            );

            runtime
                .block_on(app.refresh_config(&mut l2_ws, &mut exchange, updated_config.clone()))
                .unwrap();
            assert!(
                matches!(exchange, ExchangeState::Reconnecting { .. }),
                "failed Exchange subscribe must transition to Reconnecting"
            );
            assert!(app.markets.contains_key("BTC-USD"));

            // Adding another market while already Reconnecting succeeds without error.
            updated_config.markets.push(
                MarketConfig::new(MarketDefinition {
                    schema_version: 1,
                    instrument: "COINBASE.MONUSD".to_string(),
                    product_id: "MON-USD".to_string(),
                    kind: "spot".to_string(),
                    base: "MON".to_string(),
                    quote: "USD".to_string(),
                    quote_increment: "0.000001".to_string(),
                    base_increment: "1".to_string(),
                    base_min_size: None,
                    quote_min_size: None,
                })
                .unwrap(),
            );
            runtime
                .block_on(app.refresh_config(&mut l2_ws, &mut exchange, updated_config))
                .unwrap();
            assert!(app.markets.contains_key("MON-USD"));

            // A market whose book subscribe fails is kept for the reconnect.
            runtime.block_on(l2_ws.close(None)).unwrap();
            let mut updated_config = initial_config;
            updated_config.markets[0].product_id = "ETH-USD".to_string();
            runtime
                .block_on(app.refresh_config(&mut l2_ws, &mut exchange, updated_config))
                .unwrap_err();
            assert!(app.current_product_ids().contains(&"ETH-USD".to_string()));

            app.close_writers().unwrap();
        },
    );
}
