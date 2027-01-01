use super::*;
use crate::test_env::{
    assert_recorder_stops, replay_recent, replayed_best_bid, run_until_done, scripted_socket,
    segment_definition, segment_files, segment_rows, serve_json,
};
use std::path::Path;

/// A REST API serving trimmed live `orderBooks`.
async fn fake_order_books() -> String {
    serve_json(|target, _| {
        let book = |symbol: &str, id: i64, kind: &str, multiplier: &str| {
            json!({
                "symbol": symbol, "market_id": id, "market_type": kind, "status": "active",
                "supported_size_decimals": 4, "supported_price_decimals": 2,
                "supported_quote_decimals": 6, "multiplier": multiplier
            })
        };
        if target != "/api/v1/orderBooks" {
            return (404, json!({"message": "NotFound"}));
        }
        (
            200,
            json!({
                "code": 200,
                "order_books": [
                    book("ETH", 0, "perp", "1.000000000000000000"),
                    book("MON", 91, "perp", "1.000000000000000000"),
                    book("weETH/USDC", 4510, "spot", "1.000000000000000000"),
                    book("rhSPY/USDC", 2057, "spot", "1.001717991187472003"),
                ]
            }),
        )
    })
    .await
}

/// Run `body` over a scratch root with the fake REST API and
/// `market_indexes` as the recorded instruments.
fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    market_indexes: &[i64],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let rest_url = runtime.block_on(fake_order_books());
    let entries: Vec<JsonValue> = market_indexes
        .iter()
        .map(|index| json!({"market_index": index}))
        .collect();
    let mut all_vars = vec![
        ("LIGHTER_REST_URL", Some(rest_url.as_str())),
        ("LIGHTER_WS_URL", None),
        ("LIGHTER_WS_AUTH_TOKEN", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

/// The host lists only the market index; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. A spot market no sidecar names replays by that name.
#[test]
fn a_recording_carries_the_definition_it_looked_up_and_replays_by_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let book = json!({
        "channel": "order_book:4510",
        "type": "subscribed/order_book",
        "timestamp": chrono::Utc::now().timestamp_millis(),
        "order_book": {
            "bids": [{"price": "4012.50", "size": "1.2500"}],
            "asks": [{"price": "4013.00", "size": "0.7500"}],
            "nonce": 1
        }
    });
    // Three subscribes: order_book, ticker, and trade.
    let socket = runtime.block_on(scripted_socket(3, vec![book]));
    with_recorder_env(
        &runtime,
        "lighter_definition",
        &[4510],
        &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
        |root| {
            assert_recorder_stops(&runtime, run_from_env, "closed by the venue");
            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            let rows = segment_rows(&files[0]);
            assert_eq!(definition.instrument, "LIGHTER.WEETHUSDC");
            assert_eq!(definition.market_index, 4510);
            assert_eq!(definition.venue_symbol, "weETH/USDC");
            assert_eq!(rows, 1, "the one book");

            let packets = replay_recent(&root.join("market_data"), "LIGHTER.WEETHUSDC").unwrap();
            assert_eq!(packets.len(), 1, "the one book");
            let error = replay_recent(&root.join("market_data"), "LIGHTER.NOPEUSDCP").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Lighter market recorded under"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_market_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_unlisted", &[91, 7777], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(
            format!("{error:#}").contains("Lighter lists no market 7777"),
            "{error:#}"
        );
    });
    with_recorder_env(&runtime, "lighter_units", &[2057], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("not base units"), "{error:#}");
    });
}

#[test]
fn the_recorded_instruments_file_lists_markets_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_twice", &[91, 91], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    });
    // An instrument ID is not a market entry.
    with_recorder_env(&runtime, "lighter_ids", &[91], &[], |root| {
        crate::test_env::write_recorded_instruments(root, &["LIGHTER.MONUSDCP"]);
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_reload", &[91, 0, 4510], &[], |_| {
        let (config, _) = crate::test_env::startup_and_reload(
            || runtime.block_on(Config::from_env()),
            |config| &config.data_dir,
        );
        let markets: Vec<(&str, &str)> = config
            .markets
            .iter()
            .map(|market| (market.market_type.as_str(), market.symbol.as_str()))
            .collect();
        assert_eq!(
            markets,
            [("perp", "MON"), ("perp", "ETH"), ("spot", "WEETHUSDC")]
        );
    });
}

/// Only non-delta order book messages replace the book; `update/order_book`
/// frames are never promoted to snapshots when the book is unsynced.
#[test]
fn order_book_snapshot_classification_and_nonce_checks() {
    for (message_type, snapshot) in [
        (Some("update/order_book"), false),
        (Some("unsubscribed/order_book"), false),
        (Some("subscribed/order_book"), true),
        (None, true),
    ] {
        assert_eq!(
            is_order_book_snapshot(message_type),
            snapshot,
            "type {message_type:?}"
        );
    }

    // Unsynced book drops updates until a snapshot sets `last_nonce`.
    assert_eq!(check_order_book_nonce(None, Some(10), Some(11)), None);
    // Stale or duplicate updates (`nonce <= last_nonce`) are ignored without resyncing.
    assert_eq!(
        check_order_book_nonce(Some(10), Some(9), Some(10)),
        Some(NonceCheck::Stale)
    );
    assert_eq!(
        check_order_book_nonce(Some(10), Some(8), Some(9)),
        Some(NonceCheck::Stale)
    );
    // Contiguous update (`begin_nonce == last_nonce` and `nonce > last_nonce`) applies.
    assert_eq!(
        check_order_book_nonce(Some(10), Some(10), Some(11)),
        Some(NonceCheck::Apply)
    );
    // Mismatched or missing `begin_nonce`, or missing `nonce`, is a gap.
    assert_eq!(
        check_order_book_nonce(Some(10), Some(12), Some(13)),
        Some(NonceCheck::Gap {
            expected_begin_nonce: 10,
            got_begin_nonce: Some(12),
        })
    );
    assert_eq!(
        check_order_book_nonce(Some(10), None, Some(11)),
        Some(NonceCheck::Gap {
            expected_begin_nonce: 10,
            got_begin_nonce: None,
        })
    );
    assert_eq!(
        check_order_book_nonce(Some(10), Some(10), None),
        Some(NonceCheck::Gap {
            expected_begin_nonce: 10,
            got_begin_nonce: Some(10),
        })
    );
}

fn sample_events() -> Vec<LighterEvent> {
    vec![
        LighterEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            market_type: LighterMarketType::Perp,
            symbol: "MON".to_string(),
            market_index: 9,
            source_sequence: Some(42),
            offset: Some(5),
            begin_nonce: None,
            payload: LighterPayload::Snapshot {
                bids: crate::test_env::sample_levels(),
                asks: crate::test_env::sample_levels(),
            },
        },
        LighterEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            market_type: LighterMarketType::Perp,
            symbol: "MON".to_string(),
            market_index: 9,
            source_sequence: Some(42),
            offset: Some(5),
            begin_nonce: None,
            payload: LighterPayload::L2Update {
                changes: crate::test_env::sample_level_changes(),
            },
        },
        LighterEvent {
            timestamp_ns: 1_000,
            received_timestamp_ns: 2_000,
            market_type: LighterMarketType::Perp,
            symbol: "MON".to_string(),
            market_index: 9,
            source_sequence: Some(42),
            offset: Some(5),
            begin_nonce: None,
            payload: LighterPayload::Trade {
                side: Side::Sell,
                price: 100.5,
                size: 1.5,
                trade_id: "t1".to_string(),
                extra: LighterTradeExtra {
                    batch_start: true,
                    trade_id: Some(42),
                    trade_type: "trade".to_string(),
                    tx_hash: "0xabc".to_string(),
                    is_maker_ask: true,
                    ask_account_id: Some(57_890),
                    bid_account_id: Some(317_068),
                    ask_order_id: Some(281_476_612_587_355),
                    bid_order_id: Some(562_948_334_068_259),
                },
            },
        },
        LighterEvent {
            timestamp_ns: 1_001,
            received_timestamp_ns: 2_001,
            market_type: LighterMarketType::Perp,
            symbol: "MON".to_string(),
            market_index: 9,
            source_sequence: Some(43),
            offset: None,
            begin_nonce: None,
            payload: LighterPayload::Trade {
                side: Side::Buy,
                price: 100.75,
                size: 0.5,
                trade_id: "t2".to_string(),
                extra: LighterTradeExtra {
                    batch_start: true,
                    trade_id: Some(43),
                    trade_type: "liquidation".to_string(),
                    tx_hash: "0xdef".to_string(),
                    is_maker_ask: false,
                    ask_account_id: None,
                    bid_account_id: None,
                    ask_order_id: None,
                    bid_order_id: None,
                },
            },
        },
    ]
}

#[test]
fn recorded_events_match_the_schema() {
    crate::test_env::assert_event_schema(
        include_str!("../schemas/lighter_market_event.avsc"),
        sample_events(),
        LighterEvent::to_avro,
    );
}

/// Book snapshots and updates older than `min_trade_timestamp_ns` must not be
/// dropped: dropping the initial snapshot would leave `last_nonce` unset and
/// cause subsequent `update/order_book` deltas to be dropped.
/// Trades older than the lookback are still filtered.
#[test]
fn book_messages_older_than_lookback_are_not_dropped_or_promoted() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = chrono::Utc::now().timestamp_millis() - 3_600_000;
    let snapshot = json!({
        "channel": "order_book:4510",
        "type": "subscribed/order_book",
        "timestamp": old_ms,
        "order_book": {
            "bids": [{"price": "4012.50", "size": "1.2500"}],
            "asks": [{"price": "4013.00", "size": "0.7500"}],
            "nonce": 1
        }
    });
    let delta = json!({
        "channel": "order_book:4510",
        "type": "update/order_book",
        "timestamp": old_ms + 100,
        "order_book": {
            "bids": [{"price": "4012.50", "size": "2.0000"}],
            "asks": [],
            "nonce": 2,
            "begin_nonce": 1
        }
    });
    let stale_trade = json!({
        "channel": "trade:4510",
        "type": "update/trade",
        "trades": [{
            "trade_id": 1,
            "tx_hash": "0xabc",
            "type": "trade",
            "price": "4012.75",
            "size": "0.5000",
            "is_maker_ask": true,
            "timestamp": old_ms
        }]
    });
    let socket = runtime.block_on(scripted_socket(3, vec![snapshot, delta, stale_trade]));
    with_recorder_env(
        &runtime,
        "lighter_lookback",
        &[4510],
        &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
        |root| {
            assert_recorder_stops(&runtime, run_from_env, "closed by the venue");
            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let event_types = crate::test_env::segment_event_types(&files[0]);
            assert_eq!(
                event_types,
                vec!["Snapshot".to_string(), "L2Update".to_string()],
                "initial snapshot and delta must both be kept, while the stale trade is dropped"
            );
        },
    );
}

/// Read `(eventType, sourceSequence, bid_count, ask_count)` from a recorded Lighter Avro segment.
fn read_book_summaries(path: &Path) -> Vec<(String, Option<i64>, usize, usize)> {
    let reader = apache_avro::Reader::new(std::fs::File::open(path).unwrap()).unwrap();
    reader
        .map(|row| match row.unwrap() {
            apache_avro::types::Value::Record(fields) => {
                let mut event_type = String::new();
                let mut source_seq = None;
                let mut counts = (0usize, 0usize);
                for (name, value) in fields {
                    match name.as_str() {
                        "eventType" => {
                            if let apache_avro::types::Value::Enum(_, label) = value {
                                event_type = label;
                            }
                        }
                        "sourceSequence" => {
                            if let apache_avro::types::Value::Union(_, inner) = value
                                && let apache_avro::types::Value::Long(v) = *inner
                            {
                                source_seq = Some(v);
                            }
                        }
                        "payload" => {
                            if let apache_avro::types::Value::Union(_, inner) = value
                                && let apache_avro::types::Value::Record(pfields) = *inner
                            {
                                for (pname, pval) in pfields {
                                    if pname == "bids"
                                        && let apache_avro::types::Value::Array(items) = pval
                                    {
                                        counts.0 = items.len();
                                    } else if pname == "asks"
                                        && let apache_avro::types::Value::Array(items) = pval
                                    {
                                        counts.1 = items.len();
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
                (event_type, source_seq, counts.0, counts.1)
            }
            other => panic!("expected record, got {other:?}"),
        })
        .collect()
}

async fn next_json<S>(ws: &mut S) -> JsonValue
where
    S: futures_util::Stream<Item = std::result::Result<Message, WsError>> + Unpin,
{
    loop {
        match ws.next().await.unwrap().unwrap() {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("expected text frame, got {other:?}"),
        }
    }
}

/// A `begin_nonce` mismatch invalidates the book, emits an empty-snapshot
/// unseed marker, unsubscribes + resubscribes `order_book/{market_index}`,
/// drops in-flight deltas while unsynced, and resumes on the fresh snapshot.
/// Pre-snapshot and stale/duplicate updates are ignored without resyncing.
#[test]
fn sequence_gap_unseeds_resubscribes_and_resumes_on_fresh_snapshot() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let (ws_url, server_handle) = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

            // Expect initial subscribe for order_book/4510, ticker/4510, and trade/4510.
            let mut initial_subs = Vec::new();
            for _ in 0..3 {
                let parsed = next_json(&mut ws).await;
                assert_eq!(parsed["type"], "subscribe");
                initial_subs.push(parsed["channel"].as_str().unwrap().to_string());
            }
            initial_subs.sort();
            assert_eq!(
                initial_subs,
                vec!["order_book/4510", "ticker/4510", "trade/4510"]
            );

            let snap = |nonce: i64| {
                json!({
                    "channel": "order_book:4510",
                    "type": "subscribed/order_book",
                    "timestamp": now_ms,
                    "order_book": {
                        "bids": [{"price": "4012.50", "size": "1.2500"}],
                        "asks": [{"price": "4013.00", "size": "0.7500"}],
                        "nonce": nonce,
                        "begin_nonce": 0
                    }
                })
            };
            let delta = |begin_nonce: i64, nonce: i64| {
                json!({
                    "channel": "order_book:4510",
                    "type": "update/order_book",
                    "timestamp": now_ms + 10,
                    "order_book": {
                        "bids": [{"price": "4012.50", "size": "2.0000"}],
                        "asks": [],
                        "begin_nonce": begin_nonce,
                        "nonce": nonce
                    }
                })
            };

            // 1. Pre-snapshot delta must be dropped (not promoted to Snapshot).
            ws.send(Message::Text(delta(8, 9).to_string().into()))
                .await
                .unwrap();
            // 2. Initial snapshot (nonce 10) + contiguous delta (10 -> 11) + stale delta (9 -> 11).
            ws.send(Message::Text(snap(10).to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(delta(10, 11).to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(delta(9, 11).to_string().into()))
                .await
                .unwrap();
            // 3. Gap (expected begin_nonce=11, got 15) + in-flight unsynced delta (16 -> 17)
            //    + unsynced ticker (nonce 18, must be ignored while book is unseeded).
            ws.send(Message::Text(delta(15, 16).to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(delta(16, 17).to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(
                json!({
                    "channel": "ticker:4510",
                    "type": "update/ticker",
                    "nonce": 18,
                    "timestamp": now_ms + 15,
                    "ticker": {
                        "b": {"price": "4012.80", "size": "1.0000"},
                        "a": {"price": "4013.00", "size": "0.7500"}
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. Recorder must unsubscribe then subscribe order_book/4510.
            let unsub = next_json(&mut ws).await;
            assert_eq!(unsub["type"], "unsubscribe");
            assert_eq!(unsub["channel"], "order_book/4510");

            // Venue unsubscribe ack without `order_book` payload must be ignored.
            ws.send(Message::Text(
                json!({
                    "channel": "order_book:4510",
                    "type": "unsubscribed/order_book"
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            let resub = next_json(&mut ws).await;
            assert_eq!(resub["type"], "subscribe");
            assert_eq!(resub["channel"], "order_book/4510");

            // 5. Fresh snapshot (nonce 20) + contiguous delta (20 -> 21) + post-reseed
            //    ticker (nonce 22, must resume emitting BBO updates), then close.
            ws.send(Message::Text(snap(20).to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(delta(20, 21).to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Text(
                json!({
                    "channel": "ticker:4510",
                    "type": "update/ticker",
                    "nonce": 22,
                    "timestamp": now_ms + 25,
                    "ticker": {
                        "b": {"price": "4012.75", "size": "1.5000"},
                        "a": {"price": "4013.00", "size": "0.7500"}
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Close(None)).await.unwrap();
            while ws.next().await.is_some() {}
        });
        (format!("ws://{addr}"), handle)
    });

    with_recorder_env(
        &runtime,
        "lighter_seq_gap",
        &[4510],
        &[("LIGHTER_WS_URL", Some(ws_url.as_str()))],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("the venue closed");
            let server_result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), server_handle).await
            });
            assert!(
                error.to_string().contains("closed by the venue"),
                "recorder error: {error:#}; server result: {server_result:?}"
            );
            server_result.expect("server timed out").unwrap();

            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let summaries = read_book_summaries(&files[0]);
            assert_eq!(
                summaries,
                vec![
                    ("Snapshot".to_string(), Some(10), 1, 1),
                    ("L2Update".to_string(), Some(11), 0, 0),
                    ("Snapshot".to_string(), None, 0, 0), // empty unseed marker on gap
                    ("Snapshot".to_string(), Some(20), 1, 1),
                    ("L2Update".to_string(), Some(21), 0, 0),
                    ("L2Update".to_string(), Some(22), 0, 0), // post-reseed ticker BBO
                ]
            );

            // Replaying the recorded segment must deliver all 5 book events including
            // the empty unseed snapshot marker.
            let packets = replay_recent(&root.join("market_data"), "LIGHTER.WEETHUSDC").unwrap();
            let replayed_snapshots: Vec<(usize, usize)> = packets
                .iter()
                .flat_map(|packet| packet.updates())
                .filter_map(|update| match &update.payload {
                    monte_engine::MarketDataUpdatePayload::Snapshot(
                        monte_engine::SnapshotUpdate::BookSnapshot(snapshot),
                    ) => Some((snapshot.bids.len(), snapshot.asks.len())),
                    _ => None,
                })
                .collect();
            assert_eq!(replayed_snapshots, vec![(1, 1), (0, 0), (1, 1)]);
        },
    );
}

async fn sequence_gap_server(contiguous_before_gap: bool) -> (String, tokio::task::JoinHandle<()>) {
    let now_ms = chrono::Utc::now().timestamp_millis();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

        for _ in 0..3 {
            let _ = next_json(&mut ws).await;
        }

        let snap = |nonce: i64| {
            json!({
                "channel": "order_book:4510",
                "type": "subscribed/order_book",
                "timestamp": now_ms,
                "order_book": {
                    "bids": [{"price": "4012.50", "size": "1.2500"}],
                    "asks": [{"price": "4013.00", "size": "0.7500"}],
                    "nonce": nonce
                }
            })
        };
        let delta = |begin_nonce: i64, nonce: i64| {
            json!({
                "channel": "order_book:4510",
                "type": "update/order_book",
                "timestamp": now_ms + 10,
                "order_book": {
                    "bids": [{"price": "4012.50", "size": "2.0000"}],
                    "asks": [],
                    "begin_nonce": begin_nonce,
                    "nonce": nonce
                }
            })
        };

        for base in [10, 20, 30] {
            ws.send(Message::Text(snap(base).to_string().into()))
                .await
                .unwrap();
            let gap = if contiguous_before_gap {
                ws.send(Message::Text(delta(base, base + 1).to_string().into()))
                    .await
                    .unwrap();
                base + 5
            } else {
                base + 2
            };
            ws.send(Message::Text(delta(gap, gap + 1).to_string().into()))
                .await
                .unwrap();

            // Only the third consecutive gap ends the session without a resubscription.
            if base == 30 && !contiguous_before_gap {
                break;
            }
            for _ in 0..2 {
                let _ = next_json(&mut ws).await;
            }
        }
        if contiguous_before_gap {
            ws.send(Message::Text(snap(40).to_string().into()))
                .await
                .unwrap();
            ws.send(Message::Close(None)).await.unwrap();
        }
        while ws.next().await.is_some() {}
    });
    (format!("ws://{addr}"), handle)
}

/// Three consecutive sequence gaps without a contiguous update between them
/// exit the recorder with an error rather than resubscribing forever.
#[test]
fn three_consecutive_sequence_gaps_exit_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (ws_url, server_handle) = runtime.block_on(sequence_gap_server(false));

    with_recorder_env(
        &runtime,
        "lighter_three_gaps",
        &[4510],
        &[("LIGHTER_WS_URL", Some(ws_url.as_str()))],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("circuit breaker exits");
            let server_result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), server_handle).await
            });
            assert!(
                error.to_string().contains("3 consecutive sequence gaps"),
                "recorder error: {error:#}; server result: {server_result:?}"
            );
            server_result.expect("server timed out").unwrap();

            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let summaries = read_book_summaries(&files[0]);
            // snap 10, gap 1 unseed, snap 20, gap 2 unseed, snap 30 (gap 3 bailed)
            assert_eq!(
                summaries,
                vec![
                    ("Snapshot".to_string(), Some(10), 1, 1),
                    ("Snapshot".to_string(), None, 0, 0),
                    ("Snapshot".to_string(), Some(20), 1, 1),
                    ("Snapshot".to_string(), None, 0, 0),
                    ("Snapshot".to_string(), Some(30), 1, 1),
                ]
            );
        },
    );
}

/// A contiguous `update/order_book` resets `consecutive_gaps`, so three
/// non-consecutive gaps separated by healthy updates do not exit the recorder.
#[test]
fn contiguous_update_resets_consecutive_gap_counter() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (ws_url, server_handle) = runtime.block_on(sequence_gap_server(true));

    with_recorder_env(
        &runtime,
        "lighter_gap_reset",
        &[4510],
        &[("LIGHTER_WS_URL", Some(ws_url.as_str()))],
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("the venue closed");
            let server_result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), server_handle).await
            });
            assert!(
                error.to_string().contains("closed by the venue"),
                "recorder error: {error:#}; server result: {server_result:?}"
            );
            server_result.expect("server timed out").unwrap();
        },
    );
}

/// A venue snapshot missing `nonce` fails fast instead of emitting a snapshot
/// and silently dropping all subsequent deltas.
#[test]
fn snapshot_missing_nonce_exits_with_error() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let snapshot_without_nonce = json!({
        "channel": "order_book:4510",
        "type": "subscribed/order_book",
        "timestamp": chrono::Utc::now().timestamp_millis(),
        "order_book": {
            "bids": [{"price": "4012.50", "size": "1.2500"}],
            "asks": [{"price": "4013.00", "size": "0.7500"}]
        }
    });
    let socket = runtime.block_on(scripted_socket(3, vec![snapshot_without_nonce]));
    with_recorder_env(
        &runtime,
        "lighter_missing_nonce",
        &[4510],
        &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
        |_| {
            assert_recorder_stops(&runtime, run_from_env, "snapshot missing nonce");
        },
    );
}

fn avro_optional_long(fields: &[(String, Value)], name: &str) -> Option<i64> {
    let (_, value) = fields
        .iter()
        .find(|(field, _)| field == name)
        .unwrap_or_else(|| panic!("missing field {name} in {fields:?}"));
    match value {
        Value::Union(_, inner) => match inner.as_ref() {
            Value::Null => None,
            Value::Long(v) => Some(*v),
            other => panic!("unexpected union branch for {name}: {other:?}"),
        },
        other => panic!("expected union for {name}, got {other:?}"),
    }
}

fn trade_payload_fields(row: Value) -> Vec<(String, Value)> {
    match row {
        Value::Record(fields) => fields
            .into_iter()
            .find(|(name, _)| name == "payload")
            .and_then(|(_, value)| match value {
                Value::Union(_, inner) => match *inner {
                    Value::Record(pfields) => Some(pfields),
                    _ => None,
                },
                _ => None,
            })
            .expect("TradePayload record"),
        other => panic!("expected record, got {other:?}"),
    }
}

/// Public trades with `ask_account_id`, `bid_account_id`, `ask_id`, and
/// `bid_id` preserve those values in Avro; trades omitting them (e.g.
/// liquidations or special trades) record `null`, and both replay cleanly.
#[test]
fn trades_record_account_and_order_ids_and_replay() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let trade_msg = json!({
        "channel": "trade:4510",
        "type": "update/trade",
        "trades": [{
            "trade_id": 16_164_557_907i64,
            "trade_id_str": "16164557907",
            "tx_hash": "0x019f",
            "type": "trade",
            "price": "4012.75",
            "size": "0.5000",
            "is_maker_ask": false,
            "ask_account_id": 57_890i64,
            "bid_account_id": 317_068i64,
            "ask_id": 281_476_612_587_355i64,
            "bid_id": 562_948_334_068_259i64,
            "timestamp": now_ms,
            "transaction_time": now_ms * 1_000
        }],
        "liquidation_trades": [{
            "trade_id": 16_164_557_906i64,
            "tx_hash": "0x019e",
            "type": "liquidation",
            "price": "4012.50",
            "size": "0.2500",
            "is_maker_ask": true,
            "timestamp": now_ms
        }]
    });
    let socket = runtime.block_on(scripted_socket(3, vec![trade_msg]));
    let (nats_url, captured) = crate::test_env::capturing_nats();
    with_recorder_env(
        &runtime,
        "lighter_trade_ids",
        &[4510],
        &[
            ("LIGHTER_WS_URL", Some(socket.url.as_str())),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |root| {
            assert_recorder_stops(&runtime, run_from_env, "closed by the venue");

            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");

            let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let ids: Vec<(Option<i64>, Option<i64>, Option<i64>, Option<i64>)> = reader
                .map(|row| {
                    let fields = trade_payload_fields(row.unwrap());
                    (
                        avro_optional_long(&fields, "askAccountId"),
                        avro_optional_long(&fields, "bidAccountId"),
                        avro_optional_long(&fields, "askOrderId"),
                        avro_optional_long(&fields, "bidOrderId"),
                    )
                })
                .collect();
            assert_eq!(
                ids,
                vec![
                    (
                        Some(57_890),
                        Some(317_068),
                        Some(281_476_612_587_355),
                        Some(562_948_334_068_259),
                    ),
                    (None, None, None, None),
                ]
            );

            // The earlier liquidation is last on the wire and first in both parsers.
            let packets = replay_recent(&root.join("market_data"), "LIGHTER.WEETHUSDC").unwrap();
            let live = crate::test_env::captured_envelopes(&captured, "LIGHTER.WEETHUSDC", 1);
            assert_eq!(
                live[0].packet.as_ref().unwrap().updates(),
                packets[0].updates()
            );
            let trades: Vec<_> = packets
                .iter()
                .flat_map(|packet| packet.updates())
                .filter_map(|update| match &update.payload {
                    monte_engine::MarketDataUpdatePayload::PublicTrade(
                        monte_engine::PublicTradeUpdate::Lighter(trade),
                    ) => Some((
                        trade.trade_id,
                        trade.trade_type.as_deref(),
                        trade.trade_update.price,
                    )),
                    _ => None,
                })
                .collect();
            assert_eq!(
                trades,
                [
                    (Some(16_164_557_906), Some("liquidation"), 4012.50),
                    (Some(16_164_557_907), Some("trade"), 4012.75),
                ]
            );
        },
    );
}

/// Subscribing a market sends its latest 50 trades. One added while recording
/// skips those from before it was added, as every market does at startup.
#[test]
fn a_hot_added_market_skips_older_trades() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_hot_add", &[91, 4510], &[], |root| {
        let updated = runtime.block_on(Config::from_env()).unwrap();
        let mut config = updated.clone();
        let added = config.markets.pop().unwrap();
        // Recording began an hour before the market was added.
        config.initial_lookback = Duration::from_secs(3600);
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/lighter_market_event.avsc")).unwrap(),
        ));
        let mut app = App::from_config(config, schema).unwrap();
        app.add_market(&updated, added).unwrap();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let trade = |id: i64, time: i64| {
            json!({
                "trade_id": id, "tx_hash": "0xabc", "type": "trade", "price": "4012.75",
                "size": "0.5000", "is_maker_ask": true, "timestamp": time
            })
        };
        let trades = json!({
            "channel": "trade:4510",
            "type": "subscribed/trade",
            "trades": [trade(2, now_ms), trade(1, now_ms - 600_000)]
        });
        app.handle_text(&trades.to_string(), now_ms * 1_000_000)
            .unwrap();
        app.close_writers().unwrap();

        let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
        let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
        let ids: Vec<Value> = reader
            .flat_map(|row| trade_payload_fields(row.unwrap()))
            .filter_map(|(name, value)| (name == "tradeId").then_some(value))
            .collect();
        assert_eq!(ids, [Value::String("2".to_string())]);
    });
}

/// Previously recorded Lighter segments written with the old `TradePayload`
/// schema (missing account/order IDs) must decode cleanly against the updated
/// reader schema with `null` defaults and replay without error.
#[test]
fn old_schema_trade_segments_decode_against_updated_schema_and_replay() {
    let updated_schema =
        Schema::parse_str(include_str!("../schemas/lighter_market_event.avsc")).unwrap();

    // Build the pre-change schema by removing the four new fields from TradePayload.
    let mut old_schema_json: JsonValue =
        serde_json::from_str(include_str!("../schemas/lighter_market_event.avsc")).unwrap();
    let payload_branches = old_schema_json["fields"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|f| f["name"] == "payload")
        .unwrap()["type"]
        .as_array_mut()
        .unwrap();
    let trade_fields = payload_branches
        .iter_mut()
        .find(|b| b["name"] == "TradePayload")
        .unwrap()["fields"]
        .as_array_mut()
        .unwrap();
    trade_fields.retain(|f| {
        !matches!(
            f["name"].as_str(),
            Some("askAccountId" | "bidAccountId" | "askOrderId" | "bidOrderId" | "batchStart")
        )
    });
    let old_schema = Schema::parse_str(&old_schema_json.to_string()).unwrap();

    let now_ns = now_timestamp_ns().unwrap();
    let old_row = Value::Record(vec![
        ("eventType".to_string(), Value::Enum(3, "Trade".to_string())),
        ("sequenceNumber".to_string(), Value::Long(0)),
        ("sourceSequence".to_string(), optional_long_value(Some(999))),
        ("offset".to_string(), optional_long_value(None)),
        ("beginNonce".to_string(), optional_long_value(None)),
        ("timestampNs".to_string(), Value::Long(now_ns)),
        ("receivedTimestampNs".to_string(), Value::Long(now_ns)),
        ("marketType".to_string(), Value::String("perp".to_string())),
        ("symbol".to_string(), Value::String("MON".to_string())),
        ("marketIndex".to_string(), Value::Long(91)),
        (
            "payload".to_string(),
            Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("side".to_string(), Value::Enum(1, "Buy".to_string())),
                    ("price".to_string(), Value::Double(1.25)),
                    ("size".to_string(), Value::Double(10.0)),
                    ("tradeId".to_string(), Value::String("999".to_string())),
                    ("tradeType".to_string(), Value::String("trade".to_string())),
                    ("txHash".to_string(), Value::String("0x123".to_string())),
                    ("isMakerAsk".to_string(), Value::Boolean(true)),
                ])),
            ),
        ),
    ]);
    assert!(old_row.validate(&old_schema));

    let mut buffer = Vec::new();
    {
        let mut writer = apache_avro::Writer::new(&old_schema, &mut buffer);
        writer
            .add_user_metadata("instrument".to_string(), b"LIGHTER.MONUSDCP")
            .unwrap();
        writer.append(old_row).unwrap();
        writer.flush().unwrap();
    }

    // 1. Reader schema resolution: old bytes decode under updated schema with null defaults.
    let reader = apache_avro::Reader::with_schema(&updated_schema, buffer.as_slice()).unwrap();
    let rows: Vec<Value> = reader.map(|r| r.unwrap()).collect();
    assert_eq!(rows.len(), 1);
    let fields = trade_payload_fields(rows.into_iter().next().unwrap());
    assert_eq!(avro_optional_long(&fields, "askAccountId"), None);
    assert_eq!(avro_optional_long(&fields, "bidAccountId"), None);
    assert_eq!(avro_optional_long(&fields, "askOrderId"), None);
    assert_eq!(avro_optional_long(&fields, "bidOrderId"), None);

    // 2. Replay reader decodes the old-schema segment cleanly.
    let root =
        std::env::temp_dir().join(format!("lighter_old_schema_replay_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let market_dir = root.join("lighter/perp/events/MON");
    crate::replay::recorded_markets::write_legacy_market(
        &market_dir,
        "lighter",
        "LIGHTER.MONUSDCP",
        json!({"market_type": "perp", "symbol": "MON", "market_index": 91}),
        json!({}),
    );
    let date_dir = chrono::DateTime::from_timestamp_nanos(now_ns)
        .format("%Y/%m/%d")
        .to_string();
    let seg_dir = market_dir.join(date_dir);
    std::fs::create_dir_all(&seg_dir).unwrap();
    let seg_path = seg_dir.join(format!("{}_{}.avro", now_ns - 1_000, now_ns + 1_000));
    std::fs::write(&seg_path, &buffer).unwrap();

    let packets = replay_recent(&root, "LIGHTER.MONUSDCP").unwrap();
    let trade_prices: Vec<f64> = packets
        .iter()
        .flat_map(|packet| packet.updates())
        .filter_map(|update| match &update.payload {
            monte_engine::MarketDataUpdatePayload::PublicTrade(
                monte_engine::PublicTradeUpdate::Lighter(trade),
            ) => Some(trade.trade_update.price),
            _ => None,
        })
        .collect();
    assert_eq!(trade_prices, vec![1.25]);
    let _ = std::fs::remove_dir_all(&root);
}

/// A fresher `ticker` BBO update emits an `L2Update` immediately ahead of the
/// 50 ms batched `order_book` delta; a stale `ticker` is dropped; and when the
/// `order_book` batch catches up to the same nonce, already-emitted BBO changes
/// are deduplicated while deeper levels still apply.
#[test]
fn ticker_bbo_arbitrates_ahead_of_order_book_and_reconciles() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let snap = json!({
        "channel": "order_book:4510",
        "type": "subscribed/order_book",
        "timestamp": now_ms,
        "order_book": {
            "bids": [{"price": "4012.50", "size": "1.2500"}, {"price": "4012.00", "size": "5.0000"}],
            "asks": [{"price": "4013.00", "size": "0.7500"}, {"price": "4014.00", "size": "2.0000"}],
            "nonce": 100
        }
    });
    // Fresher ticker (nonce 105) improves best bid to 4012.75.
    let fresh_ticker = json!({
        "channel": "ticker:4510",
        "last_updated_at": now_ms * 1_000 + 5_000,
        "nonce": 105,
        "ticker": {
            "s": "weETH/USDC",
            "b": {"price": "4012.75", "size": "2.5000"},
            "a": {"price": "4013.00", "size": "0.7500"},
            "last_updated_at": now_ms * 1_000 + 5_000
        },
        "timestamp": now_ms + 5,
        "type": "update/ticker"
    });
    // Stale ticker (nonce 100) must be dropped.
    let stale_ticker = json!({
        "channel": "ticker:4510",
        "last_updated_at": now_ms * 1_000,
        "nonce": 100,
        "ticker": {
            "s": "weETH/USDC",
            "b": {"price": "4012.50", "size": "1.2500"},
            "a": {"price": "4013.00", "size": "0.7500"},
            "last_updated_at": now_ms * 1_000
        },
        "timestamp": now_ms,
        "type": "update/ticker"
    });
    // Order book delta catching up to nonce 105 carries both the BBO change
    // already emitted by ticker and a deeper ask level change (4014.00 -> 3.0).
    let book_delta = json!({
        "channel": "order_book:4510",
        "type": "update/order_book",
        "timestamp": now_ms + 40,
        "order_book": {
            "bids": [{"price": "4012.75", "size": "2.5000"}],
            "asks": [{"price": "4014.00", "size": "3.0000"}],
            "begin_nonce": 100,
            "nonce": 105
        }
    });
    let socket = runtime.block_on(scripted_socket(
        3,
        vec![snap, fresh_ticker, stale_ticker, book_delta],
    ));
    with_recorder_env(
        &runtime,
        "lighter_ticker_bbo",
        &[4510],
        &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
        |root| {
            assert_recorder_stops(&runtime, run_from_env, "closed by the venue");

            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let summaries = read_book_summaries(&files[0]);
            assert_eq!(
                summaries,
                vec![
                    ("Snapshot".to_string(), Some(100), 2, 2),
                    ("L2Update".to_string(), Some(105), 0, 0), // from ticker BBO
                    ("L2Update".to_string(), Some(105), 0, 0), // deep ask from order_book
                ]
            );

            // Replay sees the snapshot, the ticker BBO delta, and the deep ask delta.
            let packets = replay_recent(&root.join("market_data"), "LIGHTER.WEETHUSDC").unwrap();
            let deltas: Vec<(Side, f64, f64)> = packets
                .iter()
                .flat_map(|packet| packet.updates())
                .filter_map(|update| match &update.payload {
                    monte_engine::MarketDataUpdatePayload::Level(
                        monte_engine::LevelUpdate::MultiLevelBookUpdate(multi),
                    ) => Some(
                        multi
                            .updates
                            .iter()
                            .map(|u| (u.side, u.price, u.qty_after))
                            .collect::<Vec<_>>(),
                    ),
                    _ => None,
                })
                .flatten()
                .collect();
            assert_eq!(
                deltas,
                vec![(Side::Buy, 4012.75, 2.5), (Side::Sell, 4014.0, 3.0)]
            );
        },
    );
}

/// `ticker` shows a fill before its trade arrives, so the trade must not come
/// off the book again.
#[test]
fn a_trade_the_ticker_already_showed_leaves_the_book_alone() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let traded_at = now_ms * 1_000 + 5_000;
    let bid = |size| json!({"price": "4012.50", "size": size});
    let snapshot = json!({
        "channel": "order_book:4510",
        "type": "subscribed/order_book",
        "timestamp": now_ms,
        "order_book": {
            "bids": [bid("1.2500"), {"price": "4012.00", "size": "5.0000"}],
            "asks": [{"price": "4013.00", "size": "0.7500"}],
            "nonce": 100
        }
    });
    let ticker = json!({
        "channel": "ticker:4510",
        "type": "update/ticker",
        "timestamp": now_ms + 5,
        "nonce": 105,
        "ticker": {
            "b": bid("0.5000"),
            "a": {"price": "4013.00", "size": "0.7500"},
            "last_updated_at": traded_at
        }
    });
    let trade = json!({
        "channel": "trade:4510",
        "type": "update/trade",
        "trades": [{
            "trade_id": 1,
            "tx_hash": "0x01",
            "type": "trade",
            "price": "4012.50",
            "size": "0.7500",
            "is_maker_ask": false,
            "timestamp": now_ms + 5,
            "transaction_time": traded_at
        }]
    });
    let batch = json!({
        "channel": "order_book:4510",
        "type": "update/order_book",
        "timestamp": now_ms + 40,
        "order_book": {"bids": [bid("0.5000")], "asks": [], "begin_nonce": 100, "nonce": 105}
    });
    let socket = runtime.block_on(scripted_socket(3, vec![snapshot, ticker, trade, batch]));
    with_recorder_env(
        &runtime,
        "lighter_ticker_before_trade",
        &[4510],
        &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
        |root| {
            assert_recorder_stops(&runtime, run_from_env, "closed by the venue");

            let best_bid = replayed_best_bid(&root.join("market_data"), "LIGHTER.WEETHUSDC");
            assert_eq!(best_bid, (4012.5, 0.5));
        },
    );
}

/// When `LIGHTER_WS_AUTH_TOKEN` is set, the recorder sends `{"type":"auth",...}`
/// before subscribing to market channels and ignores the `authenticated` ack.
#[test]
fn ws_auth_token_sends_auth_frame_before_subscribing() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let (ws_url, server_handle) = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

            // First frame must be auth with the configured token.
            let auth = next_json(&mut ws).await;
            assert_eq!(auth["type"], "auth");
            assert_eq!(auth["auth"], "ro-test-token");

            ws.send(Message::Text(
                json!({"type": "authenticated"}).to_string().into(),
            ))
            .await
            .unwrap();

            // Next three frames are the market subscriptions.
            let mut subs = Vec::new();
            for _ in 0..3 {
                let parsed = next_json(&mut ws).await;
                assert_eq!(parsed["type"], "subscribe");
                subs.push(parsed["channel"].as_str().unwrap().to_string());
            }
            subs.sort();
            assert_eq!(subs, vec!["order_book/4510", "ticker/4510", "trade/4510"]);

            ws.send(Message::Text(
                json!({
                    "channel": "order_book:4510",
                    "type": "subscribed/order_book",
                    "timestamp": now_ms,
                    "order_book": {
                        "bids": [{"price": "4012.50", "size": "1.2500"}],
                        "asks": [{"price": "4013.00", "size": "0.7500"}],
                        "nonce": 1
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Close(None)).await.unwrap();
            while ws.next().await.is_some() {}
        });
        (format!("ws://{addr}"), handle)
    });

    with_recorder_env(
        &runtime,
        "lighter_ws_auth",
        &[4510],
        &[
            ("LIGHTER_WS_URL", Some(ws_url.as_str())),
            ("LIGHTER_WS_AUTH_TOKEN", Some("  ro-test-token  ")),
        ],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("the venue closed");
            let server_result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), server_handle).await
            });
            assert!(
                error.to_string().contains("closed by the venue"),
                "recorder error: {error:#}; server result: {server_result:?}"
            );
            server_result.expect("server timed out").unwrap();

            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            assert_eq!(segment_rows(&files[0]), 1);
        },
    );
}

/// Startup requests are paced through the same event loop that reads venue
/// responses, so a rejection stops the queue before another request is sent.
#[test]
fn websocket_errors_interrupt_the_startup_request_queue() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (ws_url, server_handle) = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

            let first = next_json(&mut ws).await;
            assert_eq!(first["type"], "subscribe");
            assert_eq!(first["channel"], "order_book/4510");
            ws.send(Message::Text(
                json!({"type": "error", "message": "subscription rejected"})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            match tokio::time::timeout(Duration::from_millis(15), ws.next()).await {
                Err(_) | Ok(None) | Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) => {}
                other => panic!("recorder sent another startup request after an error: {other:?}"),
            }
        });
        (format!("ws://{addr}"), handle)
    });

    with_recorder_env(
        &runtime,
        "lighter_ws_error_interrupts_startup",
        &[4510],
        &[("LIGHTER_WS_URL", Some(ws_url.as_str()))],
        |_| {
            let error = run_until_done(&runtime, run_from_env)
                .expect_err("websocket error frame must fail");
            assert!(
                error.to_string().contains("Lighter websocket error"),
                "{error:#}"
            );
            runtime.block_on(server_handle).unwrap();
        },
    );
}

/// Lighter WebSocket error frames (`{"error":...}` or `{"type":"error",...}`)
/// fail fast instead of being silently dropped.
#[test]
fn ws_error_frames_exit_with_error() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (name, frame) in [
        (
            "lighter_ws_error_obj",
            json!({"error": {"code": 20001, "message": "invalid auth token"}}),
        ),
        (
            "lighter_ws_error_type",
            json!({"type": "error", "message": "subscription rejected"}),
        ),
        (
            "lighter_ws_trade_channel_error",
            json!({"channel": "trade:4510", "type": "error", "error": {"code": 20002, "message": "trade channel error"}}),
        ),
    ] {
        let socket = runtime.block_on(scripted_socket(3, vec![frame]));
        with_recorder_env(
            &runtime,
            name,
            &[4510],
            &[("LIGHTER_WS_URL", Some(socket.url.as_str()))],
            |_| {
                let error = run_until_done(&runtime, run_from_env)
                    .expect_err("websocket error frame must fail");
                assert!(
                    error.to_string().contains("Lighter websocket error"),
                    "{name}: {error:#}"
                );
            },
        );
    }
}

/// Frames that do not start with `{"channel":"` (reordered keys, whitespace, or
/// control frames like `connected` and `unsubscribed/ticker`) fall through to
/// `WsRoute` and are routed or ignored identically to the fast path.
#[test]
fn ws_route_fallback_handles_reordered_keys_and_control_frames() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let (ws_url, server_handle) = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for _ in 0..3 {
                let _ = next_json(&mut ws).await;
            }
            let frames = [
                r#"{"session_id":"abc","type":"connected"}"#.to_string(),
                format!(
                    r#"{{"type":"subscribed/order_book","channel":"order_book:4510","timestamp":{now_ms},"order_book":{{"bids":[{{"price":"4012.50","size":"1.2500"}}],"asks":[{{"price":"4013.00","size":"0.7500"}}],"nonce":10}}}}"#
                ),
                format!(
                    r#"{{"type":"update/ticker","channel":"ticker:4510","nonce":11,"timestamp":{now_ms},"ticker":{{"b":{{"price":"4012.75","size":"2.0000"}},"a":{{"price":"4013.00","size":"0.7500"}}}}}}"#
                ),
                r#"{"channel":"ticker:4510","type":"unsubscribed/ticker"}"#.to_string(),
            ];
            for frame in frames {
                ws.send(Message::Text(frame.into())).await.unwrap();
            }
            ws.send(Message::Close(None)).await.unwrap();
            while ws.next().await.is_some() {}
        });
        (format!("ws://{addr}"), handle)
    });

    with_recorder_env(
        &runtime,
        "lighter_ws_route_fallback",
        &[4510],
        &[("LIGHTER_WS_URL", Some(ws_url.as_str()))],
        |root| {
            assert_recorder_stops(&runtime, run_from_env, "closed by the venue");
            runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(5), server_handle).await
                })
                .expect("server timed out")
                .unwrap();

            let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
            assert_eq!(files.len(), 1, "{files:?}");
            let summaries = read_book_summaries(&files[0]);
            assert_eq!(
                summaries,
                vec![
                    ("Snapshot".to_string(), Some(10), 1, 1),
                    ("L2Update".to_string(), Some(11), 0, 0),
                ]
            );
        },
    );
}

#[test]
fn trade_messages_keep_wire_order_until_consumed_live_or_replayed() {
    use crate::live_publish::{LiveMarketDataUpdate, encode_live_updates};
    use monte_engine::{MarketDataUpdate, MarketDataUpdatePayload, PublicTradeUpdate};

    fn id(update: &MarketDataUpdate) -> u64 {
        let MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Lighter(trade)) =
            &update.payload
        else {
            panic!("expected a Lighter trade");
        };
        trade.trade_id.unwrap()
    }

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "lighter_batches", &[4510], &[], |root| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/lighter_market_event.avsc")).unwrap(),
        ));
        let mut app = App::from_config(config, schema).unwrap();
        let now = now_timestamp_ns().unwrap();
        let trade = |id: u64| {
            json!({
                "trade_id": id, "tx_hash": "0xabc", "type": if id == 13 { "liquidation" } else { "trade" },
                "price": id.to_string(),
                "size": "0.5", "is_maker_ask": true, "timestamp": now / 1_000_000
            })
        };
        // A second frame in the same socket read must not move ahead of the first.
        for message in [
            json!({"trades": [trade(14), trade(12)], "liquidation_trades": [trade(13)]}),
            json!({"trades": [trade(10), trade(9)]}),
        ] {
            let mut frame = message;
            frame["channel"] = json!("trade:4510");
            frame["type"] = json!("update/trade");
            app.handle_text(&frame.to_string(), now).unwrap();
        }
        let live = &app.markets_by_index[&4510].live;
        let pending = live.pending_updates().unwrap();
        let raw: Vec<_> = pending
            .iter()
            .filter_map(|update| match update {
                LiveMarketDataUpdate::Update(u) => Some(id(u)),
                LiveMarketDataUpdate::RowBoundary => None,
                _ => panic!("unexpected live update"),
            })
            .collect();
        assert_eq!(raw, [14, 12, 13, 10, 9]);
        let decode = |wire: &str| {
            crate::live_consume::decode_wire_updates(wire, live.instrument_id(), now as u64)
                .unwrap()
        };
        let decoded = decode(&encode_live_updates(pending).unwrap());
        assert_eq!(
            decoded.iter().map(id).collect::<Vec<_>>(),
            [12, 13, 14, 9, 10]
        );
        // The legacy decoder accepts updates with the type field last.
        let legacy = pending
            .iter()
            .map(|update| match update {
                LiveMarketDataUpdate::Update(u) => format!(
                    r#"{{"update":{},"type":"MarketDataUpdate"}}"#,
                    serde_json::to_string(u).unwrap()
                ),
                _ => r#"{"type":"RowBoundary"}"#.to_owned(),
            })
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(decode(&format!("[{legacy}]")), decoded);
        app.flush_live().unwrap();
        app.close_writers().unwrap();

        let files = segment_files(&root.join("market_data/lighter/spot/events/WEETHUSDC"));
        let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
        let ids: Vec<_> = reader
            .map(|row| {
                let Value::Record(fields) = row.unwrap() else {
                    panic!("expected record")
                };
                avro_optional_long(&fields, "sourceSequence").unwrap() as u64
            })
            .collect();
        assert_eq!(ids, raw);
        let packets = replay_recent(&root.join("market_data"), "LIGHTER.WEETHUSDC").unwrap();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].updates(), decoded.as_slice());
    });
}

/// A lost connection reconnects in process: an empty book reaches the archive
/// and the live stream, no change applies before the new snapshot, and of the
/// recent trades Lighter sends again on subscribing only the missed ones are
/// recorded, liquidations included. The segment stays whole.
#[test]
fn a_lost_connection_reconnects_and_records_only_missed_trades() {
    use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
    use crate::test_env::{
        Hangup, Pace, assert_gave_up, assert_idle_unhealthy, assert_live_replay_equivalence,
        captured_envelopes, capturing_nats, frames, parity_signals, reconnect_books,
        reconnecting_socket,
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let book = |kind: &str, begin: i64, nonce: i64| {
        json!({
            "channel": "order_book:4510", "type": format!("{kind}/order_book"),
            "timestamp": now_ms + nonce,
            "order_book": {
                "bids": [{"price": (4000 + nonce).to_string(), "size": "1"}],
                "asks": [{"price": "5000", "size": "1"}],
                "begin_nonce": begin, "nonce": nonce
            }
        })
    };
    // One venue time: replay orders a message's trades by ID, so the last one,
    // whose time the live comparison reads, differs from the wire's.
    let trades = |kind: &str, ids: &[i64], liquidations: &[i64]| {
        let list = |ids: &[i64], kind: &str| -> Vec<JsonValue> {
            ids.iter()
                .map(|id| {
                    json!({
                        "trade_id": id, "tx_hash": "0xabc", "type": kind, "price": "4500",
                        "size": "0.5", "is_maker_ask": true, "timestamp": now_ms
                    })
                })
                .collect()
        };
        json!({
            "channel": "trade:4510", "type": format!("{kind}/trade"),
            "trades": list(ids, "trade"),
            "liquidation_trades": list(liquidations, "liquidation")
        })
    };
    let first = frames([
        book("subscribed", 0, 10),
        trades("subscribed", &[2, 1], &[]),
        trades("update", &[4], &[3]),
    ]);
    // The update follows on from the lost book, so only clearing it keeps the
    // change out.
    let second = frames([
        book("update", 10, 11),
        book("subscribed", 0, 20),
        trades("subscribed", &[6, 4, 2, 1], &[5, 3]),
        trades("update", &[7], &[]),
    ]);
    let scripts = vec![(first, Hangup::Away), (second, Hangup::Drop)];
    let socket = runtime.block_on(reconnecting_socket(3, Pace::Now, scripts));
    let (nats_url, payloads) = capturing_nats();
    let vars = [
        ("LIGHTER_WS_URL", Some(socket.url.as_str())),
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        (RECONNECT_LIMIT_ENV, Some("3")),
    ];
    with_recorder_env(&runtime, "lighter_reconnect", &[4510], &vars, |root| {
        assert_gave_up(
            run_until_done(&runtime, run_from_env),
            &socket,
            3,
            "failed to connect",
        );
        let dir = root.join("market_data/lighter/spot/events/WEETHUSDC");
        let books: Vec<String> = reconnect_books(&dir)
            .into_iter()
            .filter(|row| !row.starts_with("Trade"))
            .collect();
        assert_eq!(
            books,
            [
                "Snapshot [4010.0]",
                "Snapshot []",
                "Snapshot [4020.0]",
                "Snapshot []"
            ]
        );
        let ids: Vec<Value> = segment_files(&dir)
            .iter()
            .flat_map(|file| {
                apache_avro::Reader::new(std::fs::File::open(file).unwrap())
                    .unwrap()
                    .flat_map(|row| trade_payload_fields(row.unwrap()))
                    .filter_map(|(name, value)| (name == "tradeId").then_some(value))
                    .collect::<Vec<_>>()
            })
            .collect();
        let expected = ["2", "1", "4", "3", "6", "5", "7"].map(|id| Value::String(id.into()));
        assert_eq!(
            ids, expected,
            "each trade once, the missed 5 and 6 included"
        );

        let instrument = monte_core::InstrumentId::from("LIGHTER.WEETHUSDC");
        let replay = replay_recent(&root.join("market_data"), instrument.as_str()).unwrap();
        let live = captured_envelopes(&payloads, instrument.as_str(), replay.len());
        let signals = parity_signals(instrument.as_str());
        assert_live_replay_equivalence(instrument, live, replay, &signals);
    });

    // An acknowledgement, a ping or an empty trade batch is not market data.
    let mut control = frames([json!({"type": "connected"})]);
    control.push(Message::Ping(Vec::new().into()));
    let empty = frames([trades("update", &[], &[])]);
    let idle = (3, Hangup::Away, "closed by the venue");
    assert_idle_unhealthy(&runtime, idle, vec![control, empty], |url| {
        let vars = [
            ("LIGHTER_WS_URL", Some(url)),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ];
        let mut ended = None;
        with_recorder_env(&runtime, "lighter_idle", &[4510], &vars, |_| {
            ended = Some(run_until_done(&runtime, run_from_env));
        });
        ended.unwrap()
    });
}

/// Reconnects share one request allowance, and one refused as over the rate
/// limit waits the limit out before the next.
#[test]
fn reconnects_keep_the_request_pace_and_wait_out_a_rate_limit() {
    use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (url, server) = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut times = Vec::new();
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                assert_eq!(next_json(&mut ws).await["channel"], "order_book/91");
                times.push(Instant::now());
                ws.close(None).await.unwrap();
            }
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.read(&mut [0; 4096]).await.unwrap();
            let refusal = "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(refusal.as_bytes()).await.unwrap();
            drop(stream);
            let refused = Instant::now();
            let (stream, _) = listener.accept().await.unwrap();
            let waited = refused.elapsed();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            assert_eq!(next_json(&mut ws).await["channel"], "order_book/91");
            ws.close(None).await.unwrap();
            (times, waited)
        });
        (url, server)
    });
    let vars = [
        ("LIGHTER_WS_URL", Some(url.as_str())),
        (RECONNECT_LIMIT_ENV, Some("4")),
    ];
    with_recorder_env(&runtime, "lighter_pace", &[91, 4510], &vars, |_| {
        assert_recorder_stops(&runtime, run_from_env, "gave up after 4 reconnects");
    });
    let (times, waited) = runtime.block_on(server).unwrap();
    // Two intervals, less scheduling slack. The backoffs alone are 30 ms.
    let spread = times[2] - times[0];
    assert!(spread >= WS_REQUEST_INTERVAL * 3 / 2, "{spread:?}");
    // 500 ms in tests, less scheduling slack. The backoff alone is 80 ms.
    assert!(waited >= Duration::from_millis(400), "{waited:?}");
}

/// The first connection refused as over the rate limit exits, so the service
/// manager waits the limit out.
#[test]
fn a_rate_limited_first_connection_exits() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (url, server) = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.read(&mut [0; 4096]).await.unwrap();
            let refusal = "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(refusal.as_bytes()).await.unwrap();
        });
        (url, server)
    });
    let vars = [("LIGHTER_WS_URL", Some(url.as_str()))];
    with_recorder_env(&runtime, "lighter_first_429", &[91], &vars, |_| {
        assert_recorder_stops(&runtime, run_from_env, "too many requests");
    });
    runtime.block_on(server).unwrap();
}

/// Paced subscriptions ask for every book and its trades before any ticker.
#[test]
fn books_and_trades_are_subscribed_before_tickers() {
    let mut outbound = VecDeque::new();
    App::queue_subscriptions(&mut outbound, &[91, 4510]);
    let channels: Vec<String> = outbound
        .iter()
        .map(|request| {
            let body: JsonValue = serde_json::from_str(request.message.to_text().unwrap()).unwrap();
            body["channel"].as_str().unwrap().to_string()
        })
        .collect();
    assert_eq!(
        channels,
        [
            "order_book/91",
            "trade/91",
            "order_book/4510",
            "trade/4510",
            "ticker/91",
            "ticker/4510",
        ]
    );
}
