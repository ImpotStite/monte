//! End-to-end Gate recorder tests against a fake REST API and scripted WebSocket.

use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::{
    Hangup, Pace, assert_gave_up, assert_idle_unhealthy, assert_live_matches_archive,
    batched_socket, capturing_nats, frames, reconnect_books, reconnecting_socket, run_until_done,
    scripted_socket, segment_definition, segment_files, serve_json, with_recorder_env,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, Side};
use monte_engine::{MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};
use monte_venues::gate;
use serde_json::{Value as JsonValue, json};
use std::sync::atomic::Ordering;
use tokio::time::Duration;
use tokio_tungstenite::tungstenite::Message;

fn rest_response(target: &str) -> (u16, JsonValue) {
    if target == "/api/v4/spot/currency_pairs" {
        (
            200,
            json!([
                {
                    "id": "BTC_USDT",
                    "base": "BTC",
                    "quote": "USDT",
                    "precision": 1,
                    "amount_precision": 6,
                    "min_base_amount": "0.000001",
                    "min_quote_amount": "3"
                },
                {
                    "id": "ETH_USDT",
                    "base": "ETH",
                    "quote": "USDT",
                    "precision": 2,
                    "amount_precision": 5,
                    "min_base_amount": "0.0001",
                    "min_quote_amount": "3"
                }
            ]),
        )
    } else if target == "/api/v4/futures/usdt/contracts" {
        (
            200,
            json!([
                {
                    "name": "BTC_USDT",
                    "type": "direct",
                    "quanto_multiplier": "0.0001",
                    "order_price_round": "0.1",
                    "order_size_min": 1
                },
                {
                    "name": "NOTLISTED_USDT",
                    "type": "direct",
                    "quanto_multiplier": "10",
                    "order_price_round": "0.00001",
                    "order_size_min": 1
                },
                {
                    "name": "ETH_USDT",
                    "type": "direct",
                    "quanto_multiplier": "0.5",
                    "order_price_round": "0.01",
                    "order_size_min": 1
                }
            ]),
        )
    } else {
        (404, json!({"label": "NOT_FOUND", "message": target}))
    }
}

fn with_gate(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    entries: &[JsonValue],
    ws_url: &str,
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    with_recorder_env(
        name,
        entries,
        &[
            ("GATE_REST_URL", Some(rest_url.as_str())),
            ("GATE_WS_URL", Some(ws_url)),
            ("GATE_SPOT_WS_URL", None),
            ("GATE_PERP_WS_URL", None),
            ("GATE_OBU_DEPTH", None),
            ("GATE_CATEGORY", category),
            // Frames are timestamped before taking the shared recorder env
            // lock. Cover the same minute of history as the replay assertions.
            ("INITIAL_LOOKBACK_SECONDS", Some("60")),
        ],
        body,
    );
}

#[test]
fn a_close_frame_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(2, Vec::new()));
    with_gate(
        &runtime,
        "gate_close",
        &[json!({"category": "spot", "symbol": "BTC_USDT"})],
        &socket.url,
        Some("spot"),
        |_| {
            let err = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                err.to_string().contains("websocket closed by the venue"),
                "{err:#}"
            );
        },
    );
}

/// A closed, then a reset connection are recovered without splitting a window, each loss
/// unseeding the book until a new snapshot; then the recorder gives up on a venue that is down.
/// Acknowledgements, pongs, pings and empty trade batches do not make a connection healthy.
#[test]
fn lost_connections_reconnect_in_process() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    let markets = [json!({"category": "spot", "symbol": "BTC_USDT"})];
    // Record spot `BTC_USDT` from `ws_url`, check the root, and tell how it ended.
    let record = |ws_url: &str, limit: &str, check: &mut dyn FnMut(&std::path::Path)| {
        let vars = [
            ("GATE_REST_URL", Some(rest_url.as_str())),
            ("GATE_WS_URL", Some(ws_url)),
            ("GATE_SPOT_WS_URL", None),
            ("GATE_PERP_WS_URL", None),
            ("GATE_OBU_DEPTH", None),
            ("GATE_CATEGORY", Some("spot")),
            (RECONNECT_LIMIT_ENV, Some(limit)),
        ];
        let mut ended = None;
        with_recorder_env("gate_reconnect", &markets, &vars, |root| {
            ended = Some(run_until_done(&runtime, run_from_env));
            check(root);
        });
        ended.unwrap()
    };
    let now_us = chrono::Utc::now().timestamp_micros();
    // A full snapshot (no `first`) or an update, its bid at 45700 + `last`.
    let obu = |first: Option<i64>, last: i64| {
        let mut result = json!({
            "t": (now_us + last) / 1_000, "t_us": now_us + last, "s": "ob.BTC_USDT.50",
            "u": last, "b": [[(45_700 + last).to_string(), "1"]], "a": [["47000", "1"]]
        });
        match first {
            Some(first) => result["U"] = json!(first),
            None => result["full"] = json!(true),
        }
        json!({"channel": "spot.obu", "event": "update", "result": result})
    };
    let first = frames([obu(None, 100), obu(Some(101), 102)]);
    let second = frames([obu(Some(103), 104), obu(None, 200), obu(Some(201), 202)]);
    let scripts = vec![(first, Hangup::Away), (second, Hangup::Drop)];
    let socket = runtime.block_on(reconnecting_socket(2, Pace::Now, scripts));
    let result = record(&socket.url, "3", &mut |root| {
        let rows = reconnect_books(&root.join("market_data/gate/spot/events/BTC_USDT"));
        let first = ["Snapshot [45800.0]", "L2Update []", "Snapshot []"];
        let second = ["Snapshot [45900.0]", "L2Update []", "Snapshot []"];
        assert_eq!(rows, [first, second].concat());
    });
    assert_gave_up(result, &socket, 3, "failed to connect");

    let subscribed = json!({"status": "success"});
    let mut control = frames([
        json!({"time": 1, "channel": "spot.obu", "event": "subscribe", "result": subscribed}),
        json!({"time": 1, "channel": "spot.pong", "event": "", "result": null}),
    ]);
    control.push(Message::Ping(Vec::new().into()));
    let trades = json!({"time": 1, "channel": "futures.trades", "event": "update", "result": []});
    let idle = (2, Hangup::Away, "closed by the venue");
    let controls = vec![vec![], control, frames([trades])];
    assert_idle_unhealthy(&runtime, idle, controls, |url| {
        record(url, "1", &mut |_| {})
    });
}

#[test]
fn a_category_recorder_connects_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(2, Vec::new()));
    with_gate(
        &runtime,
        "gate_category",
        &[
            json!({"category": "spot", "symbol": "BTC_USDT"}),
            json!({"category": "perp", "symbol": "BTC_USDT"}),
        ],
        &socket.url,
        Some("perp"),
        |_| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(socket.connections.load(Ordering::SeqCst), 1);
        },
    );
}

#[test]
fn refuses_perp_missing_or_mismatched_in_instrument_metadata() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(2, Vec::new()));

    // Missing from instrument-metadata.json, which lists every real Gate
    // perpetual: a made-up contract (NOTLISTED_USDT -> GATE.NOTLISTEDUSDTP)
    with_gate(
        &runtime,
        "gate_missing_meta",
        &[json!({"category": "perp", "symbol": "NOTLISTED_USDT"})],
        &socket.url,
        Some("perp"),
        |_| {
            let err = run_until_done(&runtime, run_from_env).expect_err("missing metadata");
            assert!(err.to_string().contains("GATE.NOTLISTEDUSDTP"), "{err:#}");
        },
    );

    // Mismatched multiplier (fake REST says 0.5, instrument-metadata.json says 0.01)
    with_gate(
        &runtime,
        "gate_mismatched_meta",
        &[json!({"category": "perp", "symbol": "ETH_USDT"})],
        &socket.url,
        Some("perp"),
        |_| {
            let err = run_until_done(&runtime, run_from_env).expect_err("mismatched metadata");
            assert!(err.to_string().contains("GATE.ETHUSDTP"), "{err:#}");
        },
    );
}

#[test]
fn records_and_replays_spot_and_perp_with_microsecond_venue_timestamps() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = chrono::Utc::now().timestamp_micros();
    let t1_us = now_us + 100;
    let t2_us = now_us + 200;
    let t2_pub_us = t2_us + 450;
    let t3_us = now_us + 300;
    let t3_pub_us = t3_us + 1_100;

    // Spot messages: snapshot (no top-level `event` or `time_us`), contiguous incremental, trade
    let spot_messages = vec![
        json!({
            "channel": "spot.obu",
            "result": {
                "t": t1_us / 1_000,
                "t_us": t1_us,
                "full": true,
                "s": "ob.BTC_USDT.50",
                "u": 100,
                "b": [["45800.0", "1.5"]],
                "a": [["45801.0", "2.0"]]
            }
        }),
        json!({
            "channel": "spot.obu",
            "event": "update",
            "time_us": t2_pub_us,
            "result": {
                "t": t2_us / 1_000,
                "t_us": t2_us,
                "s": "ob.BTC_USDT.50",
                "U": 101,
                "u": 102,
                "b": [["45800.5", "0.75"]],
                "a": []
            }
        }),
        json!({
            "channel": "spot.trades",
            "event": "update",
            "time_us": t3_pub_us,
            "result": {
                "id": 777,
                "currency_pair": "BTC_USDT",
                "side": "buy",
                "price": "45801.0",
                "amount": "0.25",
                "create_time_us": t3_us
            }
        }),
    ];
    let spot_socket = runtime.block_on(scripted_socket(2, spot_messages));

    with_gate(
        &runtime,
        "gate_spot_roundtrip",
        &[json!({"category": "spot", "symbol": "BTC_USDT"})],
        &spot_socket.url,
        Some("spot"),
        |root| {
            let market_data = root.join("market_data");
            let before_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() - 60_000_000_000) as u64;
            let _ = run_until_done(&runtime, run_from_env);
            let after_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() + 60_000_000_000) as u64;
            let files = segment_files(&market_data.join("gate/spot/events/BTC_USDT"));
            assert_eq!(files.len(), 1, "expected 1 spot segment");
            let raw = crate::test_env::archived_rows(&files[0]);
            assert!(raw[0]["firstUpdateId"].is_null());
            assert_eq!(raw[1]["firstUpdateId"], 101);
            assert_eq!(raw[1]["sourceSequence"], 102);
            assert!(raw[2]["firstUpdateId"].is_null());
            let def: gate::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(def.instrument, "GATE.BTCUSDT");
            assert_eq!(def.contract_value, None);

            // Verify outer publish timestamps were preserved in eventTimestampNs.
            let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let event_ts: Vec<Option<i64>> = reader
                .map(|row| {
                    let apache_avro::types::Value::Record(fields) = row.unwrap() else {
                        panic!("expected Avro record");
                    };
                    let val = &fields
                        .iter()
                        .find(|(k, _)| k == "eventTimestampNs")
                        .expect("eventTimestampNs field")
                        .1;
                    match val {
                        apache_avro::types::Value::Union(0, _) => None,
                        apache_avro::types::Value::Union(1, inner) => match **inner {
                            apache_avro::types::Value::Long(v) => Some(v),
                            ref other => {
                                panic!("unexpected eventTimestampNs union value: {other:?}")
                            }
                        },
                        other => panic!("unexpected eventTimestampNs value: {other:?}"),
                    }
                })
                .collect();
            assert_eq!(
                event_ts,
                vec![None, Some(t2_pub_us * 1_000), Some(t3_pub_us * 1_000)]
            );

            let replay = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = replay
                .load_packets(&InstrumentId::from("GATE.BTCUSDT"), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            assert!(updates.len() >= 3, "expected snapshot, delta, and trade");
            assert_eq!(
                updates[0].header.venue_timestamp_ns,
                Some((t1_us * 1_000) as u64)
            );
            let trade = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                        Some((u.header.venue_timestamp_ns, t))
                    }
                    _ => None,
                })
                .expect("trade update");
            assert_eq!(trade.0, Some((t3_us * 1_000) as u64));
            assert_eq!(trade.1.side, Side::Buy);
            assert_eq!(trade.1.price, 45801.0);
            assert!((trade.1.size - 0.25).abs() < 1e-12);
        },
    );

    // Perp messages: snapshot (1000 contracts), signed-negative sell trade (-50 contracts -> 0.005 BTC)
    let perp_messages = vec![
        json!({
            "channel": "futures.obu",
            "event": "update",
            "result": {
                "t": t1_us / 1_000,
                "t_us": t1_us,
                "full": true,
                "s": "ob.BTC_USDT.50",
                "u": 500,
                "b": [["45800.0", "1000"]],
                "a": [["45800.5", "2000"]]
            }
        }),
        json!({
            "channel": "futures.trades",
            "event": "update",
            "result": [{
                "id": 999,
                "contract": "BTC_USDT",
                "size": -50,
                "price": "45800.0",
                "create_time_us": t2_us
            }]
        }),
    ];
    let perp_socket = runtime.block_on(scripted_socket(2, perp_messages));

    with_gate(
        &runtime,
        "gate_perp_roundtrip",
        &[json!({"category": "perp", "symbol": "BTC_USDT"})],
        &perp_socket.url,
        Some("perp"),
        |root| {
            let market_data = root.join("market_data");
            let before_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() - 60_000_000_000) as u64;
            let _ = run_until_done(&runtime, run_from_env);
            let after_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() + 60_000_000_000) as u64;
            let files = segment_files(&market_data.join("gate/perp/events/BTC_USDT"));
            assert_eq!(files.len(), 1, "expected 1 perp segment");
            let def: gate::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(def.instrument, "GATE.BTCUSDTP");
            assert_eq!(def.contract_value.as_deref(), Some("0.0001"));

            let replay = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = replay
                .load_packets(&InstrumentId::from("GATE.BTCUSDTP"), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            let snapshot = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => Some(s),
                    _ => None,
                })
                .expect("snapshot update");
            // 1000 contracts * 0.0001 = 0.1 BTC
            assert!((snapshot.bids[0].quantity() - 0.1).abs() < 1e-12);
            assert!((snapshot.asks[0].quantity() - 0.2).abs() < 1e-12);

            let trade = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                        Some((u.header.venue_timestamp_ns, t))
                    }
                    _ => None,
                })
                .expect("trade update");
            assert_eq!(trade.0, Some((t2_us * 1_000) as u64));
            assert_eq!(trade.1.side, Side::Sell);
            // 50 contracts * 0.0001 = 0.005 BTC
            assert!((trade.1.size - 0.005).abs() < 1e-12);
        },
    );
}

#[test]
fn sequence_gap_invalidates_book_and_resubscribes() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = chrono::Utc::now().timestamp_micros();

    // Custom local WS server that verifies unsubscribe + subscribe frames on gap,
    // sends an unsynced incremental update in between, and then sends the resynced snapshot.
    let (ws_url, resub_rx) = runtime.block_on(async {
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (tx, rx) = tokio::sync::oneshot::channel::<Vec<String>>();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            // Read initial 2 subscribe frames (obu + trades)
            for _ in 0..2 {
                let _ = ws.next().await;
            }
            // 1. Initial snapshot at u=10
            let snap1 = json!({
                "channel": "spot.obu",
                "result": {
                    "t_us": now_us,
                    "full": true,
                    "s": "ob.BTC_USDT.50",
                    "u": 10,
                    "b": [["45000.0", "1.0"]],
                    "a": [["45001.0", "1.0"]]
                }
            });
            ws.send(Message::Text(snap1.to_string().into()))
                .await
                .unwrap();
            // 2. Gap: U=15 > 10 + 1 -> invalidates book and queues unsubscribe + subscribe
            let gap = json!({
                "channel": "spot.obu",
                "event": "update",
                "result": {
                    "t_us": now_us + 20_000,
                    "s": "ob.BTC_USDT.50",
                    "U": 15,
                    "u": 16,
                    "b": [["44999.0", "2.0"]],
                    "a": []
                }
            });
            ws.send(Message::Text(gap.to_string().into()))
                .await
                .unwrap();
            // 3. Unsynced incremental arriving before the fresh snapshot -> must be dropped
            let unsynced = json!({
                "channel": "spot.obu",
                "event": "update",
                "result": {
                    "t_us": now_us + 30_000,
                    "s": "ob.BTC_USDT.50",
                    "U": 17,
                    "u": 18,
                    "b": [["44998.0", "5.0"]],
                    "a": []
                }
            });
            ws.send(Message::Text(unsynced.to_string().into()))
                .await
                .unwrap();

            // Read the unsubscribe + subscribe frames sent by the recorder (skip any ping)
            let mut seen = Vec::new();
            while seen.len() < 2 {
                if let Some(Ok(Message::Text(txt))) = ws.next().await {
                    let s = txt.to_string();
                    if s.contains("spot.obu") {
                        seen.push(s);
                    }
                } else {
                    break;
                }
            }
            let _ = tx.send(seen);

            // 4. Fresh snapshot at u=20 after resubscribe + contiguous delta u=21
            let snap2 = json!({
                "channel": "spot.obu",
                "result": {
                    "t_us": now_us + 40_000,
                    "full": true,
                    "s": "ob.BTC_USDT.50",
                    "u": 20,
                    "b": [["45002.0", "3.0"]],
                    "a": [["45003.0", "4.0"]]
                }
            });
            ws.send(Message::Text(snap2.to_string().into()))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let delta = json!({
                "channel": "spot.obu",
                "event": "update",
                "result": {
                    "t_us": now_us + 90_000,
                    "s": "ob.BTC_USDT.50",
                    "U": 21,
                    "u": 21,
                    "b": [["45002.5", "1.25"]],
                    "a": []
                }
            });
            ws.send(Message::Text(delta.to_string().into()))
                .await
                .unwrap();
            let _ = ws.send(Message::Close(None)).await;
        });
        (url, rx)
    });

    with_gate(
        &runtime,
        "gate_seq_gap",
        &[json!({"category": "spot", "symbol": "BTC_USDT"})],
        &ws_url,
        Some("spot"),
        |root| {
            let market_data = root.join("market_data");
            let before_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() - 60_000_000_000) as u64;
            let _ = run_until_done(&runtime, run_from_env);
            let after_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() + 60_000_000_000) as u64;

            let resub_frames = runtime.block_on(resub_rx).unwrap();
            assert_eq!(resub_frames.len(), 2, "expected unsubscribe + subscribe");
            assert!(
                resub_frames[0].contains("\"unsubscribe\""),
                "{resub_frames:?}"
            );
            assert!(
                resub_frames[1].contains("\"subscribe\""),
                "{resub_frames:?}"
            );

            let replay = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = replay
                .load_packets(&InstrumentId::from("GATE.BTCUSDT"), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            let snapshots: Vec<_> = updates
                .iter()
                .filter_map(|u| match &u.payload {
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => {
                        Some((u.header.timestamp_ns, s))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                snapshots.len(),
                3,
                "expected initial + empty unseed marker + resynced snapshot"
            );
            assert!(
                snapshots[1].1.bids.is_empty() && snapshots[1].1.asks.is_empty(),
                "expected empty snapshot unseed marker on sequence gap"
            );
            assert_eq!(snapshots[2].1.bids[0].price, 45002.0);
            // Only the contiguous delta u=21 after snap2 should be archived; neither gap nor unsynced
            let deltas: Vec<_> = updates
                .iter()
                .filter(|u| matches!(u.payload, MarketDataUpdatePayload::Level(_)))
                .collect();
            assert_eq!(
                deltas.len(),
                1,
                "gapped and unsynced incrementals must not be archived"
            );

            // Mid-recording replay seeding: start strictly after snap2's receive time
            // and verify seeds_from_snapshot rewinds to include snap2 before the delta.
            let mid_start = snapshots[2].0 + 1;
            let seeded_packets = replay
                .load_packets(&InstrumentId::from("GATE.BTCUSDT"), mid_start, after_ns)
                .unwrap();
            let seeded_updates: Vec<_> = seeded_packets.iter().flat_map(|p| p.updates()).collect();
            assert!(
                matches!(
                    seeded_updates.first().map(|u| &u.payload),
                    Some(MarketDataUpdatePayload::Snapshot(
                        SnapshotUpdate::BookSnapshot(s)
                    )) if s.bids[0].price == 45002.0
                ),
                "mid-recording replay should seed from snap2"
            );
        },
    );
}

async fn scripted_frames(expect_requests: usize, frames: Vec<Message>) -> String {
    use tokio::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        for _ in 0..expect_requests {
            let _ = ws.next().await;
        }
        for frame in frames {
            ws.send(frame).await.unwrap();
        }
        let _ = ws.send(Message::Close(None)).await;
    });
    url
}

#[test]
fn records_and_replays_sbe_spot_and_perp() {
    use crate::gate::sbe::test_encode::{encode_futures_trades, encode_obu, encode_spot_trade};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Simulate a wait longer than the production lookback without sleeping.
    let now_us = (chrono::Utc::now() - chrono::Duration::seconds(10)).timestamp_micros();
    let t1_us = now_us + 100;
    let t1_pub_us = t1_us + 300;
    let t2_us = now_us + 200;
    let t2_pub_us = t2_us + 450;
    let t3_us = now_us + 300;
    let t3_pub_us = t3_us + 600;

    let spot_frames = vec![
        Message::Text(
            json!({
                "time": now_us / 1_000_000,
                "channel": "spot.obu",
                "event": "subscribe",
                "result": {"status": "success"}
            })
            .to_string()
            .into(),
        ),
        Message::Binary(
            encode_obu(
                1,
                1,
                t1_pub_us,
                2, // Update
                t1_us,
                true,
                0,
                100,
                -3,
                -8,
                &[(45_800_000, 150_000_000)],
                &[(45_801_000, 200_000_000)],
                "spot.obu",
                "ob.BTC_USDT.50",
            )
            .into(),
        ),
        Message::Binary(
            encode_obu(
                1,
                1,
                t2_pub_us,
                2,
                t2_us,
                false,
                101,
                102,
                -3,
                -8,
                &[(45_800_500, 75_000_000)],
                &[],
                "spot.obu",
                "ob.BTC_USDT.50",
            )
            .into(),
        ),
        Message::Binary(
            encode_spot_trade(
                1,
                1,
                t3_pub_us,
                2,
                -3,
                -8,
                777,
                t3_us,
                t3_us,
                1, // BUY
                45_801_000,
                25_000_000,
                None,
                "spot.trades",
                "BTC_USDT",
            )
            .into(),
        ),
    ];
    let spot_url = runtime.block_on(scripted_frames(2, spot_frames));

    with_gate(
        &runtime,
        "gate_sbe_spot_roundtrip",
        &[json!({"category": "spot", "symbol": "BTC_USDT"})],
        &spot_url,
        Some("spot"),
        |root| {
            let market_data = root.join("market_data");
            let before_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() - 60_000_000_000) as u64;
            let _ = run_until_done(&runtime, run_from_env);
            let after_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() + 60_000_000_000) as u64;
            let files = segment_files(&market_data.join("gate/spot/events/BTC_USDT"));
            assert_eq!(files.len(), 1, "expected 1 spot SBE segment");

            let event_ts = read_event_timestamps(&files[0]);
            assert_eq!(
                event_ts,
                vec![
                    Some(t1_pub_us * 1_000),
                    Some(t2_pub_us * 1_000),
                    Some(t3_pub_us * 1_000),
                ]
            );

            let replay = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = replay
                .load_packets(&InstrumentId::from("GATE.BTCUSDT"), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            assert!(
                updates.len() >= 3,
                "expected snapshot, incremental update, and trade"
            );
            assert_eq!(
                updates[0].header.venue_timestamp_ns,
                Some((t1_us * 1_000) as u64)
            );
            let spot_inc = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::Level(monte_engine::LevelUpdate::BookUpdate(
                        change,
                    )) => Some((u.header.venue_timestamp_ns, change.price, change.qty_after)),
                    MarketDataUpdatePayload::Level(
                        monte_engine::LevelUpdate::MultiLevelBookUpdate(batch),
                    ) => Some((
                        u.header.venue_timestamp_ns,
                        batch.updates[0].price,
                        batch.updates[0].qty_after,
                    )),
                    _ => None,
                })
                .expect("spot SBE incremental update");
            assert_eq!(spot_inc.0, Some((t2_us * 1_000) as u64));
            assert!((spot_inc.1 - 45800.5).abs() < 1e-12);
            assert!((spot_inc.2 - 0.75).abs() < 1e-12);

            let trade = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                        Some((u.header.venue_timestamp_ns, t))
                    }
                    _ => None,
                })
                .expect("spot SBE trade update");
            assert_eq!(trade.0, Some((t3_us * 1_000) as u64));
            assert_eq!(trade.1.side, Side::Buy);
            assert_eq!(trade.1.price, 45801.0);
            assert!((trade.1.size - 0.25).abs() < 1e-12);
        },
    );

    let perp_frames = vec![
        Message::Binary(
            encode_obu(
                1,
                1,
                t1_pub_us,
                3, // All (futures initial full snapshot)
                t1_us,
                true,
                0,
                500,
                -3,
                -2,
                &[(45_800_000, 100_000)],
                &[(45_800_500, 200_000)],
                "futures.obu",
                "ob.BTC_USDT.50",
            )
            .into(),
        ),
        Message::Binary(
            encode_obu(
                1,
                1,
                t2_pub_us,
                2, // Update
                t2_us,
                false,
                501,
                502,
                -3,
                -2,
                &[(45_800_200, 25_000)], // 250 contracts * 0.0001 = 0.025 BTC
                &[],
                "futures.obu",
                "ob.BTC_USDT.50",
            )
            .into(),
        ),
        Message::Binary(
            encode_futures_trades(
                1,
                1,
                t3_pub_us,
                2, // Update
                -3,
                -2,
                &[(t3_us, 999, -5_000, 45_800_000)],
                "futures.trades",
                "BTC_USDT",
            )
            .into(),
        ),
    ];
    let perp_url = runtime.block_on(scripted_frames(2, perp_frames));

    with_gate(
        &runtime,
        "gate_sbe_perp_roundtrip",
        &[json!({"category": "perp", "symbol": "BTC_USDT"})],
        &perp_url,
        Some("perp"),
        |root| {
            let market_data = root.join("market_data");
            let before_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() - 60_000_000_000) as u64;
            let _ = run_until_done(&runtime, run_from_env);
            let after_ns =
                (chrono::Utc::now().timestamp_nanos_opt().unwrap() + 60_000_000_000) as u64;
            let files = segment_files(&market_data.join("gate/perp/events/BTC_USDT"));
            assert_eq!(files.len(), 1, "expected 1 perp SBE segment");

            assert_eq!(
                read_event_timestamps(&files[0]),
                vec![
                    Some(t1_pub_us * 1_000),
                    Some(t2_pub_us * 1_000),
                    Some(t3_pub_us * 1_000),
                ]
            );

            let replay = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = replay
                .load_packets(&InstrumentId::from("GATE.BTCUSDTP"), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            let (snap_ts, snapshot) = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => {
                        Some((u.header.venue_timestamp_ns, s))
                    }
                    _ => None,
                })
                .expect("perp SBE snapshot update");
            assert_eq!(snap_ts, Some((t1_us * 1_000) as u64));
            // 1000 contracts * 0.0001 = 0.1 BTC
            assert!((snapshot.bids[0].quantity() - 0.1).abs() < 1e-12);
            assert!((snapshot.asks[0].quantity() - 0.2).abs() < 1e-12);

            let perp_inc = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::Level(monte_engine::LevelUpdate::BookUpdate(
                        change,
                    )) => Some((u.header.venue_timestamp_ns, change.price, change.qty_after)),
                    MarketDataUpdatePayload::Level(
                        monte_engine::LevelUpdate::MultiLevelBookUpdate(batch),
                    ) => Some((
                        u.header.venue_timestamp_ns,
                        batch.updates[0].price,
                        batch.updates[0].qty_after,
                    )),
                    _ => None,
                })
                .expect("perp SBE incremental update");
            assert_eq!(perp_inc.0, Some((t2_us * 1_000) as u64));
            assert!((perp_inc.1 - 45800.2).abs() < 1e-12);
            // 250 contracts * 0.0001 = 0.025 BTC
            assert!((perp_inc.2 - 0.025).abs() < 1e-12);

            let trade = updates
                .iter()
                .find_map(|u| match &u.payload {
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                        Some((u.header.venue_timestamp_ns, t))
                    }
                    _ => None,
                })
                .expect("perp SBE trade update");
            assert_eq!(trade.0, Some((t3_us * 1_000) as u64));
            assert_eq!(trade.1.side, Side::Sell);
            // 50 contracts * 0.0001 = 0.005 BTC
            assert!((trade.1.size - 0.005).abs() < 1e-12);
        },
    );
}

fn read_event_timestamps(path: &std::path::Path) -> Vec<Option<i64>> {
    let reader = apache_avro::Reader::new(std::fs::File::open(path).unwrap()).unwrap();
    reader
        .map(|row| {
            let apache_avro::types::Value::Record(fields) = row.unwrap() else {
                panic!("expected Avro record");
            };
            match &fields
                .iter()
                .find(|(k, _)| k == "eventTimestampNs")
                .unwrap()
                .1
            {
                apache_avro::types::Value::Union(0, _) => None,
                apache_avro::types::Value::Union(1, inner) => match **inner {
                    apache_avro::types::Value::Long(v) => Some(v),
                    ref other => panic!("unexpected union value: {other:?}"),
                },
                other => panic!("unexpected value: {other:?}"),
            }
        })
        .collect()
}

#[test]
fn parse_binary_delegates_utf8_json_frames() {
    let err_json =
        br#"{"channel":"spot.obu","event":"subscribe","error":{"code":2,"message":"bad pair"}}"#;
    assert!(matches!(
        GateVenue::parse_binary("spot", err_json).unwrap(),
        ParsedMessage::Error(_)
    ));
}

#[test]
fn live_trades_keep_their_venue_time() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    let now_us = chrono::Utc::now().timestamp_micros();
    let trades = |rows: &[(i64, i64)]| {
        let rows: Vec<_> = rows
            .iter()
            .map(|(id, us)| {
                json!({"id": id, "contract": "BTC_USDT", "size": 50, "price": "45800.0",
                    "create_time_us": now_us + us})
            })
            .collect();
        json!({"channel": "futures.trades", "event": "update", "result": rows})
    };
    let batches = vec![vec![trades(&[(1, 0), (2, 1)])], vec![trades(&[(3, 1)])]];
    let ws_url = runtime.block_on(batched_socket(2, batches));
    let (nats_url, payloads) = capturing_nats();
    let vars = [
        ("GATE_REST_URL", Some(rest_url.as_str())),
        ("GATE_WS_URL", Some(ws_url.as_str())),
        ("GATE_SPOT_WS_URL", None),
        ("GATE_PERP_WS_URL", None),
        ("GATE_OBU_DEPTH", None),
        ("GATE_CATEGORY", Some("perp")),
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
    ];
    let markets = [json!({"category": "perp", "symbol": "BTC_USDT"})];
    with_recorder_env("gate_live_trade_time", &markets, &vars, |root| {
        let _ = run_until_done(&runtime, run_from_env);
        assert_live_matches_archive(&payloads, &root.join("market_data"), "GATE.BTCUSDTP");
    });
}
