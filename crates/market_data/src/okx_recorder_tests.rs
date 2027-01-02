//! The OKX recorder end to end, against a fake instruments API and websocket.

use super::*;
use crate::test_env::{
    run_until_done, scripted_socket, segment_definition, segment_files, serve_json,
    with_recorder_env,
};
use std::sync::atomic::Ordering;

/// Rows trimmed from the live listings: two markets recorded before
/// definitions, one recorded since (`DOGE-USDT`), a made-up swap
/// `NOTLISTED-USDT-SWAP` that `instrument-metadata.json` has no entry for
/// (it lists every real one), and `ETH-USDT-SWAP` at a contract value
/// `instrument-metadata.json` does not hold.
fn instruments_response(target: &str) -> (u16, JsonValue) {
    let swap = |inst_id: &str, ccy: &str, ct_val: &str| {
        json!({
            "instType": "SWAP", "instId": inst_id, "baseCcy": "", "quoteCcy": "",
            "ctType": "linear", "ctVal": ct_val, "ctMult": "1", "ctValCcy": ccy,
            "settleCcy": "USDT", "tickSz": "0.00001", "lotSz": "1", "state": "live"
        })
    };
    let data = if target == "/api/v5/public/instruments?instType=SWAP" {
        json!([
            swap("BTC-USDT-SWAP", "BTC", "0.01"),
            swap("NOTLISTED-USDT-SWAP", "NOTLISTED", "1000"),
            swap("ETH-USDT-SWAP", "ETH", "1")
        ])
    } else if target == "/api/v5/public/instruments?instType=SPOT" {
        let spot = |inst_id: &str, base: &str| {
            json!({
                "instType": "SPOT", "instId": inst_id, "baseCcy": base, "quoteCcy": "USDT",
                "ctType": "", "ctVal": "", "ctMult": "", "ctValCcy": "", "settleCcy": "",
                "tickSz": "0.1", "lotSz": "0.00000001", "state": "live"
            })
        };
        json!([spot("BTC-USDT", "BTC"), spot("DOGE-USDT", "DOGE")])
    } else {
        return (404, json!({"code": "404", "msg": target}));
    };
    (200, json!({"code": "0", "msg": "", "data": data}))
}

fn entries(inst_ids: &[&str]) -> Vec<JsonValue> {
    inst_ids
        .iter()
        .map(|inst_id| json!({ "inst_id": inst_id }))
        .collect()
}

/// A `books` snapshot for `inst_id`, timestamped now.
fn book(inst_id: &str) -> JsonValue {
    json!({
        "arg": {"channel": "books", "instId": inst_id},
        "action": "snapshot",
        "data": [{
            "asks": [["0.2001", "3", "0", "1"]],
            "bids": [["0.2", "2", "0", "1"]],
            "ts": chrono::Utc::now().timestamp_millis().to_string(),
            "seqId": 7
        }]
    })
}

/// Run `body` with the fake instruments API, `inst_ids` recorded, the
/// websocket at `ws_url`, and `category` as `OKX_CATEGORY`.
fn with_okx(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    inst_ids: &[&str],
    ws_url: &str,
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    with_okx_vars(runtime, name, inst_ids, ws_url, category, &[], body);
}

/// [`with_okx`], then `vars` set over its own.
pub(super) fn with_okx_vars(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    inst_ids: &[&str],
    ws_url: &str,
    category: Option<&str>,
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(|target, _| instruments_response(target)));
    with_recorder_env(
        name,
        &entries(inst_ids),
        &[
            ("OKX_REST_URL", Some(rest_url.as_str())),
            ("OKX_WS_URL", Some(ws_url)),
            ("OKX_BOOK_CHANNEL", None),
            ("BOOK_CHANNEL", None),
            ("OKX_CATEGORY", category),
            ("OKX_API_KEY", None),
            ("OKX_API_SECRET", None),
            ("OKX_API_PASSPHRASE", None),
        ]
        .into_iter()
        .chain(vars.iter().copied())
        .collect::<Vec<_>>(),
        body,
    );
}

/// One category's connection closing must end the process, not just that
/// category's loop, or the other keeps the process alive.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(1, Vec::new()));
    with_okx(
        &runtime,
        "okx_close",
        &["BTC-USDT", "BTC-USDT-SWAP"],
        &socket.url,
        None,
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "websocket closed by the venue",
            )
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(1, Vec::new()));
    with_okx(
        &runtime,
        "okx_category",
        &["BTC-USDT-SWAP"],
        &socket.url,
        Some("perp"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(
                socket.connections.load(Ordering::SeqCst),
                2,
                "fast + deep for swap only; spot is another unit's"
            );
            let venue = root.join("market_data").join("okx");
            assert!(venue.join("swap").join(".writer.lock").exists());
            assert!(!venue.join("spot").exists(), "nothing written for spot");
        },
    );
}

/// The host lists only the instrument ID; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. The market then replays by that name with no sidecar, its sizes
/// scaled by its `instrument-metadata.json` entry: none for spot, which sizes
/// in the base, and the contract value for a swap.
#[test]
fn a_recorded_market_replays_by_its_name_in_base_units() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (inst_id, category, dir, instrument, sizes) in [
        ("DOGE-USDT", "spot", "spot", "OKX.DOGEUSDT", ("2.0", "3.0")),
        (
            "BTC-USDT-SWAP",
            "perp",
            "swap",
            "OKX.BTCUSDTP",
            ("0.02", "0.03"),
        ),
    ] {
        let socket = runtime.block_on(scripted_socket(1, vec![book(inst_id)]));
        with_okx(
            &runtime,
            "okx_definition",
            &[inst_id],
            &socket.url,
            Some(category),
            |root| {
                let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
                run_until_done(&runtime, run_from_env).expect_err("closed");
                let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

                let market_data = root.join("market_data");
                let files = segment_files(
                    &market_data
                        .join("okx")
                        .join(dir)
                        .join("events")
                        .join(inst_id),
                );
                assert_eq!(files.len(), 1, "{files:?}");
                let definition: okx::MarketDefinition = segment_definition(&files[0]);
                assert_eq!(definition.instrument, instrument);
                let reader = apache_avro::Reader::new(fs_file(&files[0])).unwrap();
                assert_eq!(reader.user_metadata()["instrument"], instrument.as_bytes());

                let reader =
                    crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
                let packets = reader
                    .load_packets(
                        &monte_core::InstrumentId::from(instrument),
                        before_ns as u64,
                        after_ns as u64,
                    )
                    .unwrap();
                assert_eq!(packets.len(), 1, "the one book");
                let debug = format!("{:?}", packets[0]);
                // 2 and 3 of the base, or of contracts of 0.01 BTC.
                assert!(
                    debug.contains(sizes.0) && debug.contains(sizes.1),
                    "{instrument}: {debug}"
                );
            },
        );
    }
}

fn fs_file(path: &std::path::Path) -> std::fs::File {
    std::fs::File::open(path).unwrap()
}

#[test]
fn unlisted_repeated_and_other_category_entries_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (inst_ids, category, error) in [
        (
            &["BTC-USDT", "NOPE-USDT"][..],
            None,
            "OKX lists no SPOT instrument NOPE-USDT",
        ),
        (&["BTC-USDT", "BTC-USDT"], None, "listed twice"),
        // Replay and live consumers could not scale these swaps' sizes.
        (
            &["NOTLISTED-USDT-SWAP"],
            None,
            r#"add "OKX.NOTLISTEDUSDTP": {"quantity_multiplier": 1000}"#,
        ),
        (
            &["ETH-USDT-SWAP"],
            None,
            "contracts of 1 base units but instrument-metadata.json says 0.1",
        ),
        (
            &["BTC-USDT-SWAP", "BTC-USDT"],
            Some("perp"),
            "OKX_CATEGORY=swap records no spot",
        ),
    ] {
        with_okx(
            &runtime,
            "okx_refused",
            inst_ids,
            "ws://unused",
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // An instrument ID of ours is not an OKX instrument ID.
    with_okx(
        &runtime,
        "okx_ids",
        &["BTC-USDT"],
        "ws://unused",
        None,
        |root| {
            crate::test_env::write_recorded_instruments(root, &["OKX.BTCUSDT"]);
            assert!(runtime.block_on(Config::from_env()).is_err());
        },
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_okx(
        &runtime,
        "okx_reload",
        &["BTC-USDT", "BTC-USDT-SWAP"],
        "ws://unused",
        None,
        |_| {
            let (config, _) = crate::test_env::startup_and_reload(
                || runtime.block_on(Config::from_env()),
                |config| &config.data_dir,
            );
            let names: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.instrument_symbol.as_str())
                .collect();
            assert_eq!(names, ["BTCUSDT", "BTCUSDTP"]);
        },
    );
}

/// Book snapshots and updates older than `min_event_timestamp_ns` must not be
/// dropped, while stale trades older than the lookback are still filtered.
#[test]
fn book_messages_older_than_lookback_are_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = (chrono::Utc::now().timestamp_millis() - 3_600_000).to_string();
    let old_update_ms = (chrono::Utc::now().timestamp_millis() - 3_599_900).to_string();
    let snapshot = json!({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": "snapshot",
        "data": [{
            "asks": [["50001", "3", "0", "1"]],
            "bids": [["50000", "2", "0", "1"]],
            "ts": old_ms,
            "seqId": 7
        }]
    });
    let update = json!({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": "update",
        "data": [{
            "asks": [],
            "bids": [["50000", "4", "0", "1"]],
            "ts": old_update_ms,
            "seqId": 8
        }]
    });
    let stale_trade = json!({
        "arg": {"channel": "trades", "instId": "BTC-USDT-SWAP"},
        "data": [{
            "instId": "BTC-USDT-SWAP",
            "tradeId": "1",
            "px": "50000.5",
            "sz": "1",
            "side": "buy",
            "ts": old_ms
        }]
    });
    let socket = runtime.block_on(scripted_socket(1, vec![snapshot, update, stale_trade]));
    with_okx(
        &runtime,
        "okx_lookback",
        &["BTC-USDT-SWAP"],
        &socket.url,
        Some("perp"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let files = segment_files(&root.join("market_data/okx/swap/events/BTC-USDT-SWAP"));
            assert_eq!(files.len(), 1, "{files:?}");
            let event_types = crate::test_env::segment_event_types(&files[0]);
            assert_eq!(
                event_types,
                vec!["Snapshot".to_string(), "L2Update".to_string()],
                "book snapshot and update must be kept even when older than the lookback, while stale trade is dropped"
            );
        },
    );
}

/// Decoded book row read from an archived OKX Avro segment for assertions.
#[derive(Debug, PartialEq)]
struct ArchivedBookRow {
    event_type: String,
    source_sequence: Option<i64>,
    bids: Vec<(f64, f64)>,
    asks: Vec<(f64, f64)>,
    changes: Vec<(String, f64, f64)>,
}

fn avro_levels(value: &apache_avro::types::Value) -> Vec<(f64, f64)> {
    let apache_avro::types::Value::Array(items) = value else {
        panic!("expected level array, got {value:?}");
    };
    items
        .iter()
        .map(|item| {
            let apache_avro::types::Value::Record(fields) = item else {
                panic!("expected level record, got {item:?}");
            };
            let f64_field = |name: &str| match fields.iter().find(|(n, _)| n == name).unwrap().1 {
                apache_avro::types::Value::Double(v) => v,
                ref other => panic!("expected double for {name}, got {other:?}"),
            };
            (f64_field("price"), f64_field("size"))
        })
        .collect()
}

fn avro_changes(value: &apache_avro::types::Value) -> Vec<(String, f64, f64)> {
    let apache_avro::types::Value::Array(items) = value else {
        panic!("expected changes array, got {value:?}");
    };
    items
        .iter()
        .map(|item| {
            let apache_avro::types::Value::Record(fields) = item else {
                panic!("expected change record, got {item:?}");
            };
            let side = match &fields.iter().find(|(n, _)| n == "side").unwrap().1 {
                apache_avro::types::Value::Enum(_, label) => label.clone(),
                other => panic!("expected side enum, got {other:?}"),
            };
            let f64_field = |name: &str| match fields.iter().find(|(n, _)| n == name).unwrap().1 {
                apache_avro::types::Value::Double(v) => v,
                ref other => panic!("expected double for {name}, got {other:?}"),
            };
            (side, f64_field("price"), f64_field("size"))
        })
        .collect()
}

fn read_archived_book_rows(path: &std::path::Path) -> Vec<ArchivedBookRow> {
    let reader = apache_avro::Reader::new(fs_file(path)).unwrap();
    reader
        .map(|row| match row.unwrap() {
            apache_avro::types::Value::Record(fields) => {
                let event_type = fields
                    .iter()
                    .find(|(n, _)| n == "eventType")
                    .and_then(|(_, v)| match v {
                        apache_avro::types::Value::Enum(_, label) => Some(label.clone()),
                        _ => None,
                    })
                    .unwrap();
                let source_sequence =
                    fields
                        .iter()
                        .find(|(n, _)| n == "sourceSequence")
                        .and_then(|(_, v)| match v {
                            apache_avro::types::Value::Union(_, inner) => match inner.as_ref() {
                                apache_avro::types::Value::Long(n) => Some(*n),
                                _ => None,
                            },
                            _ => None,
                        });
                let payload_fields = fields
                    .iter()
                    .find(|(n, _)| n == "payload")
                    .and_then(|(_, v)| match v {
                        apache_avro::types::Value::Union(_, inner) => match inner.as_ref() {
                            apache_avro::types::Value::Record(pf) => Some(pf),
                            _ => None,
                        },
                        _ => None,
                    })
                    .unwrap();
                let (bids, asks, changes) = match event_type.as_str() {
                    "Snapshot" => (
                        avro_levels(&payload_fields.iter().find(|(n, _)| n == "bids").unwrap().1),
                        avro_levels(&payload_fields.iter().find(|(n, _)| n == "asks").unwrap().1),
                        Vec::new(),
                    ),
                    "L2Update" => (
                        Vec::new(),
                        Vec::new(),
                        avro_changes(
                            &payload_fields
                                .iter()
                                .find(|(n, _)| n == "changes")
                                .unwrap()
                                .1,
                        ),
                    ),
                    _ => (Vec::new(), Vec::new(), Vec::new()),
                };
                ArchivedBookRow {
                    event_type,
                    source_sequence,
                    bids,
                    asks,
                    changes,
                }
            }
            other => panic!("expected record, got {other:?}"),
        })
        .collect()
}

/// Interactive fake OKX WS server that records every client JSON frame and
/// lets the test script replies (login acks, book/bbo frames, resubscribe acks).
async fn interactive_okx_socket(
    handler: impl FnOnce(
        tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
    + Send
    + 'static,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        handler(ws).await;
    });
    url
}

/// Interactive fake OKX WS server for split fast/deep connections (`books`
/// default mode): accepts both lanes, routes each by its initial subscribe
/// frame (`books` -> deep, `bbo-tbt`/`trades` -> fast), and hands both sockets
/// and their subscribe frames to `handler`.
async fn interactive_okx_split_socket(
    handler: impl FnOnce(
        tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        JsonValue,
        tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        JsonValue,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
    + Send
    + 'static,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut fast = None;
        let mut deep = None;
        for _ in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let sub = recv_client_json(&mut ws).await;
            let is_deep = sub["args"]
                .as_array()
                .unwrap()
                .iter()
                .any(|arg| arg["channel"].as_str() == Some("books"));
            if is_deep {
                deep = Some((ws, sub));
            } else {
                fast = Some((ws, sub));
            }
        }
        let (fast_ws, fast_sub) = fast.expect("fast lane connected");
        let (deep_ws, deep_sub) = deep.expect("deep lane connected");
        handler(fast_ws, fast_sub, deep_ws, deep_sub).await;
    });
    url
}

/// Wait until the recorder has handled every frame sent on `ws` so far. It
/// handles a lane's frames in order, so its pong follows them.
async fn until_read(ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) {
    ws.send(Message::Ping(b"read".to_vec().into()))
        .await
        .unwrap();
    loop {
        match ws.next().await.expect("the recorder is connected").unwrap() {
            Message::Pong(payload) if payload == b"read".as_slice() => return,
            Message::Text(text) => assert_eq!(text.as_str(), "ping"),
            _ => {}
        }
    }
}

async fn recv_client_json(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
) -> JsonValue {
    while let Some(frame) = ws.next().await {
        if let Message::Text(text) = frame.unwrap() {
            if text.as_str() == "ping" {
                continue;
            }
            return serde_json::from_str(&text).unwrap();
        }
    }
    panic!("client closed websocket before sending expected JSON frame");
}

#[test]
fn public_books_subscribes_to_bbo_tbt_and_arbitrates_touch_over_books() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let captured_fast_sub = std::sync::Arc::new(std::sync::Mutex::new(None::<JsonValue>));
    let captured_deep_sub = std::sync::Arc::new(std::sync::Mutex::new(None::<JsonValue>));
    let fast_slot = captured_fast_sub.clone();
    let deep_slot = captured_deep_sub.clone();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let ws_url = runtime.block_on(interactive_okx_split_socket(
        move |mut fast_ws, fast_sub, mut deep_ws, deep_sub| {
            Box::pin(async move {
                *fast_slot.lock().unwrap() = Some(fast_sub);
                *deep_slot.lock().unwrap() = Some(deep_sub);

                // Initial 100 ms `books` snapshot at seqId=100 on deep lane
                deep_ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "books", "instId": "BTC-USDT"},
                            "action": "snapshot",
                            "data": [{
                                "bids": [["100.0", "2.0", "0", "1"], ["99.0", "5.0", "0", "1"]],
                                "asks": [["101.0", "3.0", "0", "1"], ["102.0", "4.0", "0", "1"]],
                                "ts": now_ms.to_string(),
                                "seqId": 100,
                                "prevSeqId": -1
                            }]
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                until_read(&mut deep_ws).await;

                // 10 ms `bbo-tbt` at seqId=105 + stale `bbo-tbt` at seqId=104 on fast lane
                for msg in [
                    json!({
                        "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                        "data": [{
                            "bids": [["99.0", "4.0", "0", "1"]],
                            "asks": [["100.5", "1.5", "0", "1"]],
                            "ts": (now_ms + 10).to_string(),
                            "seqId": 105
                        }]
                    }),
                    json!({
                        "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                        "data": [{
                            "bids": [["100.0", "9.0", "0", "1"]],
                            "asks": [["101.0", "9.0", "0", "1"]],
                            "ts": (now_ms + 15).to_string(),
                            "seqId": 104
                        }]
                    }),
                ] {
                    fast_ws
                        .send(Message::Text(msg.to_string().into()))
                        .await
                        .unwrap();
                }
                until_read(&mut fast_ws).await;

                // 100 ms `books` update at seqId=110 on deep lane reconciles:
                // 100.0 removed, 99.0=4.0, 100.5 gone.
                deep_ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "books", "instId": "BTC-USDT"},
                            "action": "update",
                            "data": [{
                                "bids": [["100.0", "0", "0", "0"], ["99.0", "4.0", "0", "1"]],
                                "asks": [],
                                "ts": (now_ms + 100).to_string(),
                                "seqId": 110,
                                "prevSeqId": 100
                            }]
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                until_read(&mut deep_ws).await;

                deep_ws.send(Message::Close(None)).await.unwrap();
                while deep_ws.next().await.is_some() {}
                let _ = fast_ws.send(Message::Close(None)).await;
            })
        },
    ));

    with_okx(
        &runtime,
        "okx_bbo_arbitration",
        &["BTC-USDT"],
        &ws_url,
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");

            // Confirm fast lane subscribed to bbo-tbt + trades, and deep lane to books only.
            let fast_sub = captured_fast_sub
                .lock()
                .unwrap()
                .clone()
                .expect("fast subscribe");
            assert_eq!(fast_sub["op"], "subscribe");
            let fast_channels: Vec<&str> = fast_sub["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|a| a["channel"].as_str().unwrap())
                .collect();
            assert_eq!(fast_channels, vec!["bbo-tbt", "trades"]);

            let deep_sub = captured_deep_sub
                .lock()
                .unwrap()
                .clone()
                .expect("deep subscribe");
            assert_eq!(deep_sub["op"], "subscribe");
            let deep_channels: Vec<&str> = deep_sub["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|a| a["channel"].as_str().unwrap())
                .collect();
            assert_eq!(deep_channels, vec!["books"]);

            let files = segment_files(&root.join("market_data/okx/spot/events/BTC-USDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let raw = crate::test_env::archived_rows(&files[0]);
            assert_eq!(raw[0]["sourceChannel"], "books");
            assert_eq!(raw[0]["previousFinalUpdateId"], -1);
            assert_eq!(raw[1]["sourceChannel"], "bbo-tbt");
            assert!(raw[1]["previousFinalUpdateId"].is_null());
            assert_eq!(raw[2]["sourceChannel"], "books");
            assert_eq!(raw[2]["previousFinalUpdateId"], 100);
            let rows = read_archived_book_rows(&files[0]);
            assert_eq!(
                rows,
                vec![
                    ArchivedBookRow {
                        event_type: "Snapshot".to_string(),
                        source_sequence: Some(100),
                        bids: vec![(100.0, 2.0), (99.0, 5.0)],
                        asks: vec![(101.0, 3.0), (102.0, 4.0)],
                        changes: vec![],
                    },
                    ArchivedBookRow {
                        event_type: "L2Update".to_string(),
                        source_sequence: Some(105),
                        bids: vec![],
                        asks: vec![],
                        changes: vec![
                            ("Buy".to_string(), 100.0, 0.0),
                            ("Buy".to_string(), 99.0, 4.0),
                            ("Sell".to_string(), 100.5, 1.5),
                        ],
                    },
                    ArchivedBookRow {
                        event_type: "L2Update".to_string(),
                        source_sequence: Some(110),
                        bids: vec![],
                        asks: vec![],
                        changes: vec![("Sell".to_string(), 100.5, 0.0)],
                    },
                ]
            );
        },
    );
}

#[test]
fn live_and_replay_parity_for_merged_books_and_bbo_tbt_swap() {
    use crate::test_env::capturing_nats;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let snapshot = json!({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": "snapshot",
        "data": [{
            "bids": [["100.0", "20", "0", "1"], ["99.0", "50", "0", "1"]],
            "asks": [["101.0", "30", "0", "1"]],
            "ts": now_ms.to_string(),
            "seqId": 100,
            "prevSeqId": -1
        }]
    });
    let bbo = json!({
        "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT-SWAP"},
        "data": [{
            "bids": [["100.0", "10", "0", "1"]],
            "asks": [["100.5", "15", "0", "1"]],
            "ts": (now_ms + 10).to_string(),
            "seqId": 105
        }]
    });
    let books_reconcile = json!({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": "update",
        "data": [{
            "bids": [["100.0", "10", "0", "1"]],
            "asks": [],
            "ts": (now_ms + 100).to_string(),
            "seqId": 110,
            "prevSeqId": 100
        }]
    });

    let ws_url = runtime.block_on(interactive_okx_split_socket(
        move |mut fast_ws, _fast_sub, mut deep_ws, _deep_sub| {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                deep_ws
                    .send(Message::Text(snapshot.to_string().into()))
                    .await
                    .unwrap();
                until_read(&mut deep_ws).await;
                fast_ws
                    .send(Message::Text(bbo.to_string().into()))
                    .await
                    .unwrap();
                until_read(&mut fast_ws).await;
                deep_ws
                    .send(Message::Text(books_reconcile.to_string().into()))
                    .await
                    .unwrap();
                until_read(&mut deep_ws).await;
                deep_ws.send(Message::Close(None)).await.unwrap();
                while deep_ws.next().await.is_some() {}
                let _ = fast_ws.send(Message::Close(None)).await;
            })
        },
    ));
    let (nats_url, payloads) = capturing_nats();

    with_okx_vars(
        &runtime,
        "okx_live_replay_parity",
        &["BTC-USDT-SWAP"],
        &ws_url,
        Some("perp"),
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let instrument = monte_core::InstrumentId::from("OKX.BTCUSDTP");
            let envelopes = crate::test_env::captured_envelopes(&payloads, instrument.as_str(), 3);
            let live: Vec<_> = envelopes
                .into_iter()
                .filter_map(|envelope| envelope.packet)
                .collect();

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let replayed = reader
                .load_packets(&instrument, before_ns as u64, after_ns as u64)
                .unwrap();

            assert_eq!(live.len(), 3, "snapshot + bbo-tbt + books reconcile");
            assert_eq!(replayed.len(), live.len());
            assert!(
                replayed
                    .iter()
                    .flat_map(|packet| packet.updates())
                    .all(|update| update.header.venue_timestamp_ns.is_some())
            );
            let replayed_normalized: Vec<_> = replayed
                .into_iter()
                .map(|packet| {
                    let mut updates = packet.into_updates();
                    for update in &mut updates {
                        update.header.venue_timestamp_ns = None;
                    }
                    monte_engine::MarketDataPacket::new(updates)
                })
                .collect();
            assert_eq!(live, replayed_normalized);
            // Verify swap contract multiplier (0.01 BTC/contract) scaled bbo-tbt 15 -> 0.15.
            let bbo_debug = format!("{:?}", live[1]);
            assert!(
                bbo_debug.contains("0.1") && bbo_debug.contains("0.15"),
                "expected contract-scaled bbo-tbt sizes (0.1, 0.15), got {bbo_debug}"
            );
        },
    );
}

#[test]
fn an_rpi_print_leaves_the_visible_book_alone_live_and_in_replay() {
    use crate::test_env::{captured_envelopes, capturing_nats};
    use monte_core::Side;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // One order: both fills share a venue time.
    let ts = chrono::Utc::now().timestamp_millis().to_string();
    let buy = |price: &str, source: &str| {
        json!({
            "arg": {"channel": "trades", "instId": "BTC-USDT"},
            "data": [{
                "instId": "BTC-USDT", "tradeId": price, "px": price, "sz": "1", "side": "buy",
                "ts": ts,
                "count": "1", "source": source
            }]
        })
    };
    let snapshot = book("BTC-USDT");
    let trades = [buy("0.1999", "1"), buy("0.2001", "0")];
    let ws_url = runtime.block_on(interactive_okx_split_socket(
        move |mut fast_ws, _fast_sub, mut deep_ws, _deep_sub| {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                deep_ws
                    .send(Message::Text(snapshot.to_string().into()))
                    .await
                    .unwrap();
                until_read(&mut deep_ws).await;
                for trade in trades {
                    fast_ws
                        .send(Message::Text(trade.to_string().into()))
                        .await
                        .unwrap();
                    until_read(&mut fast_ws).await;
                }
                deep_ws.send(Message::Close(None)).await.unwrap();
                while deep_ws.next().await.is_some() {}
                let _ = fast_ws.send(Message::Close(None)).await;
            })
        },
    ));
    let (nats_url, payloads) = capturing_nats();

    with_okx_vars(
        &runtime,
        "okx_rpi_print",
        &["BTC-USDT"],
        &ws_url,
        Some("spot"),
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let instrument = monte_core::InstrumentId::from("OKX.BTCUSDT");
            let live: Vec<_> = captured_envelopes(&payloads, instrument.as_str(), 3)
                .into_iter()
                .filter_map(|envelope| envelope.packet)
                .collect();
            let replayed =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap()
                    .load_packets(&instrument, before_ns as u64, after_ns as u64)
                    .unwrap();

            // The trades match in full, venue time included.
            assert_eq!(live[1..], replayed[1..]);
            for packets in [live, replayed] {
                crate::test_env::assert_one_aggressor_order(&instrument, &packets, 2);
                let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
                    &[],
                    vec![instrument.clone()],
                    &monte_signals::SignalRegistry::new(),
                )
                .unwrap();
                let mut touch = Vec::new();
                for packet in packets {
                    for update in packet.into_updates() {
                        engine.on_update(update);
                    }
                    touch.push((
                        engine.book_quantity_at(&instrument, Side::Buy, 0.2),
                        engine.book_quantity_at(&instrument, Side::Sell, 0.2001),
                    ));
                }
                assert_eq!(touch, [(2.0, 3.0), (2.0, 3.0), (2.0, 2.0)]);
            }
        },
    );
}

#[test]
fn books_sequence_gap_emits_unseed_marker_and_resubscribes_books() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let deep_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
    let fast_extra_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
    let deep_ops_slot = deep_ops.clone();
    let fast_extra_slot = fast_extra_ops.clone();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let ws_url = runtime.block_on(interactive_okx_split_socket(
        move |mut fast_ws, _fast_sub, mut deep_ws, deep_sub| {
            Box::pin(async move {
                deep_ops_slot.lock().unwrap().push(deep_sub);

                // Initial snapshot at seqId=100 on deep lane
                deep_ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "books", "instId": "BTC-USDT"},
                            "action": "snapshot",
                            "data": [{
                                "bids": [["100.0", "2.0", "0", "1"]],
                                "asks": [["101.0", "3.0", "0", "1"]],
                                "ts": now_ms.to_string(),
                                "seqId": 100,
                                "prevSeqId": -1
                            }]
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                until_read(&mut deep_ws).await;

                // bbo-tbt at seqId=102 on fast lane
                fast_ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                            "data": [{
                                "bids": [["100.0", "2.5", "0", "1"]],
                                "asks": [["101.0", "3.0", "0", "1"]],
                                "ts": (now_ms + 10).to_string(),
                                "seqId": 102
                            }]
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                until_read(&mut fast_ws).await;

                // Gap on deep lane (prevSeqId=105 != 100)
                deep_ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "books", "instId": "BTC-USDT"},
                            "action": "update",
                            "data": [{
                                "bids": [["100.0", "4.0", "0", "1"]],
                                "asks": [],
                                "ts": (now_ms + 100).to_string(),
                                "seqId": 120,
                                "prevSeqId": 105
                            }]
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();

                // Expect unsubscribe + subscribe for `books` on deep lane ONLY
                let unsub = recv_client_json(&mut deep_ws).await;
                let resub = recv_client_json(&mut deep_ws).await;
                deep_ops_slot.lock().unwrap().push(unsub);
                deep_ops_slot.lock().unwrap().push(resub);

                // A bbo-tbt during the unseeded window (must be dropped) + a trade on fast lane
                // (must still be recorded without interruption).
                for msg in [
                    json!({
                        "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                        "data": [{
                            "bids": [["100.0", "9.0", "0", "1"]],
                            "asks": [["101.0", "9.0", "0", "1"]],
                            "ts": (now_ms + 110).to_string(),
                            "seqId": 121
                        }]
                    }),
                    json!({
                        "arg": {"channel": "trades", "instId": "BTC-USDT"},
                        "data": [{
                            "instId": "BTC-USDT",
                            "tradeId": "gap-trade-1",
                            "px": "100.25",
                            "sz": "0.5",
                            "side": "buy",
                            "ts": (now_ms + 115).to_string()
                        }]
                    }),
                ] {
                    fast_ws
                        .send(Message::Text(msg.to_string().into()))
                        .await
                        .unwrap();
                }
                until_read(&mut fast_ws).await;

                // Send fresh snapshot at seqId=125 on deep lane
                deep_ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "books", "instId": "BTC-USDT"},
                            "action": "snapshot",
                            "data": [{
                                "bids": [["100.5", "1.0", "0", "1"]],
                                "asks": [["101.5", "2.0", "0", "1"]],
                                "ts": (now_ms + 200).to_string(),
                                "seqId": 125,
                                "prevSeqId": -1
                            }]
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                until_read(&mut deep_ws).await;

                // Post-recovery bbo-tbt at seqId=126 on fast lane
                fast_ws
                    .send(Message::Text(
                        json!({
                            "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                            "data": [{
                                "bids": [["100.5", "1.5", "0", "1"]],
                                "asks": [["101.5", "2.0", "0", "1"]],
                                "ts": (now_ms + 210).to_string(),
                                "seqId": 126
                            }]
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                until_read(&mut fast_ws).await;

                deep_ws.send(Message::Close(None)).await.unwrap();
                // Drain any unexpected control frames on fast_ws until it closes.
                while let Some(Ok(frame)) = fast_ws.next().await {
                    if let Message::Text(text) = frame
                        && text.as_str() != "ping"
                        && let Ok(val) = serde_json::from_str::<JsonValue>(&text)
                    {
                        fast_extra_slot.lock().unwrap().push(val);
                    }
                }
                while deep_ws.next().await.is_some() {}
            })
        },
    ));

    with_okx(
        &runtime,
        "okx_books_gap_resub",
        &["BTC-USDT"],
        &ws_url,
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");

            assert!(
                fast_extra_ops.lock().unwrap().is_empty(),
                "fast lane must not receive books gap unsubscribe/subscribe: {:?}",
                fast_extra_ops.lock().unwrap()
            );

            let ops = deep_ops.lock().unwrap();
            assert_eq!(ops.len(), 3, "{ops:?}");
            assert_eq!(ops[1]["op"], "unsubscribe");
            assert_eq!(
                ops[1]["args"],
                json!([{"channel": "books", "instId": "BTC-USDT"}])
            );
            assert_eq!(ops[2]["op"], "subscribe");
            assert_eq!(
                ops[2]["args"],
                json!([{"channel": "books", "instId": "BTC-USDT"}])
            );

            let files = segment_files(&root.join("market_data/okx/spot/events/BTC-USDT"));
            let rows = read_archived_book_rows(&files[0]);
            assert_eq!(
                rows,
                vec![
                    ArchivedBookRow {
                        event_type: "Snapshot".to_string(),
                        source_sequence: Some(100),
                        bids: vec![(100.0, 2.0)],
                        asks: vec![(101.0, 3.0)],
                        changes: vec![],
                    },
                    ArchivedBookRow {
                        event_type: "L2Update".to_string(),
                        source_sequence: Some(102),
                        bids: vec![],
                        asks: vec![],
                        changes: vec![("Buy".to_string(), 100.0, 2.5)],
                    },
                    ArchivedBookRow {
                        event_type: "Snapshot".to_string(),
                        source_sequence: None, // synthetic empty unseed marker
                        bids: vec![],
                        asks: vec![],
                        changes: vec![],
                    },
                    ArchivedBookRow {
                        event_type: "Trade".to_string(),
                        source_sequence: None,
                        bids: vec![],
                        asks: vec![],
                        changes: vec![],
                    },
                    ArchivedBookRow {
                        event_type: "Snapshot".to_string(),
                        source_sequence: Some(125),
                        bids: vec![(100.5, 1.0)],
                        asks: vec![(101.5, 2.0)],
                        changes: vec![],
                    },
                    ArchivedBookRow {
                        event_type: "L2Update".to_string(),
                        source_sequence: Some(126),
                        bids: vec![],
                        asks: vec![],
                        changes: vec![("Buy".to_string(), 100.5, 1.5)],
                    },
                ]
            );
        },
    );
}

#[test]
fn three_consecutive_sequence_gaps_exit_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let ws_url = runtime.block_on(interactive_okx_split_socket(
        move |mut fast_ws, _fast_sub, mut deep_ws, _deep_sub| {
            Box::pin(async move {
                for i in 0..3_i64 {
                    let base = 100 * (i + 1);
                    deep_ws
                        .send(Message::Text(
                            json!({
                                "arg": {"channel": "books", "instId": "BTC-USDT"},
                                "action": "snapshot",
                                "data": [{
                                    "bids": [["100.0", "2.0", "0", "1"]],
                                    "asks": [["101.0", "3.0", "0", "1"]],
                                    "ts": (now_ms + i * 100).to_string(),
                                    "seqId": base,
                                    "prevSeqId": -1
                                }]
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    deep_ws
                        .send(Message::Text(
                            json!({
                                "arg": {"channel": "books", "instId": "BTC-USDT"},
                                "action": "update",
                                "data": [{
                                    "bids": [["100.0", "3.0", "0", "1"]],
                                    "asks": [],
                                    "ts": (now_ms + i * 100 + 50).to_string(),
                                    "seqId": base + 10,
                                    "prevSeqId": base + 5
                                }]
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    if i < 2 {
                        // Stray in-flight books update while unseeded must not reset consecutive_gaps.
                        deep_ws
                            .send(Message::Text(
                                json!({
                                    "arg": {"channel": "books", "instId": "BTC-USDT"},
                                    "action": "update",
                                    "data": [{
                                        "bids": [["100.0", "4.0", "0", "1"]],
                                        "asks": [],
                                        "ts": (now_ms + i * 100 + 60).to_string(),
                                        "seqId": base + 11,
                                        "prevSeqId": base + 10
                                    }]
                                })
                                .to_string()
                                .into(),
                            ))
                            .await
                            .unwrap();
                        let _unsub = recv_client_json(&mut deep_ws).await;
                        let _resub = recv_client_json(&mut deep_ws).await;
                    }
                }
                while deep_ws.next().await.is_some() {}
                while fast_ws.next().await.is_some() {}
            })
        },
    ));

    with_okx(
        &runtime,
        "okx_three_gaps",
        &["BTC-USDT"],
        &ws_url,
        Some("spot"),
        |_| {
            let err = run_until_done(&runtime, run_from_env).expect_err("3 consecutive gaps");
            assert!(
                format!("{err:#}").contains("hit 3 consecutive sequence gaps"),
                "{err:#}"
            );
        },
    );
}

#[test]
fn vip_channels_require_non_empty_credentials_in_config() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for channel in ["books50-l2-tbt", "books-l2-tbt"] {
        with_okx_vars(
            &runtime,
            "okx_vip_missing_creds",
            &["BTC-USDT"],
            "ws://unused",
            Some("spot"),
            &[("OKX_BOOK_CHANNEL", Some(channel))],
            |_| {
                let err = runtime
                    .block_on(Config::from_env())
                    .err()
                    .expect("missing creds");
                assert!(
                    format!("{err:#}")
                        .contains("requires OKX_API_KEY, OKX_API_SECRET, and OKX_API_PASSPHRASE"),
                    "{channel}: {err:#}"
                );
            },
        );
    }
    // Empty or whitespace-only credentials must also be refused at config load.
    with_okx_vars(
        &runtime,
        "okx_vip_blank_creds",
        &["BTC-USDT"],
        "ws://unused",
        Some("spot"),
        &[
            ("OKX_BOOK_CHANNEL", Some("books50-l2-tbt")),
            ("OKX_API_KEY", Some("   ")),
            ("OKX_API_SECRET", Some("secret")),
            ("OKX_API_PASSPHRASE", Some("pass")),
        ],
        |_| {
            let err = runtime
                .block_on(Config::from_env())
                .err()
                .expect("blank key");
            assert!(
                format!("{err:#}").contains("missing OKX_API_KEY"),
                "{err:#}"
            );
        },
    );
}

#[test]
fn vip_channel_logs_in_before_subscribing_and_skips_bbo_tbt() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
    let frames_slot = frames.clone();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let ws_url = runtime.block_on(interactive_okx_socket(move |mut ws| {
        Box::pin(async move {
            // 1. Expect login frame first.
            let login = recv_client_json(&mut ws).await;
            frames_slot.lock().unwrap().push(login);
            // Send a benign notice before login ack to verify notice tolerance.
            ws.send(Message::Text(
                json!({"event": "notice", "code": "64008", "msg": "notice"})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Text(
                json!({"event": "login", "code": "0", "msg": ""})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. Expect subscribe frame after login ack.
            let sub = recv_client_json(&mut ws).await;
            frames_slot.lock().unwrap().push(sub);

            // 3. Send a books50-l2-tbt snapshot + an empty keepalive (must be suppressed) and close.
            for msg in [
                json!({
                    "arg": {"channel": "books50-l2-tbt", "instId": "BTC-USDT"},
                    "action": "snapshot",
                    "data": [{
                        "bids": [["100.0", "2.0", "0", "1"]],
                        "asks": [["101.0", "3.0", "0", "1"]],
                        "ts": now_ms.to_string(),
                        "seqId": 42,
                        "prevSeqId": -1
                    }]
                }),
                json!({
                    "arg": {"channel": "books50-l2-tbt", "instId": "BTC-USDT"},
                    "action": "update",
                    "data": [{
                        "bids": [],
                        "asks": [],
                        "ts": (now_ms + 5000).to_string(),
                        "seqId": 42,
                        "prevSeqId": 42
                    }]
                }),
            ] {
                ws.send(Message::Text(msg.to_string().into()))
                    .await
                    .unwrap();
            }
            ws.send(Message::Close(None)).await.unwrap();
            while ws.next().await.is_some() {}
        })
    }));

    with_okx_vars(
        &runtime,
        "okx_vip_login_ok",
        &["BTC-USDT"],
        &ws_url,
        Some("spot"),
        &[
            ("OKX_BOOK_CHANNEL", Some("books50-l2-tbt")),
            ("OKX_API_KEY", Some("test-key")),
            ("OKX_API_SECRET", Some("test-secret")),
            ("OKX_API_PASSPHRASE", Some("test-pass")),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let frames = frames.lock().unwrap();
            assert_eq!(frames.len(), 2, "{frames:?}");
            assert_eq!(frames[0]["op"], "login");
            assert_eq!(frames[0]["args"][0]["apiKey"], "test-key");
            assert_eq!(frames[0]["args"][0]["passphrase"], "test-pass");
            assert!(!frames[0]["args"][0]["sign"].as_str().unwrap().is_empty());

            assert_eq!(frames[1]["op"], "subscribe");
            let channels: Vec<&str> = frames[1]["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|a| a["channel"].as_str().unwrap())
                .collect();
            assert_eq!(
                channels,
                vec!["books50-l2-tbt", "trades"],
                "VIP 10 ms channel must not also subscribe to bbo-tbt"
            );

            let files = segment_files(&root.join("market_data/okx/spot/events/BTC-USDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let rows = read_archived_book_rows(&files[0]);
            assert_eq!(
                rows,
                vec![ArchivedBookRow {
                    event_type: "Snapshot".to_string(),
                    source_sequence: Some(42),
                    bids: vec![(100.0, 2.0)],
                    asks: vec![(101.0, 3.0)],
                    changes: vec![],
                }],
                "empty keepalive update must be suppressed"
            );
        },
    );
}

#[test]
fn vip_login_refusal_and_premature_close_abort_before_subscribing() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (name, reply, expected_err) in [
        (
            "okx_vip_login_fail",
            Some(json!({"event": "error", "code": "60009", "msg": "Login failed"})),
            "websocket login failed",
        ),
        (
            "okx_vip_login_close",
            None,
            "websocket closed before login completed",
        ),
    ] {
        let frames = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
        let frames_slot = frames.clone();

        let ws_url = runtime.block_on(interactive_okx_socket(move |mut ws| {
            Box::pin(async move {
                let login = recv_client_json(&mut ws).await;
                frames_slot.lock().unwrap().push(login);
                if let Some(reply) = reply {
                    ws.send(Message::Text(reply.to_string().into()))
                        .await
                        .unwrap();
                } else {
                    ws.send(Message::Close(None)).await.unwrap();
                }
                while ws.next().await.is_some() {}
            })
        }));

        with_okx_vars(
            &runtime,
            name,
            &["BTC-USDT"],
            &ws_url,
            Some("spot"),
            &[
                ("OKX_BOOK_CHANNEL", Some("books-l2-tbt")),
                ("OKX_API_KEY", Some("bad-key")),
                ("OKX_API_SECRET", Some("bad-secret")),
                ("OKX_API_PASSPHRASE", Some("bad-pass")),
            ],
            |_| {
                let err = run_until_done(&runtime, run_from_env).expect_err("login aborted");
                assert!(format!("{err:#}").contains(expected_err), "{err:#}");
                let frames = frames.lock().unwrap();
                assert_eq!(
                    frames.len(),
                    1,
                    "must not send subscribe after login failure"
                );
                assert_eq!(frames[0]["op"], "login");
            },
        );
    }
}

#[test]
fn vip_incremental_channel_sequence_gap_unseeds_and_resubscribes() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
    let ops_slot = ops.clone();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let ws_url = runtime.block_on(interactive_okx_socket(move |mut ws| {
        Box::pin(async move {
            let login = recv_client_json(&mut ws).await;
            ops_slot.lock().unwrap().push(login);
            ws.send(Message::Text(
                json!({"event": "login", "code": "0", "msg": ""})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            let sub = recv_client_json(&mut ws).await;
            ops_slot.lock().unwrap().push(sub);

            for msg in [
                json!({
                    "arg": {"channel": "books50-l2-tbt", "instId": "BTC-USDT"},
                    "action": "snapshot",
                    "data": [{
                        "bids": [["100.0", "2.0", "0", "1"]],
                        "asks": [["101.0", "3.0", "0", "1"]],
                        "ts": now_ms.to_string(),
                        "seqId": 100,
                        "prevSeqId": -1
                    }]
                }),
                // Valid contiguous update
                json!({
                    "arg": {"channel": "books50-l2-tbt", "instId": "BTC-USDT"},
                    "action": "update",
                    "data": [{
                        "bids": [["100.0", "3.0", "0", "1"]],
                        "asks": [],
                        "ts": (now_ms + 10).to_string(),
                        "seqId": 105,
                        "prevSeqId": 100
                    }]
                }),
                // Gap: prevSeqId=109 != 105
                json!({
                    "arg": {"channel": "books50-l2-tbt", "instId": "BTC-USDT"},
                    "action": "update",
                    "data": [{
                        "bids": [["100.0", "4.0", "0", "1"]],
                        "asks": [],
                        "ts": (now_ms + 20).to_string(),
                        "seqId": 110,
                        "prevSeqId": 109
                    }]
                }),
                // Stray update while unseeded must be dropped
                json!({
                    "arg": {"channel": "books50-l2-tbt", "instId": "BTC-USDT"},
                    "action": "update",
                    "data": [{
                        "bids": [["100.0", "5.0", "0", "1"]],
                        "asks": [],
                        "ts": (now_ms + 30).to_string(),
                        "seqId": 111,
                        "prevSeqId": 110
                    }]
                }),
            ] {
                ws.send(Message::Text(msg.to_string().into()))
                    .await
                    .unwrap();
            }

            let unsub = recv_client_json(&mut ws).await;
            let resub = recv_client_json(&mut ws).await;
            ops_slot.lock().unwrap().push(unsub);
            ops_slot.lock().unwrap().push(resub);

            ws.send(Message::Text(
                json!({
                    "arg": {"channel": "books50-l2-tbt", "instId": "BTC-USDT"},
                    "action": "snapshot",
                    "data": [{
                        "bids": [["100.5", "1.0", "0", "1"]],
                        "asks": [["101.5", "2.0", "0", "1"]],
                        "ts": (now_ms + 40).to_string(),
                        "seqId": 120,
                        "prevSeqId": -1
                    }]
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Close(None)).await.unwrap();
            while ws.next().await.is_some() {}
        })
    }));

    with_okx_vars(
        &runtime,
        "okx_vip_gap_resub",
        &["BTC-USDT"],
        &ws_url,
        Some("spot"),
        &[
            ("OKX_BOOK_CHANNEL", Some("books50-l2-tbt")),
            ("OKX_API_KEY", Some("test-key")),
            ("OKX_API_SECRET", Some("test-secret")),
            ("OKX_API_PASSPHRASE", Some("test-pass")),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");

            let ops = ops.lock().unwrap();
            assert_eq!(ops.len(), 4, "{ops:?}");
            assert_eq!(ops[2]["op"], "unsubscribe");
            assert_eq!(
                ops[2]["args"],
                json!([{"channel": "books50-l2-tbt", "instId": "BTC-USDT"}])
            );
            assert_eq!(ops[3]["op"], "subscribe");
            assert_eq!(
                ops[3]["args"],
                json!([{"channel": "books50-l2-tbt", "instId": "BTC-USDT"}])
            );

            let files = segment_files(&root.join("market_data/okx/spot/events/BTC-USDT"));
            let rows = read_archived_book_rows(&files[0]);
            assert_eq!(
                rows,
                vec![
                    ArchivedBookRow {
                        event_type: "Snapshot".to_string(),
                        source_sequence: Some(100),
                        bids: vec![(100.0, 2.0)],
                        asks: vec![(101.0, 3.0)],
                        changes: vec![],
                    },
                    ArchivedBookRow {
                        event_type: "L2Update".to_string(),
                        source_sequence: Some(105),
                        bids: vec![],
                        asks: vec![],
                        changes: vec![("Buy".to_string(), 100.0, 3.0)],
                    },
                    ArchivedBookRow {
                        event_type: "Snapshot".to_string(),
                        source_sequence: None, // synthetic empty unseed marker
                        bids: vec![],
                        asks: vec![],
                        changes: vec![],
                    },
                    ArchivedBookRow {
                        event_type: "Snapshot".to_string(),
                        source_sequence: Some(120),
                        bids: vec![(100.5, 1.0)],
                        asks: vec![(101.5, 2.0)],
                        changes: vec![],
                    },
                ]
            );
        },
    );
}

#[test]
fn non_deep_book_channels_open_single_connection() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for channel in ["books5", "bbo-tbt"] {
        let socket = runtime.block_on(scripted_socket(1, Vec::new()));
        with_okx_vars(
            &runtime,
            "okx_single_lane",
            &["BTC-USDT"],
            &socket.url,
            Some("spot"),
            &[("OKX_BOOK_CHANNEL", Some(channel))],
            |_| {
                run_until_done(&runtime, run_from_env).expect_err("closed");
                assert_eq!(
                    socket.connections.load(Ordering::SeqCst),
                    1,
                    "{channel} must not open a deep connection"
                );
            },
        );
    }
}

#[test]
fn closing_either_fast_or_deep_lane_ends_the_recorder_with_monotonic_timestamps() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    for close_fast in [true, false] {
        let ws_url = runtime.block_on(interactive_okx_split_socket(
            move |mut fast_ws, _fast_sub, mut deep_ws, _deep_sub| {
                Box::pin(async move {
                    deep_ws
                        .send(Message::Text(
                            json!({
                                "arg": {"channel": "books", "instId": "BTC-USDT"},
                                "action": "snapshot",
                                "data": [{
                                    "bids": [["100.0", "2.0", "0", "1"]],
                                    "asks": [["101.0", "3.0", "0", "1"]],
                                    "ts": now_ms.to_string(),
                                    "seqId": 100,
                                    "prevSeqId": -1
                                }]
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    fast_ws
                        .send(Message::Text(
                            json!({
                                "arg": {"channel": "trades", "instId": "BTC-USDT"},
                                "data": [{
                                    "instId": "BTC-USDT",
                                    "tradeId": "1",
                                    "px": "100.5",
                                    "sz": "1.0",
                                    "side": "buy",
                                    "ts": (now_ms + 5).to_string()
                                }]
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    until_read(&mut deep_ws).await;
                    until_read(&mut fast_ws).await;
                    if close_fast {
                        fast_ws.send(Message::Close(None)).await.unwrap();
                        while fast_ws.next().await.is_some() {}
                    } else {
                        deep_ws.send(Message::Close(None)).await.unwrap();
                        while deep_ws.next().await.is_some() {}
                    }
                })
            },
        ));

        with_okx(
            &runtime,
            if close_fast {
                "okx_close_fast"
            } else {
                "okx_close_deep"
            },
            &["BTC-USDT"],
            &ws_url,
            Some("spot"),
            |root| {
                let err = run_until_done(&runtime, run_from_env).expect_err("closed");
                let expected_lane = if close_fast { "(fast)" } else { "(deep)" };
                assert!(
                    format!("{err:#}").contains(expected_lane),
                    "expected lane label {expected_lane} in error: {err:#}"
                );
                let files = segment_files(&root.join("market_data/okx/spot/events/BTC-USDT"));
                assert_eq!(files.len(), 1, "{files:?}");
                let reader = apache_avro::Reader::new(fs_file(&files[0])).unwrap();
                let timestamps: Vec<i64> = reader
                    .map(|row| match row.unwrap() {
                        apache_avro::types::Value::Record(fields) => fields
                            .into_iter()
                            .find(|(n, _)| n == "receivedTimestampNs")
                            .and_then(|(_, v)| match v {
                                apache_avro::types::Value::Long(ts) => Some(ts),
                                _ => None,
                            })
                            .unwrap(),
                        other => panic!("expected record, got {other:?}"),
                    })
                    .collect();
                assert_eq!(timestamps.len(), 2, "snapshot + trade");
                assert!(
                    timestamps[0] <= timestamps[1],
                    "receivedTimestampNs must be monotonic across lanes: {timestamps:?}"
                );
            },
        );
    }
}

#[test]
fn hot_reload_subscribes_new_market_on_both_fast_and_deep_lanes() {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    #[derive(Default)]
    struct VecSink(Vec<JsonValue>);

    impl Sink<Message> for VecSink {
        type Error = WsError;
        fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), WsError> {
            if let Message::Text(text) = item {
                self.0.push(serde_json::from_str(&text).unwrap());
            }
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
            Poll::Ready(Ok(()))
        }
    }

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_okx(
        &runtime,
        "okx_hot_reload_split",
        &["BTC-USDT"],
        "ws://unused",
        Some("spot"),
        |root| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/okx_market_event.avsc")).unwrap(),
            ));
            let initial = runtime.block_on(Config::from_env()).unwrap();
            let mut apps = CategoryApp::from_config(initial, schema).unwrap();
            assert_eq!(apps.len(), 1);
            let mut app = apps.pop().unwrap();

            // Add DOGE-USDT to recorded instruments and hot-reload.
            crate::test_env::write_recorded_instruments(root, &entries(&["BTC-USDT", "DOGE-USDT"]));
            let updated = runtime.block_on(Config::from_env()).unwrap();
            let mut fast_sink = VecSink::default();
            let mut deep_sink = VecSink::default();
            runtime
                .block_on(app.refresh_config(&mut fast_sink, Some(&mut deep_sink), updated))
                .unwrap();

            assert!(app.markets.contains_key("DOGE-USDT"));
            assert_eq!(fast_sink.0.len(), 1, "{:?}", fast_sink.0);
            assert_eq!(fast_sink.0[0]["op"], "subscribe");
            assert_eq!(
                fast_sink.0[0]["args"],
                json!([
                    {"channel": "bbo-tbt", "instId": "DOGE-USDT"},
                    {"channel": "trades", "instId": "DOGE-USDT"}
                ])
            );
            assert_eq!(deep_sink.0.len(), 1, "{:?}", deep_sink.0);
            assert_eq!(deep_sink.0[0]["op"], "subscribe");
            assert_eq!(
                deep_sink.0[0]["args"],
                json!([{"channel": "books", "instId": "DOGE-USDT"}])
            );
            app.close_writers().unwrap();
        },
    );
}

/// Losing either lane drops both and reconnects in process: the archive and
/// the live stream both get an empty book, no change from before the new
/// snapshot applies, and the segment stays whole. Then the recorder gives up
/// on a venue that is down.
#[test]
fn losing_either_lane_reconnects_both_in_process() {
    use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
    use crate::test_env::{
        Hangup, LaneSession, assert_both_lanes_make_health, assert_live_replay_equivalence,
        captured_envelopes, capturing_nats, frames, parity_signals, reconnect_books,
        reconnecting_lanes,
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let deep = |seq: i64, snapshot: bool| {
        json!({
            "arg": {"channel": "books", "instId": "BTC-USDT"},
            "action": if snapshot { "snapshot" } else { "update" },
            "data": [{
                "bids": [[(100 + seq).to_string(), "1", "0", "1"]],
                "asks": [["200", "1", "0", "1"]],
                "ts": (now_ms + seq).to_string(), "seqId": seq,
                "prevSeqId": if snapshot { -1 } else { seq - 1 }
            }]
        })
    };
    let touch = |seq: i64| {
        json!({
            "arg": {"channel": "bbo-tbt", "instId": "BTC-USDT"},
            "data": [{
                "bids": [[(100 + seq).to_string(), "1", "0", "1"]],
                "asks": [["200", "1", "0", "1"]],
                "ts": (now_ms + seq).to_string(), "seqId": seq
            }]
        })
    };
    let with =
        |url: &str, vars: &[(&str, Option<&str>)], body: &mut dyn FnMut(&std::path::Path)| {
            with_okx_vars(
                &runtime,
                "okx_reconnect",
                &["BTC-USDT"],
                url,
                Some("spot"),
                vars,
                |root| body(root),
            );
        };
    let sessions = vec![
        LaneSession {
            deep: frames([deep(10, true)]),
            fast: frames([touch(11)]),
            lose_deep: false,
            hangup: Hangup::Away,
        },
        // The first follows on from the lost book, so only clearing it keeps
        // the change out.
        LaneSession {
            deep: frames([deep(11, false), deep(20, true)]),
            fast: frames([touch(21)]),
            lose_deep: true,
            hangup: Hangup::Drop,
        },
    ];
    let socket = runtime.block_on(reconnecting_lanes(r#""books""#, None, sessions));
    let (nats_url, payloads) = capturing_nats();
    let vars = [
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        (RECONNECT_LIMIT_ENV, Some("3")),
    ];
    with(&socket.url, &vars, &mut |root| {
        let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
        let recording = crate::events::recording::Recording::start();
        let error = run_until_done(&runtime, run_from_env).expect_err("gave up");
        // Each says which category, as the other may be fine.
        let logged = recording.take();
        for event in ["dropped", "restored"] {
            let event = format!("market_data.feed.{event}");
            let mut of = logged
                .iter()
                .filter(|fields| fields.get("event") == Some(&event));
            let first = of.next().unwrap_or_else(|| panic!("no {event}"));
            assert!(first["category"] == "spot" && of.all(|fields| fields["category"] == "spot"));
        }
        let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;
        assert_eq!(
            error.to_string(),
            "gave up after 3 reconnects in a row",
            "{error:#}"
        );
        assert_eq!(
            socket.connections.load(Ordering::SeqCst),
            4,
            "two lanes, twice"
        );

        let rows = reconnect_books(&root.join("market_data/okx/spot/events/BTC-USDT"));
        assert_eq!(
            rows,
            [
                "Snapshot [110.0]",
                "L2Update []",
                "Snapshot []",
                "Snapshot [120.0]",
                "L2Update []",
                "Snapshot []",
            ]
        );
        let instrument = monte_core::InstrumentId::from("OKX.BTCUSDT");
        let live = captured_envelopes(&payloads, instrument.as_str(), rows.len());
        let replay = crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
            .unwrap()
            .load_packets(&instrument, before_ns as u64, after_ns as u64)
            .unwrap();
        let signals = parity_signals(instrument.as_str());
        assert_live_replay_equivalence(instrument, live, replay, &signals);
    });

    let healthy = (frames([deep(10, true)]), frames([touch(11)]));
    assert_both_lanes_make_health(&runtime, r#""books""#, healthy, |url| {
        let vars = [(RECONNECT_LIMIT_ENV, Some("1"))];
        let mut ended = None;
        with(url, &vars, &mut |_| {
            ended = Some(run_until_done(&runtime, run_from_env))
        });
        ended.unwrap()
    });
}

/// A venue that hangs up during a login is a lost connection to retry; one
/// that refuses the login is not.
#[test]
fn only_a_hangup_during_login_is_a_lost_connection() {
    use crate::recorder_websocket::ConnectionLost;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let credentials = okx::OkxCredentials {
        api_key: "key".into(),
        secret_key: "secret".into(),
        passphrase: "pass".into(),
        simulated: false,
    };
    let refused = json!({"event": "error", "code": "60009", "msg": "Login failed."});
    for (reply, lost) in [(vec![], true), (vec![refused], false)] {
        let socket = runtime.block_on(scripted_socket(1, reply));
        let error = runtime.block_on(async {
            let (mut ws, _) = connect_websocket(&socket.url).await.unwrap();
            authenticate_websocket(&mut ws, &credentials, "OKX")
                .await
                .unwrap_err()
        });
        assert_eq!(
            error.chain().any(|cause| cause.is::<ConnectionLost>()),
            lost,
            "{error:#}"
        );
    }
}
