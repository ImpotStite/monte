//! The Bybit recorder end to end, against a fake `instruments-info` and
//! websockets.

use super::*;
use crate::test_env::{
    run_until_done, scripted_socket, segment_definition, segment_files, serve_json, silent_socket,
    with_recorder_env,
};
use std::sync::atomic::Ordering;

/// The documented `instruments-info` shapes, trimmed: `BTCUSDT` on spot and
/// linear, and `DOGEUSDT`, which no sidecar names, on linear. Bybit
/// refuses this machine, so these are not copied from live responses.
fn instruments_info(target: &str) -> (u16, JsonValue) {
    let Some(query) = target.strip_prefix("/v5/market/instruments-info?") else {
        return (404, json!({"retCode": 404}));
    };
    let (category, symbol) = query
        .split_once("&symbol=")
        .map(|(category, symbol)| (category.trim_start_matches("category="), symbol))
        .unwrap();
    let base = symbol.trim_end_matches("USDT");
    let listed = matches!(
        (category, symbol),
        ("spot", "BTCUSDT") | ("linear", "BTCUSDT") | ("linear", "DOGEUSDT")
    );
    let list = if listed {
        json!([{
            "symbol": symbol, "baseCoin": base, "quoteCoin": "USDT", "status": "Trading",
            "contractType": if category == "linear" { json!("LinearPerpetual") } else { json!(null) },
            "settleCoin": if category == "linear" { json!("USDT") } else { json!(null) },
            "priceFilter": {"tickSize": "0.00001"},
            "lotSizeFilter": {"basePrecision": "0.1", "qtyStep": "1"}
        }])
    } else {
        json!([])
    };
    (
        200,
        json!({"retCode": 0, "retMsg": "OK", "result": {"category": category, "list": list}}),
    )
}

fn entries(markets: &[(&str, &str)]) -> Vec<JsonValue> {
    markets
        .iter()
        .map(|(category, symbol)| json!({"category": category, "symbol": symbol}))
        .collect()
}

/// Run `body` with the fake `instruments-info`, `markets` recorded, the spot
/// and linear websockets at `spot_ws` and `linear_ws`, depth 1 only, and
/// `category` as `BYBIT_CATEGORY`.
fn with_bybit(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    sockets: (&str, &str),
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    with_bybit_vars(runtime, name, markets, sockets, category, &[], body);
}

/// [`with_bybit`], then `vars` set over its own.
pub(super) fn with_bybit_vars(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    (spot_ws, linear_ws): (&str, &str),
    category: Option<&str>,
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(|target, _| instruments_info(target)));
    with_recorder_env(
        name,
        &entries(markets),
        &[
            ("BYBIT_REST_URL", Some(rest_url.as_str())),
            ("BYBIT_SPOT_WS_URL", Some(spot_ws)),
            ("BYBIT_LINEAR_WS_URL", Some(linear_ws)),
            ("BYBIT_PERP_WS_URL", None),
            ("BYBIT_WS_URL", None),
            ("BYBIT_SPOT_SBE_WS_URL", None),
            ("BYBIT_LINEAR_SBE_WS_URL", None),
            ("BYBIT_PERP_SBE_WS_URL", None),
            ("BYBIT_SBE_WS_URL", None),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1")),
            ("BYBIT_CATEGORY", category),
        ]
        .into_iter()
        .chain(vars.iter().copied())
        .collect::<Vec<_>>(),
        body,
    );
}

/// Spot's connection closing must end the process, not just spot's loop,
/// or linear keeps the process alive and spot goes unrecorded.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, linear) =
        runtime.block_on(async { (scripted_socket(1, Vec::new()).await, silent_socket().await) });
    with_bybit(
        &runtime,
        "bybit_close",
        &[("spot", "BTCUSDT"), ("linear", "BTCUSDT")],
        (&spot.url, &linear.url),
        None,
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Bybit spot websocket closed by the venue",
            )
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, linear) =
        runtime.block_on(async { (scripted_socket(1, Vec::new()).await, silent_socket().await) });
    with_bybit(
        &runtime,
        "bybit_category",
        &[("spot", "BTCUSDT")],
        (&spot.url, &linear.url),
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let connections = (
                spot.connections.load(Ordering::SeqCst),
                linear.connections.load(Ordering::SeqCst),
            );
            assert_eq!(connections, (1, 0), "linear is another unit's");
            let venue = root.join("market_data").join("bybit");
            assert!(venue.join("spot").join(".writer.lock").exists());
            assert!(!venue.join("linear").exists(), "nothing written for linear");
        },
    );
}

/// The host lists only category and symbol; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. A market with no sidecar then replays by that name.
#[test]
fn a_newly_listed_market_records_and_replays() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let book = json!({
        "topic": "orderbook.1.DOGEUSDT", "type": "snapshot", "ts": now_ms, "cts": now_ms,
        "data": {"s": "DOGEUSDT", "b": [["0.2", "5"]], "a": [["0.2001", "6"]], "u": 1, "seq": 1}
    });
    let linear = runtime.block_on(scripted_socket(1, vec![book]));
    with_bybit(
        &runtime,
        "bybit_definition",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear.url),
        Some("perp"),
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("bybit/linear/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: bybit::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "BYBIT.DOGEUSDTP");
            assert_eq!(definition.category, bybit::Category::Linear);
            assert_eq!(definition.qty_step, "1");

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BYBIT.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 1, "the one book");
        },
    );
}

#[test]
fn unlisted_repeated_and_other_category_entries_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (markets, category, error) in [
        (
            &[("spot", "DOGEUSDT")][..],
            None,
            "Bybit lists no spot symbol DOGEUSDT",
        ),
        (
            &[("linear", "BTCUSDT"), ("linear", "BTCUSDT")],
            None,
            "listed twice",
        ),
        (
            &[("linear", "BTCUSDT"), ("spot", "BTCUSDT")],
            Some("perp"),
            "BYBIT_CATEGORY=linear records no spot market BTCUSDT",
        ),
    ] {
        with_bybit(
            &runtime,
            "bybit_refused",
            markets,
            ("ws://unused", "ws://unused"),
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // Binance's perp category is not Bybit's.
    with_bybit(
        &runtime,
        "bybit_perp",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |_| assert!(runtime.block_on(Config::from_env()).is_err()),
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_bybit(
        &runtime,
        "bybit_reload",
        &[("spot", "BTCUSDT"), ("linear", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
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

/// What the strategy reads off the live stream is what replay builds from
/// the archive, packet for packet: the frames of one socket read (two book
/// deltas and a three-trade message here) are one envelope, so one strategy
/// cycle, as replay merges them into one packet, and each delta stays its
/// own level batch inside it. The trades are one order that filled an RPI
/// order between two ordinary ones.
#[test]
fn live_packets_are_the_packets_replay_builds() {
    use crate::test_env::{batched_socket, capturing_nats};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let book = |kind: &str, update_id: i64, bids: JsonValue, asks: JsonValue| {
        json!({
            "topic": "orderbook.50.DOGEUSDT", "type": kind, "ts": now_ms, "cts": now_ms,
            "data": {"s": "DOGEUSDT", "b": bids, "a": asks, "u": update_id, "seq": update_id}
        })
    };
    let trade = |id: &str, price: &str, rpi: bool| {
        json!({
            "T": now_ms, "s": "DOGEUSDT", "S": "Buy", "v": "10", "p": price,
            "L": "PlusTick", "i": id, "BT": false, "RPI": rpi, "seq": 3
        })
    };
    let snapshot = book(
        "snapshot",
        1,
        json!([["0.2", "5"], ["0.1999", "7"]]),
        json!([["0.2001", "6"], ["0.2002", "8"]]),
    );
    let sweep = vec![
        book("delta", 2, json!([]), json!([["0.2001", "0"]])),
        book("delta", 3, json!([["0.2", "4"]]), json!([])),
        json!({
            "topic": "publicTrade.DOGEUSDT", "type": "snapshot", "ts": now_ms,
            "data": [
                trade("a", "0.2001", false),
                trade("b", "0.20015", true),
                trade("c", "0.2002", false)
            ]
        }),
    ];
    let linear = runtime.block_on(batched_socket(1, vec![vec![snapshot], sweep]));
    let (nats_url, payloads) = capturing_nats();
    with_bybit_vars(
        &runtime,
        "bybit_live_packets",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear),
        Some("perp"),
        &[
            ("BYBIT_ORDERBOOK_DEPTHS", Some("50")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let instrument = monte_core::InstrumentId::from("BYBIT.DOGEUSDTP");
            let envelopes = crate::test_env::captured_envelopes(&payloads, instrument.as_str(), 2);
            let sequences: Vec<_> = envelopes
                .iter()
                .map(|envelope| envelope.meta.publisher_sequence)
                .collect();
            assert_eq!(
                sequences,
                (0..envelopes.len() as u64).map(Some).collect::<Vec<_>>(),
                "every sequence number published, in order"
            );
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
            // Replay notes each update's venue time for a simulator on venue
            // time; the live stream, which only strategies read, does not
            // carry it.
            assert!(
                replayed
                    .iter()
                    .flat_map(|packet| packet.updates())
                    .all(|update| update.header.venue_timestamp_ns.is_some())
            );
            let replayed: Vec<_> = replayed
                .into_iter()
                .map(|packet| {
                    let mut updates = packet.into_updates();
                    for update in &mut updates {
                        if !matches!(
                            update.payload,
                            monte_engine::MarketDataUpdatePayload::PublicTrade(_)
                        ) {
                            update.header.venue_timestamp_ns = None;
                        }
                    }
                    monte_engine::MarketDataPacket::new(updates)
                })
                .collect();
            assert_eq!(live, replayed);
            crate::test_env::assert_one_aggressor_order(&instrument, &live, 3);

            let sweep = live.last().expect("the sweep's packet").updates();
            assert_eq!(
                sweep
                    .iter()
                    .map(|update| {
                        if update.as_trade_update().is_some() {
                            "trade"
                        } else if update.as_multi_level_book_update().is_some() {
                            "levels"
                        } else {
                            "other"
                        }
                    })
                    .collect::<Vec<_>>(),
                ["levels", "levels", "trade", "trade", "trade"],
                "one cycle for the read, each delta its own level batch"
            );
            let off_book = sweep.iter().filter_map(|update| match &update.payload {
                monte_engine::MarketDataUpdatePayload::PublicTrade(trade) => {
                    Some((trade.is_rpi_trade(), trade.is_book_trade()))
                }
                _ => None,
            });
            assert_eq!(
                off_book.collect::<Vec<_>>(),
                [(false, true), (true, false), (false, true)]
            );
        },
    );
}

/// A connection that stops sending frames (including pongs to our pings),
/// without closing, ends the recorder within `SILENCE_LIMIT`.
#[test]
fn a_silent_connection_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let linear = runtime.block_on(silent_socket());
    with_bybit(
        &runtime,
        "bybit_silent",
        &[("linear", "BTCUSDT")],
        ("ws://unused", &linear.url),
        Some("perp"),
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Bybit linear websocket silent for",
            )
        },
    );
}

/// Reads the next non-ping JSON control frame sent by the recorder.
async fn next_client_op(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
) -> Option<JsonValue> {
    while let Some(Ok(frame)) = ws.next().await {
        if let Message::Text(text) = frame {
            let value: JsonValue = serde_json::from_str(&text).unwrap();
            if value.get("op").and_then(JsonValue::as_str) == Some("ping") {
                continue;
            }
            return Some(value);
        }
    }
    None
}

/// Rebuilds the final book state from replayed packets (price -> size).
fn final_replayed_book(
    packets: &[monte_engine::MarketDataPacket],
) -> (
    std::collections::BTreeMap<u64, f64>,
    std::collections::BTreeMap<u64, f64>,
) {
    let mut bids = std::collections::BTreeMap::new();
    let mut asks = std::collections::BTreeMap::new();
    for packet in packets {
        for update in packet.updates() {
            if let Some(snap) = update.as_book_snapshot() {
                bids.clear();
                asks.clear();
                for level in &snap.bids {
                    if level.quantity() > 0.0 {
                        bids.insert(level.price.to_bits(), level.quantity());
                    }
                }
                for level in &snap.asks {
                    if level.quantity() > 0.0 {
                        asks.insert(level.price.to_bits(), level.quantity());
                    }
                }
            } else if let Some(batch) = update.as_multi_level_book_update() {
                for level in &batch.updates {
                    let side = match level.side {
                        Side::Buy => &mut bids,
                        Side::Sell => &mut asks,
                    };
                    if level.qty_after > 0.0 {
                        side.insert(level.price.to_bits(), level.qty_after);
                    } else {
                        side.remove(&level.price.to_bits());
                    }
                }
            }
        }
    }
    (bids, asks)
}

#[test]
fn fast_and_deep_depths_use_separate_connections() {
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let deep_snap = json!({
        "topic": "orderbook.1000.DOGEUSDT", "type": "snapshot", "ts": now_ms, "cts": now_ms,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "5"], ["0.1990", "9"]],
            "a": [["0.2001", "6"], ["0.2010", "11"]],
            "u": 1, "seq": 1
        }
    });
    let deep_gap = json!({
        "topic": "orderbook.1000.DOGEUSDT", "type": "delta", "ts": now_ms + 5, "cts": now_ms + 5,
        "data": {
            "s": "DOGEUSDT",
            "b": [],
            "a": [["0.2010", "10"]],
            "u": 3, "seq": 1
        }
    });
    let deep_resnap = json!({
        "topic": "orderbook.1000.DOGEUSDT", "type": "snapshot", "ts": now_ms + 8, "cts": now_ms + 8,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "5"], ["0.1990", "9"]],
            "a": [["0.2001", "6"], ["0.2010", "11"]],
            "u": 4, "seq": 1
        }
    });
    let fast_snap = json!({
        "topic": "orderbook.1.DOGEUSDT", "type": "snapshot", "ts": now_ms + 10, "cts": now_ms + 10,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "8"]],
            "a": [["0.2001", "4"]],
            "u": 2, "seq": 2
        }
    });

    let fast_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let deep_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (fast_ops_srv, deep_ops_srv) = (fast_ops.clone(), deep_ops.clone());

    let linear_url = runtime.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut fast_ws = None;
            let mut deep_ws = None;
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                let sub = next_client_op(&mut ws).await.unwrap();
                let is_deep = sub["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|v| v.as_str().unwrap().starts_with("orderbook.200."));
                if is_deep {
                    deep_ops_srv.lock().unwrap().push(sub);
                    deep_ws = Some(ws);
                } else {
                    fast_ops_srv.lock().unwrap().push(sub);
                    fast_ws = Some(ws);
                }
            }
            let (mut fast_ws, mut deep_ws) = (fast_ws.unwrap(), deep_ws.unwrap());
            // Send deep snapshot + gap delta, verify deep lane resubscribes, then re-snapshot.
            deep_ws
                .send(Message::Text(deep_snap.to_string().into()))
                .await
                .unwrap();
            deep_ws
                .send(Message::Text(deep_gap.to_string().into()))
                .await
                .unwrap();
            let unsub = next_client_op(&mut deep_ws).await.unwrap();
            let resub = next_client_op(&mut deep_ws).await.unwrap();
            deep_ops_srv.lock().unwrap().extend([unsub, resub]);
            deep_ws
                .send(Message::Text(deep_resnap.to_string().into()))
                .await
                .unwrap();
            // Now send fresher fast touch, give recorder a beat to process it, then close deep.
            fast_ws
                .send(Message::Text(fast_snap.to_string().into()))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = deep_ws.close(None).await;
            std::future::pending::<()>().await;
        });
        url
    });

    with_bybit_vars(
        &runtime,
        "bybit_split_ws",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear_url),
        Some("perp"),
        &[("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200,1000"))],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            let err = run_until_done(&runtime, run_from_env).expect_err("deep closed");
            assert!(
                err.to_string()
                    .contains("Bybit linear websocket closed by the venue (deep)"),
                "{err:#}"
            );
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            assert_eq!(
                *fast_ops.lock().unwrap(),
                vec![json!({
                    "op": "subscribe",
                    "args": [
                        "orderbook.1.DOGEUSDT",
                        "orderbook.50.DOGEUSDT",
                        "publicTrade.DOGEUSDT",
                    ]
                })]
            );
            assert_eq!(
                *deep_ops.lock().unwrap(),
                vec![
                    json!({
                        "op": "subscribe",
                        "args": ["orderbook.200.DOGEUSDT", "orderbook.1000.DOGEUSDT"]
                    }),
                    json!({"op": "unsubscribe", "args": ["orderbook.1000.DOGEUSDT"]}),
                    json!({"op": "subscribe", "args": ["orderbook.1000.DOGEUSDT"]}),
                ]
            );

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BYBIT.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            let (bids, asks) = final_replayed_book(&packets);
            assert_eq!(bids.get(&0.2000_f64.to_bits()), Some(&8.0));
            assert_eq!(bids.get(&0.1990_f64.to_bits()), Some(&9.0));
            assert_eq!(asks.get(&0.2001_f64.to_bits()), Some(&4.0));
            assert_eq!(asks.get(&0.2010_f64.to_bits()), Some(&11.0));
        },
    );
}

#[test]
fn sbe_fast_lane_merges_with_json_deep_lane_and_records_trades() {
    use super::sbe::test_encode::{self, TradeSpec};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = chrono::Utc::now().timestamp_micros();
    let now_ms = now_us / 1_000;

    let ob50_snap = test_encode::ob_l50(
        now_us,
        1,
        now_us,
        1,
        4,
        0,
        true,
        &[(2001, 6), (2002, 8)],
        &[(2000, 5), (1999, 7)],
        "DOGEUSDT",
    );
    // Depth-1 SBE BBO at seq=2 with RPI prices that must be ignored.
    let bbo = test_encode::best_ob_rpi(
        now_us + 500,
        2,
        now_us + 400,
        2,
        (2001, 4),
        (2000, 999),
        (2000, 9),
        (2001, 999),
        4,
        0,
        "DOGEUSDT",
    );
    // Lost delta on ob.50.sbe (u jumps from 1 to 3) triggers unsubscribe + subscribe on SBE fast lane.
    let ob50_gap = test_encode::ob_l50(
        now_us + 700,
        3,
        now_us + 650,
        3,
        4,
        0,
        false,
        &[(2001, 3)],
        &[],
        "DOGEUSDT",
    );
    let trade = test_encode::public_trade(
        now_us + 900,
        4,
        0,
        &[TradeSpec {
            fill_time_us: now_us + 850,
            price: 2001,
            size: 10,
            seq: 4,
            side: Side::Buy,
            block_trade: Some(false),
            rpi: Some(false),
            exec_id: "sbe-t1",
        }],
        "DOGEUSDT",
    );
    let deep_snap = json!({
        "topic": "orderbook.200.DOGEUSDT", "type": "snapshot", "ts": now_ms, "cts": now_ms,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "5"], ["0.1999", "7"], ["0.1990", "20"]],
            "a": [["0.2001", "6"], ["0.2002", "8"], ["0.2010", "25"]],
            "u": 1, "seq": 1
        }
    });

    let sbe_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let deep_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (sbe_ops_srv, deep_ops_srv) = (sbe_ops.clone(), deep_ops.clone());

    let (sbe_url, deep_url) = runtime.block_on(async move {
        let sbe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let deep_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sbe_url = format!("ws://{}", sbe_listener.local_addr().unwrap());
        let deep_url = format!("ws://{}", deep_listener.local_addr().unwrap());
        let (deep_ready_tx, deep_ready_rx) = oneshot::channel::<()>();

        tokio::spawn(async move {
            let (stream, _) = deep_listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let sub = next_client_op(&mut ws).await.unwrap();
            deep_ops_srv.lock().unwrap().push(sub);
            ws.send(Message::Text(deep_snap.to_string().into()))
                .await
                .unwrap();
            let _ = deep_ready_tx.send(());
            std::future::pending::<()>().await;
        });

        tokio::spawn(async move {
            let (stream, _) = sbe_listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let sub = next_client_op(&mut ws).await.unwrap();
            sbe_ops_srv.lock().unwrap().push(sub);
            // Wait until the deep lane has subscribed and sent its JSON snapshot.
            let _ = deep_ready_rx.await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            for frame in [ob50_snap, bbo, ob50_gap, trade] {
                ws.send(Message::Binary(frame.into())).await.unwrap();
            }
            let unsub = next_client_op(&mut ws).await.unwrap();
            let resub = next_client_op(&mut ws).await.unwrap();
            sbe_ops_srv.lock().unwrap().extend([unsub, resub]);
            let _ = ws.close(None).await;
        });

        (sbe_url, deep_url)
    });

    with_bybit_vars(
        &runtime,
        "bybit_sbe_fast_lane",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &deep_url),
        Some("perp"),
        &[
            ("BYBIT_LINEAR_SBE_WS_URL", Some(sbe_url.as_str())),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200")),
        ],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            let err = run_until_done(&runtime, run_from_env).expect_err("sbe closed");
            assert!(
                err.to_string()
                    .contains("Bybit linear websocket closed by the venue (fast-sbe)"),
                "{err:#}"
            );
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            assert_eq!(
                *sbe_ops.lock().unwrap(),
                vec![
                    json!({
                        "op": "subscribe",
                        "args": [
                            "ob.rpi.1.sbe.DOGEUSDT",
                            "ob.50.sbe.DOGEUSDT",
                            "publicTrade.sbe.DOGEUSDT",
                        ]
                    }),
                    json!({"op": "unsubscribe", "args": ["ob.50.sbe.DOGEUSDT"]}),
                    json!({"op": "subscribe", "args": ["ob.50.sbe.DOGEUSDT"]}),
                ]
            );
            assert_eq!(
                *deep_ops.lock().unwrap(),
                vec![json!({"op": "subscribe", "args": ["orderbook.200.DOGEUSDT"]})]
            );

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BYBIT.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();

            // Verify cross-lane merged book: SBE normal BBO (RPI 999 ignored) + JSON L200 deep levels.
            let (bids, asks) = final_replayed_book(&packets);
            assert_eq!(bids.get(&0.2000_f64.to_bits()), Some(&9.0));
            assert_eq!(bids.get(&0.1999_f64.to_bits()), Some(&7.0));
            assert_eq!(bids.get(&0.1990_f64.to_bits()), Some(&20.0));
            assert_eq!(asks.get(&0.2001_f64.to_bits()), Some(&4.0));
            assert_eq!(asks.get(&0.2002_f64.to_bits()), Some(&8.0));
            assert_eq!(asks.get(&0.2010_f64.to_bits()), Some(&25.0));
            assert!(
                !bids.values().any(|&s| s == 999.0) && !asks.values().any(|&s| s == 999.0),
                "RPI sizes must not appear in the merged book"
            );

            let trade_updates: Vec<_> = packets
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| {
                    u.as_trade_update()
                        .map(|t| (u.header.venue_timestamp_ns, t.price, t.size, t.side))
                })
                .collect();
            assert_eq!(
                trade_updates,
                vec![(Some((now_us + 850) as u64 * 1_000), 0.2001, 10.0, Side::Buy)]
            );
        },
    );
}

/// Silence on the deep lane ends the recorder even while the fast lane stays active.
#[test]
fn a_silent_deep_lane_ends_the_recorder() {
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let deep = runtime.block_on(silent_socket());
    let fast_url = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let _ = next_client_op(&mut ws).await;
            let mut tick = tokio::time::interval(Duration::from_millis(200));
            loop {
                tick.tick().await;
                if ws
                    .send(Message::Text(
                        json!({"op": "pong", "success": true}).to_string().into(),
                    ))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        url
    });
    with_bybit_vars(
        &runtime,
        "bybit_silent_deep",
        &[("linear", "BTCUSDT")],
        ("ws://unused", &deep.url),
        Some("perp"),
        &[
            ("BYBIT_LINEAR_SBE_WS_URL", Some(fast_url.as_str())),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,200")),
        ],
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("deep silent");
            assert!(
                error
                    .to_string()
                    .contains("Bybit linear websocket silent for")
                    && error.to_string().contains("(deep)"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn refresh_config_subscribes_new_markets_on_both_lanes_and_guards_sbe_url_changes() {
    use futures_util::sink;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_bybit_vars(
        &runtime,
        "bybit_refresh_dual",
        &[("linear", "BTCUSDT")],
        ("ws://unused", "ws://deep"),
        Some("perp"),
        &[
            ("BYBIT_LINEAR_SBE_WS_URL", Some("ws://sbe")),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200")),
        ],
        |_| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/bybit_market_event.avsc")).unwrap(),
            ));
            let initial = runtime.block_on(Config::from_env()).unwrap();
            let mut app = CategoryApp::from_config(initial.clone(), schema)
                .unwrap()
                .pop()
                .unwrap();

            // Build a new config that adds DOGEUSDT with the same connection settings.
            let mut added_cfg = initial.clone();
            let mut doge = initial.markets[0].clone();
            doge.symbol = "DOGEUSDT".to_string();
            doge.instrument_symbol = "DOGEUSDTP".to_string();
            added_cfg.markets.push(doge);

            let fast_sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
            let deep_sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
            let make_sink = |out: std::sync::Arc<std::sync::Mutex<Vec<JsonValue>>>| {
                sink::unfold(out, |out, msg: Message| async move {
                    if let Message::Text(text) = msg {
                        out.lock()
                            .unwrap()
                            .push(serde_json::from_str(&text).unwrap());
                    }
                    Ok::<_, WsError>(out)
                })
            };
            let mut fast_sink = Box::pin(make_sink(fast_sent.clone()));
            let mut deep_sink = Box::pin(make_sink(deep_sent.clone()));

            runtime
                .block_on(app.refresh_config(&mut fast_sink, Some(&mut deep_sink), added_cfg))
                .unwrap();
            assert!(app.markets.contains_key("DOGEUSDT"));
            assert_eq!(
                *fast_sent.lock().unwrap(),
                vec![json!({
                    "op": "subscribe",
                    "args": [
                        "ob.rpi.1.sbe.DOGEUSDT",
                        "ob.50.sbe.DOGEUSDT",
                        "publicTrade.sbe.DOGEUSDT",
                    ]
                })]
            );
            assert_eq!(
                *deep_sent.lock().unwrap(),
                vec![json!({"op": "subscribe", "args": ["orderbook.200.DOGEUSDT"]})]
            );

            // Changing sbe_ws_url must not hot-subscribe additional markets (restart required).
            let mut changed_sbe_cfg = initial;
            changed_sbe_cfg.linear_sbe_ws_url = Some("ws://sbe-other".to_string());
            let mut extra = changed_sbe_cfg.markets[0].clone();
            extra.symbol = "ETHUSDT".to_string();
            extra.instrument_symbol = "ETHUSDTP".to_string();
            changed_sbe_cfg.markets.push(extra);

            fast_sent.lock().unwrap().clear();
            deep_sent.lock().unwrap().clear();
            runtime
                .block_on(app.refresh_config(&mut fast_sink, Some(&mut deep_sink), changed_sbe_cfg))
                .unwrap();
            assert!(!app.markets.contains_key("ETHUSDT"));
            assert!(fast_sent.lock().unwrap().is_empty());
            assert!(deep_sent.lock().unwrap().is_empty());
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
    let book = |depth: u16, seq: i64, snapshot: bool, bid: i64| {
        json!({
            "topic": format!("orderbook.{depth}.DOGEUSDT"),
            "type": if snapshot { "snapshot" } else { "delta" },
            "ts": now_ms + seq, "cts": now_ms + seq,
            "data": {"s": "DOGEUSDT", "b": [[bid.to_string(), "1"]], "a": [["200", "1"]],
                     "u": seq, "seq": seq}
        })
    };
    let deep = |seq: i64, snapshot: bool| book(200, seq, snapshot, 100 + seq);
    let touch = |seq: i64| book(1, seq, true, 100 + seq);
    let with =
        |url: &str, vars: &[(&str, Option<&str>)], body: &mut dyn FnMut(&std::path::Path)| {
            with_bybit_vars(
                &runtime,
                "bybit_reconnect",
                &[("linear", "DOGEUSDT")],
                ("ws://unused", url),
                Some("perp"),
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
    let socket = runtime.block_on(reconnecting_lanes("orderbook.200.", None, sessions));
    let (nats_url, payloads) = capturing_nats();
    let vars = [
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        (RECONNECT_LIMIT_ENV, Some("3")),
        ("BYBIT_ORDERBOOK_DEPTHS", Some("1,200")),
    ];
    with(&socket.url, &vars, &mut |root| {
        let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
        let recording = crate::events::recording::Recording::start();
        let error = run_until_done(&runtime, run_from_env).expect_err("gave up");
        recording.assert_reconnected("linear");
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

        let rows = reconnect_books(&root.join("market_data/bybit/linear/events/DOGEUSDT"));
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
        let instrument = monte_core::InstrumentId::from("BYBIT.DOGEUSDTP");
        let live = captured_envelopes(&payloads, instrument.as_str(), rows.len());
        let replay = crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
            .unwrap()
            .load_packets(&instrument, before_ns as u64, after_ns as u64)
            .unwrap();
        let signals = parity_signals(instrument.as_str());
        assert_live_replay_equivalence(instrument, live, replay, &signals);
    });

    let healthy = (frames([deep(10, true)]), frames([touch(11)]));
    assert_both_lanes_make_health(&runtime, "orderbook.200.", healthy, |url| {
        let vars = [
            (RECONNECT_LIMIT_ENV, Some("1")),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,200")),
        ];
        let mut ended = None;
        with(url, &vars, &mut |_| {
            ended = Some(run_until_done(&runtime, run_from_env))
        });
        ended.unwrap()
    });
}
