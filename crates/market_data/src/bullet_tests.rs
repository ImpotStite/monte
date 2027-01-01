//! Unit and end-to-end recorder tests for Bullet perpetual futures.
//! All prices, sizes, timestamps, IDs, and hashes below are invented.
use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::replay::HistoricalMarketDataReader;
use crate::sequenced_obu::CategoryApp;
use crate::test_env::{
    Hangup, Pace, assert_gave_up, assert_live_replay_equivalence, batched_socket,
    captured_envelopes, capturing_nats, frames, parity_signals, reconnect_books,
    reconnecting_socket, run_until_done, scripted_socket, segment_definition, segment_files,
    serve_json, with_recorder_env,
};
use monte_core::InstrumentId;
use monte_engine::MarketDataEngine;
use monte_signals::SignalRegistry;

const SNAPSHOT: &str = r#"{"e":"depthUpdate","E":1798100000100000,"T":1798100000050000,"s":"BTC-USD","U":100,"u":100,"pu":0,"b":[["90000","1.5"],["89999","2.0"]],"a":[["90001","1.2"],["90002","3.0"]],"mt":"s"}"#;
const DELTA: &str = r#"{"e":"depthUpdate","E":1798100000200000,"T":1798100000150000,"s":"BTC-USD","U":101,"u":101,"pu":100,"b":[["89999","0"]],"a":[["90001","0.8"]],"mt":"u"}"#;
const EMPTY_DELTA: &str = r#"{"e":"depthUpdate","E":1798100000300000,"T":1798100000250000,"s":"BTC-USD","U":102,"u":102,"pu":101,"b":[],"a":[],"mt":"u"}"#;
const TRADE: &str = r#"{"e":"aggTrade","E":1798100000120000,"T":1798100000110000,"s":"BTC-USD","a":5001,"p":"90000","q":"0.25","f":5001,"l":5001,"m":true,"th":"0xdeadbeef","lq":false}"#;

fn parse(text: &str) -> Result<ParsedMessage<BulletTradeExtra>> {
    Bullet::parse_message(text)
}

#[test]
fn parses_snapshot_delta_removal_and_empty_update() {
    let ParsedMessage::Obu(snap) = parse(SNAPSHOT).unwrap() else {
        panic!("not a snapshot")
    };
    assert!(snap.full);
    assert!(snap.incremental);
    assert_eq!(snap.pair, "BTC-USD");
    assert_eq!(snap.depth, 100);
    assert_eq!(snap.first_seq, 0);
    assert_eq!(snap.last_seq, 100);
    assert_eq!(snap.timestamp_ns, 1_798_100_000_050_000_000);
    assert_eq!(snap.event_timestamp_ns, Some(1_798_100_000_100_000_000));
    assert_eq!(
        snap.bids,
        [
            Level {
                price: 90000.0,
                size: 1.5
            },
            Level {
                price: 89999.0,
                size: 2.0
            }
        ]
    );

    let ParsedMessage::Obu(delta) = parse(DELTA).unwrap() else {
        panic!("not a delta")
    };
    assert!(!delta.full);
    assert_eq!(delta.first_seq, 100);
    assert_eq!(delta.last_seq, 101);
    assert_eq!(
        delta.bids,
        [Level {
            price: 89999.0,
            size: 0.0
        }]
    );
    assert_eq!(
        delta.asks,
        [Level {
            price: 90001.0,
            size: 0.8
        }]
    );

    let ParsedMessage::Obu(empty) = parse(EMPTY_DELTA).unwrap() else {
        panic!("not an empty delta")
    };
    assert!(!empty.full);
    assert_eq!(empty.first_seq, 101);
    assert_eq!(empty.last_seq, 102);
    assert!(empty.bids.is_empty() && empty.asks.is_empty());
}

#[test]
fn accepts_a_delta_that_spans_several_updates() {
    let frame = DELTA.replace("\"u\":101", "\"u\":103");
    let ParsedMessage::Obu(delta) = parse(&frame).unwrap() else {
        panic!("not a delta")
    };
    assert_eq!((delta.first_seq, delta.last_seq), (100, 103));
}

fn recorder_app(runtime: &tokio::runtime::Runtime) -> CategoryApp<Bullet> {
    let config = runtime.block_on(Bullet::load_config()).unwrap();
    let schema = Box::leak(Box::new(
        apache_avro::Schema::parse_str(Bullet::AVRO_SCHEMA).unwrap(),
    ));
    CategoryApp::from_config(config, schema).unwrap().remove(0)
}

/// A trade removes the best ask, and a refill within the same tick reaches us
/// only as an empty delta. The minute image must repair a valid live Feed, as
/// it does in replay, and keep its depth time so the runtime can charge its age.
#[test]
fn minute_image_repairs_a_valid_live_feed_and_keeps_its_depth_time() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, exchange_info())));
    let (nats, payloads) = capturing_nats();
    with_recorder_env(
        "bullet_minute_image",
        &[json!({"symbol": "BTC-USD"})],
        &[
            ("BULLET_REST_URL", Some(&rest)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
        ],
        |_| {
            let mut app = recorder_app(&runtime);
            let second = 1_000_000_000;
            let start = 1_798_100_000_200_000_000;
            let buy = TRADE
                .replace("\"m\":true", "\"m\":false")
                .replace("\"90000\"", "\"90001\"")
                .replace("\"0.25\"", "\"1.2\"");
            let empty = EMPTY_DELTA.replace("\"pu\":101", "\"pu\":100");
            for (i, frame) in [SNAPSHOT, &buy, &empty].into_iter().enumerate() {
                let received = start + i as i64 * second;
                match parse(frame).unwrap() {
                    ParsedMessage::Obu(obu) => app.handle_obu(obu, received, None).unwrap(),
                    ParsedMessage::Trades(trades) => app.handle_trades(trades, received).unwrap(),
                    other => panic!("{other:?}"),
                }
                app.flush_live().unwrap();
            }
            app.write_due_images(start + 60 * second).unwrap();
            app.flush_live().unwrap();

            let instrument = InstrumentId::from("BULLET.BTCUSDCP");
            let mut engine = MarketDataEngine::from_signal_configs(
                &[],
                [instrument.clone()],
                &SignalRegistry::with_builtins(),
            )
            .unwrap();
            let mut seen = Vec::new();
            for envelope in captured_envelopes(&payloads, "BULLET.BTCUSDCP", 3) {
                let packet = envelope.packet.unwrap();
                let received = packet.timestamp();
                // The live runtime drops tagged images on a valid Feed.
                assert!(!packet.updates()[0].is_recorder_book_snapshot());
                engine.on_packet_signal_notifications(packet);
                let best_ask = engine.feeds[&instrument].sell_book().best().unwrap().price;
                seen.push((received, best_ask));
            }
            assert_eq!(
                seen,
                [
                    (start as u64, 90001.0),
                    ((start + second) as u64, 90002.0),
                    ((start + 2 * second) as u64, 90001.0),
                ]
            );
        },
    );
}

/// Depth frames that arrive but are dropped must not hide a frozen book.
#[test]
fn only_applied_depth_resets_the_quiet_market_warning() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, exchange_info())));
    with_recorder_env(
        "bullet_quiet_market",
        &[json!({"symbol": "BTC-USD"})],
        &[("BULLET_REST_URL", Some(&rest))],
        |_| {
            let mut app = recorder_app(&runtime);
            let limit = Duration::from_secs(60);
            let mut quiet_after = |frame: &str| {
                std::thread::sleep(Duration::from_millis(1));
                let before = tokio::time::Instant::now();
                let ParsedMessage::Obu(obu) = parse(frame).unwrap() else {
                    panic!("not depth")
                };
                app.handle_obu(obu, 1_798_100_000_200_000_000, None)
                    .unwrap();
                // Quiet at this time only if the frame left the timer alone.
                let now = before + limit - Duration::from_nanos(1);
                !app.newly_quiet_markets(now, limit).is_empty()
            };
            let stale = DELTA
                .replace("\"pu\":100", "\"pu\":99")
                .replace("101", "100");
            assert!(quiet_after(DELTA), "delta before any snapshot");
            assert!(!quiet_after(SNAPSHOT), "applied snapshot");
            assert!(quiet_after(&stale), "stale delta");
            assert!(!quiet_after(DELTA), "applied delta");
            assert!(!quiet_after(EMPTY_DELTA), "applied empty delta");
        },
    );
}

#[test]
fn parses_agg_trade_aggressor_side_and_timestamps() {
    let ParsedMessage::Trades(trades) = parse(TRADE).unwrap() else {
        panic!("not a trade")
    };
    let [trade] = trades.as_slice() else {
        panic!("{trades:?}")
    };
    assert_eq!(trade.pair, "BTC-USD");
    assert_eq!(trade.side, Side::Sell); // m: true => buyer was maker => seller aggressed
    assert_eq!(trade.price, 90000.0);
    assert_eq!(trade.size, 0.25);
    assert_eq!(trade.trade_id, "5001");
    assert_eq!(trade.source_sequence, None);
    assert_eq!(trade.timestamp_ns, 1_798_100_000_110_000_000);
    assert_eq!(trade.event_timestamp_ns, Some(1_798_100_000_120_000_000));
    assert_eq!(
        trade.extra,
        BulletTradeExtra {
            tx_hash: "0xdeadbeef".into()
        }
    );

    let ParsedMessage::Trades(buy) = parse(&TRADE.replace("\"m\":true", "\"m\":false")).unwrap()
    else {
        panic!("not a buy trade")
    };
    assert_eq!(buy[0].side, Side::Buy);
}

#[test]
fn rejects_malformed_frames_and_classifies_control_and_error() {
    for (frame, from, to) in [
        (SNAPSHOT, "\"mt\":\"s\"", "\"mt\":\"x\""),
        (SNAPSHOT, "\"U\":100", "\"U\":101"),
        (DELTA, "\"U\":101", "\"U\":-1"),
        (SNAPSHOT, "\"1.5\"", "\"0\""),
        (SNAPSHOT, "1798100000050000", "0"),
        (DELTA, "\"90001\"", "\"NaN\""),
        (TRADE, "\"0.25\"", "\"0\""),
        (TRADE, "\"90000\"", "\"-1\""),
        (TRADE, "1798100000110000", "0"),
    ] {
        assert!(frame.contains(from), "{from}");
        assert!(parse(&frame.replacen(from, to, 1)).is_err(), "{to}");
    }

    for control in [
        r#"{"e":"status","E":1798100000000000,"status":"connected","clientId":"ws_1"}"#,
        r#"{"e":"status","E":1798100000000000,"status":"disconnecting","clientId":"ws_1","reason":"max_duration"}"#,
        r#"{"e":"subscribe","id":1,"E":1798100000000000,"result":"success"}"#,
        r#"{"e":"unsubscribe","id":2,"E":1798100000000000,"result":"success"}"#,
        r#"{"e":"pong","id":3,"E":1798100000000000}"#,
    ] {
        assert_eq!(parse(control).unwrap(), ParsedMessage::Control, "{control}");
    }

    for error in [
        r#"{"e":"error","id":1,"E":1798100000000000,"error":{"code":-1004,"msg":"bad topic"}}"#,
        r#"{"id":1,"E":1798100000000000,"error":{"code":-2010,"msg":"rejected"}}"#,
        r#"{"e":"subscribe","id":1,"E":1798100000000000,"result":"failed"}"#,
    ] {
        assert_eq!(parse(error).unwrap(), ParsedMessage::Error(error.into()));
    }
}

#[test]
fn builds_subscribe_resubscribe_and_ping_messages() {
    let mut id = 1;
    let sub = Bullet::subscribe_messages("perp", "100", None, &["BTC-USD".into()], &mut id);
    assert_eq!(
        sub,
        [
            json!({"method": "SUBSCRIBE", "id": 1, "params": ["BTC-USD@depth100", "BTC-USD@aggTrade"]})
        ]
    );
    let resub = Bullet::resubscribe_obu_messages("perp", "100", &["BTC-USD".into()], &mut id);
    assert_eq!(
        resub,
        [
            json!({"method": "UNSUBSCRIBE", "id": 2, "params": ["BTC-USD@depth100"]}),
            json!({"method": "SUBSCRIBE", "id": 3, "params": ["BTC-USD@depth100"]}),
        ]
    );
    assert_eq!(
        Bullet::ping_message("perp", &mut id),
        json!({"method": "PING", "id": 4})
    );
}

fn exchange_info() -> Value {
    json!({
        "symbols": [{
            "marketId": 1,
            "symbol": "BTC-USD",
            "pair": "BTC-USD",
            "contractType": "CryptoPerp",
            "status": "TRADING",
            "baseAsset": "BTC",
            "quoteAsset": "USD",
            "marginAsset": "USD",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "1", "minPrice": "0", "maxPrice": "0"},
                {"filterType": "LOT_SIZE", "stepSize": "0.0001", "minQty": "0.0001", "maxQty": "0"}
            ]
        }]
    })
}

fn depth_frame(t_us: i64, u: i64, pu: i64, mt: &str, bids: Value, asks: Value) -> Value {
    json!({
        "e": "depthUpdate",
        "E": t_us + 500,
        "T": t_us,
        "s": "BTC-USD",
        "U": u,
        "u": u,
        "pu": pu,
        "b": bids,
        "a": asks,
        "mt": mt,
    })
}

fn trade_frame(t_us: i64, a: u64, price: &str, qty: &str, m: bool) -> Value {
    json!({
        "e": "aggTrade",
        "E": t_us + 400,
        "T": t_us,
        "s": "BTC-USD",
        "a": a,
        "p": price,
        "q": qty,
        "f": a,
        "l": a,
        "m": m,
        "th": format!("0xtx{a}"),
        "lq": false,
    })
}

/// Covers: trade before first snapshot, snapshot, change, removal, empty update
/// advancing `u` without false gap, wrong `pu` gap triggering resubscribe +
/// recovery, sequence reset on a new snapshot, and live == replay parity.
#[test]
fn end_to_end_sequence_chain_gap_reset_and_live_replay_parity() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|target, _| {
        assert_eq!(target, "/fapi/v1/exchangeInfo");
        (200, exchange_info())
    }));
    let (nats, payloads) = capturing_nats();
    let base_us = chrono::Utc::now().timestamp_micros();

    // 1. Trade before first snapshot (must not seed the book, must be recorded).
    // 2. Snapshot u=100.
    // 3. Delta u=101, pu=100 (updates ask 90001 -> 0.8, removes bid 89999 -> 0).
    // 4. Empty delta u=102, pu=101 (advances u without emitting an empty row).
    // 5. Delta u=103, pu=102 (proves empty update advanced u; no false gap!).
    // 6. Wrong pu delta u=105, pu=104 (gap -> clears book, emits empty snapshot, resubscribes).
    // 7. Recovery snapshot with RESET sequence u=1, pu=0 (accepted without checking pu).
    // 8. Delta u=2, pu=1 (proves sequence reset took effect).
    // 9. Two same-side trades with different venue timestamps in one socket read.
    let batches = vec![
        vec![trade_frame(base_us, 1001, "90000", "0.1", true)],
        vec![depth_frame(
            base_us + 1_000,
            100,
            0,
            "s",
            json!([["90000", "1.5"], ["89999", "2.0"]]),
            json!([["90001", "1.2"], ["90002", "3.0"]]),
        )],
        vec![depth_frame(
            base_us + 101_000,
            101,
            100,
            "u",
            json!([["89999", "0"]]),
            json!([["90001", "0.8"]]),
        )],
        vec![depth_frame(
            base_us + 201_000,
            102,
            101,
            "u",
            json!([]),
            json!([]),
        )],
        vec![depth_frame(
            base_us + 301_000,
            103,
            102,
            "u",
            json!([["90000", "1.75"]]),
            json!([]),
        )],
        vec![depth_frame(
            base_us + 401_000,
            105,
            104,
            "u",
            json!([["90000", "9.0"]]),
            json!([]),
        )],
        vec![depth_frame(
            base_us + 501_000,
            1,
            0,
            "s",
            json!([["90000", "2.0"]]),
            json!([["90001", "1.0"]]),
        )],
        vec![depth_frame(
            base_us + 601_000,
            2,
            1,
            "u",
            json!([["90000", "2.5"]]),
            json!([]),
        )],
        vec![
            trade_frame(base_us + 701_000, 1005, "90001", "0.2", false),
            trade_frame(base_us + 702_000, 1009, "90001", "0.3", false),
        ],
    ];
    let socket = runtime.block_on(batched_socket(1, batches));
    with_recorder_env(
        "bullet_parity",
        &[json!({"symbol": "BTC-USD"})],
        &[
            ("BULLET_REST_URL", Some(&rest)),
            ("BULLET_WS_URL", Some(&socket)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
            (RECONNECT_LIMIT_ENV, Some("0")),
        ],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );

            let name = "BULLET.BTCUSDCP";
            let market_data = root.join("market_data");
            let segments = segment_files(&market_data.join("bullet/perp/events/BTC-USD"));
            assert_eq!(segments.len(), 1);
            let def: bullet::MarketDefinition = segment_definition(&segments[0]);
            assert_eq!(def.instrument, name);
            assert_eq!(def.symbol, "BTC-USD");

            // 8 emitted batches (empty delta u=102 emits no row/envelope).
            let live = captured_envelopes(&payloads, name, 8);
            let instrument = InstrumentId::from(name);
            let now_ns = base_us as u64 * 1_000;
            let replay = HistoricalMarketDataReader::new(Some(market_data))
                .unwrap()
                .load_packets(
                    &instrument,
                    now_ns - 60_000_000_000,
                    now_ns + 60_000_000_000,
                )
                .unwrap();

            // Verify two same-side prints in one socket read preserve both distinct venue timestamps.
            let last_trade_pkt = replay.last().unwrap();
            assert_eq!(last_trade_pkt.updates().len(), 2);
            let trade_vts: Vec<_> = last_trade_pkt
                .updates()
                .iter()
                .map(|u| u.header.venue_timestamp_ns)
                .collect();
            assert_eq!(
                trade_vts,
                [
                    Some((base_us + 701_000) as u64 * 1_000),
                    Some((base_us + 702_000) as u64 * 1_000),
                ]
            );

            // Live must keep them too: replay parity alone skips a missing live time.
            let live_vts: Vec<_> = live
                .last()
                .unwrap()
                .packet
                .as_ref()
                .unwrap()
                .updates()
                .iter()
                .map(|u| u.header.venue_timestamp_ns)
                .collect();
            assert_eq!(live_vts, trade_vts);

            // The first row is a trade, so an empty snapshot precedes it: a
            // book left by a previous process must not survive the restart.
            for first in [live[0].packet.clone().unwrap(), replay[0].clone()] {
                let mut engine = MarketDataEngine::from_signal_configs(
                    &[],
                    [instrument.clone()],
                    &SignalRegistry::with_builtins(),
                )
                .unwrap();
                // Stands in for the previous process's last book.
                engine.on_packet_signal_notifications(replay[1].clone());
                assert!(engine.feeds[&instrument].is_valid());
                engine.on_packet_signal_notifications(first);
                assert!(!engine.feeds[&instrument].is_valid());
            }

            // Replay all packets and verify book transitions.
            let mut engine = MarketDataEngine::from_signal_configs(
                &[],
                [instrument.clone()],
                &SignalRegistry::with_builtins(),
            )
            .unwrap();
            let mut saw_invalid_after_first_trade = false;
            let mut saw_invalid_on_gap = false;
            for (idx, packet) in replay.iter().enumerate() {
                engine.on_packet_signal_notifications(packet.clone());
                if idx == 0 {
                    assert!(!engine.feeds[&instrument].is_valid());
                    saw_invalid_after_first_trade = true;
                }
                if idx > 1 && !engine.feeds[&instrument].is_valid() {
                    saw_invalid_on_gap = true;
                }
            }
            assert!(saw_invalid_after_first_trade);
            assert!(saw_invalid_on_gap);
            assert!(engine.feeds[&instrument].is_valid());
            let bids: Vec<_> = engine.feeds[&instrument]
                .buy_book()
                .levels()
                .iter()
                .map(|l| (l.price, l.quantity()))
                .collect();
            let asks: Vec<_> = engine.feeds[&instrument]
                .sell_book()
                .levels()
                .iter()
                .map(|l| (l.price, l.quantity()))
                .collect();
            assert_eq!(bids, [(90000.0, 2.5)]);
            // Two leading buy trades (0.2 + 0.3 @ 90001) clean the resting 1.0 ask to 0.5.
            assert_eq!(asks, [(90001.0, 0.5)]);

            // Verify live NATS output equals replay output across parity signals.
            assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
        },
    );
}

#[test]
fn reconnect_clears_book_and_recovers_on_new_snapshot() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, exchange_info())));
    let base_us = chrono::Utc::now().timestamp_micros();

    let first_conn = frames([
        depth_frame(
            base_us,
            10,
            0,
            "s",
            json!([["90000", "1.0"]]),
            json!([["90001", "1.0"]]),
        ),
        json!({"e": "status", "E": base_us + 1_000, "status": "disconnecting", "clientId": "ws_1", "reason": "max_duration"}),
    ]);
    let second_conn = frames([depth_frame(
        base_us + 2_000,
        1,
        0,
        "s",
        json!([["90005", "3.0"]]),
        json!([["90006", "4.0"]]),
    )]);
    let socket = runtime.block_on(reconnecting_socket(
        1,
        Pace::Now,
        vec![(first_conn, Hangup::Away), (second_conn, Hangup::Drop)],
    ));
    with_recorder_env(
        "bullet_reconnect",
        &[json!({"symbol": "BTC-USD"})],
        &[
            ("BULLET_REST_URL", Some(&rest)),
            ("BULLET_WS_URL", Some(&socket.url)),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ],
        |root| {
            let result = run_until_done(&runtime, run_from_env);
            assert_gave_up(result, &socket, 1, "Bullet websocket");
            let rows = reconnect_books(&root.join("market_data/bullet/perp/events/BTC-USD"));
            assert_eq!(
                rows,
                [
                    "Snapshot [90000.0]",
                    "Snapshot []",
                    "Snapshot [90005.0]",
                    "Snapshot []",
                ]
            );
        },
    );
}

#[test]
fn consecutive_pu_gaps_stop_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, exchange_info())));
    let base_us = chrono::Utc::now().timestamp_micros();
    let socket = runtime.block_on(scripted_socket(
        1,
        vec![
            depth_frame(
                base_us,
                10,
                0,
                "s",
                json!([["90000", "1.0"]]),
                json!([["90001", "1.0"]]),
            ),
            depth_frame(
                base_us + 1_000,
                12,
                11,
                "u",
                json!([["90000", "2.0"]]),
                json!([]),
            ),
            depth_frame(
                base_us + 2_000,
                20,
                0,
                "s",
                json!([["90000", "1.0"]]),
                json!([["90001", "1.0"]]),
            ),
            depth_frame(
                base_us + 3_000,
                22,
                21,
                "u",
                json!([["90000", "2.0"]]),
                json!([]),
            ),
            depth_frame(
                base_us + 4_000,
                30,
                0,
                "s",
                json!([["90000", "1.0"]]),
                json!([["90001", "1.0"]]),
            ),
            depth_frame(
                base_us + 5_000,
                32,
                31,
                "u",
                json!([["90000", "2.0"]]),
                json!([]),
            ),
        ],
    ));
    with_recorder_env(
        "bullet_gap_limit",
        &[json!({"symbol": "BTC-USD"})],
        &[
            ("BULLET_REST_URL", Some(&rest)),
            ("BULLET_WS_URL", Some(&socket.url)),
            (RECONNECT_LIMIT_ENV, Some("0")),
        ],
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("gap limit");
            assert!(
                error.to_string().contains("3 consecutive sequence gaps"),
                "{error:#}"
            );
        },
    );
}
