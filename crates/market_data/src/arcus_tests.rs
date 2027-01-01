//! Unit and end-to-end recorder tests for Arcus perpetual futures.
//! All prices, sizes, timestamps, IDs and addresses below are invented.
use super::*;
use crate::recorder_websocket::{RECONNECT_LIMIT_ENV, RateLimited};
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::{
    Hangup, Pace, archived_rows, assert_gave_up, assert_live_replay_equivalence, batched_socket,
    captured_envelopes, capturing_nats, frames, parity_signals, reconnect_books,
    reconnecting_socket, run_until_done, scripted_socket, segment_definition, segment_files,
    serve_json, with_recorder_env,
};
use monte_core::InstrumentId;
use monte_engine::MarketDataEngine;
use monte_signals::SignalRegistry;

const T_US: i64 = 1_798_100_000_000_000;

fn parse(frame: &Value) -> Result<ParsedMessage<ArcusTradeExtra>> {
    Arcus::parse_message(&frame.to_string())
}

fn book_frame(kind: &str, channel: &str, t_us: i64, seq: i64, bids: Value, asks: Value) -> Value {
    json!({"type": kind, "channel": channel, "id": "BTC-USD", "contents": {
        "bids": bids, "asks": asks,
        "lastSequenceId": seq, "globalSequenceId": 10 * seq, "timestamp": t_us,
    }})
}

fn delta(t_us: i64, seq: i64, bids: Value, asks: Value) -> Value {
    book_frame("channel_data", "l2OrderbookUpdates", t_us, seq, bids, asks)
}

fn image(t_us: i64, seq: i64, bids: Value, asks: Value) -> Value {
    book_frame("channel_data", "l2Orderbook", t_us, seq, bids, asks)
}

fn fill(t_us: i64, id: u64, seq: i64, side: &str, price: &str, size: &str) -> Value {
    json!({
        "marketDisplayName": "BTC-USD", "marketId": 1, "side": side, "price": price,
        "size": size, "tradeId": id.to_string(), "timestamp": t_us,
        "makerOrderId": format!("a{id}"), "takerOrderId": "b1",
        "makerAddress": "0xaa", "takerAddress": "0xbb", "sequenceNumber": seq,
    })
}

fn trade(fills: Vec<Value>) -> Value {
    json!({"type": "channel_data", "channel": "trades", "id": "BTC-USD", "contents": fills})
}

fn stopped() -> Value {
    json!({"type": "unsubscribed", "channel": "l2Orderbook", "id": "BTC-USD"})
}

fn listed() -> Value {
    json!({"markets": [{
        "marketDisplayName": "BTC-USD", "marketId": 1, "status": "ONLINE", "type": "PERPETUAL",
        "category": "CRYPTO", "baseAsset": "BTC", "quoteAsset": "USD", "tickSize": "0.1",
        "stepSize": "0.00000001", "tickTiers": [{"tick": "0.1"}], "minOrderNotional": "5",
        "minOrderSize": "0.0001", "maxOrderSize": "10000",
    }]})
}

#[test]
fn parses_deltas_images_and_the_end_of_the_image_channel() {
    let ParsedMessage::Windowed(update) = parse(&delta(
        T_US,
        7,
        json!([["90000", "0"], ["89999.5", "0.25"]]),
        json!([]),
    ))
    .unwrap() else {
        panic!("not a delta")
    };
    assert_eq!(update.kind, WindowedKind::Delta);
    assert_eq!(
        (update.pair.as_str(), update.market_seq, update.global_seq),
        ("BTC-USD", 7, 70)
    );
    assert_eq!(update.timestamp_ns, T_US * 1_000);
    assert_eq!(
        update.bids[0],
        Level {
            price: 90_000.0,
            size: 0.0
        }
    );
    assert_eq!(
        update.bids[1],
        Level {
            price: 89_999.5,
            size: 0.25
        }
    );

    for (kind, expected) in [
        ("channel_data", WindowedKind::PeriodicImage),
        ("subscribed", WindowedKind::SubscribeImage),
    ] {
        let frame = book_frame(
            kind,
            "l2Orderbook",
            T_US,
            7,
            json!([["90000", "1"]]),
            json!([]),
        );
        let ParsedMessage::Windowed(image) = parse(&frame).unwrap() else {
            panic!("not an image")
        };
        assert_eq!(image.kind, expected);
    }
    let ParsedMessage::Windowed(end) = parse(&stopped()).unwrap() else {
        panic!("not a stop")
    };
    assert_eq!(end.kind, WindowedKind::ImagesStopped);
}

#[test]
fn parses_every_fill_of_a_taker_order_with_the_taker_side() {
    let frame = trade(vec![
        fill(T_US, 1, 70, "SELL", "90000", "0.25"),
        fill(T_US, 2, 70, "SELL", "89999.9", "1"),
    ]);
    let ParsedMessage::Trades(fills) = parse(&frame).unwrap() else {
        panic!("not trades")
    };
    assert_eq!(fills.len(), 2);
    assert_eq!(
        fills[1],
        ParsedTrade {
            pair: "BTC-USD".into(),
            side: Side::Sell,
            price: 89_999.9,
            size: 1.0,
            trade_id: "2".into(),
            source_sequence: Some(70),
            timestamp_ns: T_US * 1_000,
            event_timestamp_ns: None,
            extra: ArcusTradeExtra {
                taker_order_id: "b1".into(),
                maker_order_id: "a2".into(),
                taker_address: "0xbb".into(),
                maker_address: "0xaa".into(),
            },
        }
    );
    let ParsedMessage::Trades(buy) =
        parse(&trade(vec![fill(T_US, 1, 70, "BUY", "90000", "0.25")])).unwrap()
    else {
        panic!("not trades")
    };
    assert_eq!(buy[0].side, Side::Buy);
}

#[test]
fn classifies_control_and_error_frames_and_rejects_malformed_ones() {
    for control in [
        json!({"type": "connected", "connection_id": "1"}),
        json!({"type": "pong"}),
        json!({"type": "subscribed", "channel": "trades", "id": "BTC-USD", "contents": {}}),
        // Can predate the first delta, so it seeds nothing.
        book_frame(
            "subscribed",
            "l2OrderbookUpdates",
            T_US,
            7,
            json!([]),
            json!([]),
        ),
        // An OFFLINE market.
        json!({"type": "subscribed", "channel": "l2Orderbook", "id": "BTC-USD", "contents": {}}),
        json!({"type": "degraded", "channel": "l2Orderbook", "id": "BTC-USD",
               "reason": "snapshot_stale", "retryAfterMs": 500}),
    ] {
        assert_eq!(
            parse(&control).unwrap(),
            ParsedMessage::Control,
            "{control}"
        );
    }
    for message in [
        "Invalid market 'FOO-USD'",
        "Message rate limit exceeded",
        "Not subscribed to trades:BTC-USD",
        "Already subscribed to l2OrderbookUpdates:BTC-USD",
        "an \"escaped\" message",
    ] {
        let error = json!({"type": "error", "message": message});
        assert_eq!(
            parse(&error).unwrap(),
            ParsedMessage::Error(error.to_string())
        );
    }

    let level = |price: &str, size: &str| json!([[price, size]]);
    for bad in [
        delta(0, 7, json!([]), json!([])),
        delta(T_US, -1, json!([]), json!([])),
        delta(T_US, 7, level("NaN", "1"), json!([])),
        delta(T_US, 7, level("90000", "-1"), json!([])),
        image(T_US, 7, level("90000", "0"), json!([])),
        json!({"type": "channel_data", "channel": "l2OrderbookUpdates", "id": "BTC-USD",
               "contents": {}}),
        trade(vec![fill(T_US, 1, 70, "HOLD", "90000", "1")]),
        trade(vec![fill(T_US, 1, 70, "BUY", "90000", "0")]),
        trade(vec![fill(0, 1, 70, "BUY", "90000", "1")]),
    ] {
        assert!(parse(&bad).is_err(), "{bad}");
    }
}

#[test]
fn builds_subscribe_and_image_messages() {
    let subscribe = Arcus::subscribe_messages("perp", "100", None, &["BTC-USD".into()], &mut 1);
    assert_eq!(
        subscribe,
        [
            json!({"type": "subscribe", "channel": "l2OrderbookUpdates", "id": "BTC-USD", "nLevels": 100}),
            json!({"type": "subscribe", "channel": "trades", "id": "BTC-USD"}),
            json!({"type": "subscribe", "channel": "l2Orderbook", "id": "BTC-USD", "nLevels": 100}),
        ]
    );
    assert_eq!(
        Arcus::image_message("BTC-USD", "100", false),
        json!({"type": "unsubscribe", "channel": "l2Orderbook", "id": "BTC-USD"})
    );
}

/// Arcus refused to stop BTC images once on 2026-12-29, 36 minutes into a
/// recording. Sending the stop before the start took effect gives these
/// replies: the stop is refused, the images start anyway, and a new start is
/// refused.
#[test]
fn a_refused_image_request_does_not_stop_the_recorder() {
    let refused = |state: &str| json!({"type": "error", "message": format!("{state} subscribed to l2Orderbook:BTC-USD")});
    for (state, kind) in [
        ("Not", WindowedKind::ImagesStopped),
        ("Already", WindowedKind::ImagesStarted),
    ] {
        assert_eq!(parse(&refused(state)).unwrap(), images("BTC-USD", kind));
    }

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listed())));
    let t = chrono::Utc::now().timestamp_micros();
    let bid = |price: &str| json!([[price, "1"]]);
    let ask = || json!([["90010", "1"]]);
    let connection = frames([
        delta(t, 10, bid("90000"), json!([])),
        image(t, 10, bid("90000"), ask()),
        refused("Not"),
        delta(t + 1, 11, bid("90001"), json!([])),
        // 12 is missing: the book clears and asks for images again.
        delta(t + 3, 13, bid("90003"), json!([])),
        refused("Already"),
        image(t + 3, 13, bid("90003"), ask()),
    ]);
    let socket = runtime.block_on(reconnecting_socket(
        3,
        Pace::Now,
        vec![(connection, Hangup::Away)],
    ));
    with_recorder_env(
        "arcus_refused_images",
        &[json!({"market": "BTC-USD"})],
        &[
            ("ARCUS_REST_URL", Some(&rest)),
            ("ARCUS_WS_URL", Some(&socket.url)),
            (RECONNECT_LIMIT_ENV, Some("0")),
        ],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            assert_eq!(
                reconnect_books(&root.join("market_data/arcus/perp/events/BTC-USD")),
                // The helper prints no levels for an L2Update.
                [
                    "Snapshot [90000.0]",
                    "L2Update []",
                    "Snapshot []",
                    "Snapshot [90003.0]"
                ]
            );
        },
    );
}

/// A trade before the book, a subscribe image that lags the first delta, a
/// bridging image, a removal, a gap, recovery, and two trades of different
/// venue times in one read. Live and replay must agree throughout.
#[test]
fn end_to_end_seed_gap_recovery_and_live_replay_parity() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|target, _| {
        assert_eq!(target, "/v1/markets");
        (200, listed())
    }));
    let (nats, payloads) = capturing_nats();
    let t = chrono::Utc::now().timestamp_micros();
    let bids = || json!([["90000", "1.5"], ["89999", "2"]]);
    let asks = || json!([["90001", "1.2"], ["90002", "3"]]);
    let mut same_event = delta(t + 8_000, 108, json!([["90000", "2.5"]]), json!([]));
    same_event["contents"]["globalSequenceId"] = json!(1_070);
    let batches = vec![
        vec![trade(vec![fill(t, 1, 990, "SELL", "90000", "0.1")])],
        // Predates delta 103, so 101 and 102 may be missing: holds.
        vec![book_frame(
            "subscribed",
            "l2Orderbook",
            t,
            100,
            bids(),
            asks(),
        )],
        vec![delta(t + 3_000, 103, json!([["90000", "1.75"]]), json!([]))],
        vec![image(t + 2_000, 102, bids(), asks())],
        vec![stopped()],
        vec![delta(
            t + 4_000,
            104,
            json!([["89999", "0"]]),
            json!([["90001", "0.8"]]),
        )],
        // 105 is missing: the book clears.
        vec![delta(t + 6_000, 106, json!([["90000", "9"]]), json!([]))],
        vec![delta(t + 7_000, 107, json!([]), json!([["90001", "1"]]))],
        vec![image(
            t + 6_000,
            106,
            json!([["90000", "9"]]),
            json!([["90001", "0.8"]]),
        )],
        // One exchange event can send several deltas.
        vec![same_event],
        vec![
            trade(vec![fill(t + 9_000, 2, 1_090, "BUY", "90001", "0.2")]),
            trade(vec![fill(t + 10_000, 3, 1_100, "BUY", "90001", "0.3")]),
        ],
    ];
    let socket = runtime.block_on(batched_socket(3, batches));
    with_recorder_env(
        "arcus_parity",
        &[json!({"market": "BTC-USD"})],
        &[
            ("ARCUS_REST_URL", Some(&rest)),
            ("ARCUS_WS_URL", Some(&socket)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
            (RECONNECT_LIMIT_ENV, Some("0")),
        ],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );

            let name = "ARCUS.BTCUSDGP";
            let market_data = root.join("market_data");
            let segments = segment_files(&market_data.join("arcus/perp/events/BTC-USD"));
            assert_eq!(segments.len(), 1);
            let definition: arcus::MarketDefinition = segment_definition(&segments[0]);
            assert_eq!(
                (definition.instrument.as_str(), definition.market.as_str()),
                (name, "BTC-USD")
            );

            // Rows: (type, source sequence, exchange-wide sequence).
            let rows: Vec<_> = archived_rows(&segments[0])
                .iter()
                .map(|row| {
                    (
                        row["eventType"].as_str().unwrap().to_owned(),
                        row["sourceSequence"].as_i64(),
                        row["globalSequence"].as_i64(),
                    )
                })
                .collect();
            let row = |kind: &str, source, global| (kind.to_owned(), source, global);
            assert_eq!(
                rows,
                [
                    row("Snapshot", None, None),
                    row("Trade", Some(990), Some(990)),
                    row("Snapshot", Some(103), Some(1_030)),
                    row("L2Update", Some(104), Some(1_040)),
                    row("Snapshot", None, None),
                    row("Snapshot", Some(107), Some(1_070)),
                    row("L2Update", Some(108), Some(1_070)),
                    row("Trade", Some(1_090), Some(1_090)),
                    row("Trade", Some(1_100), Some(1_100)),
                ]
            );

            let live = captured_envelopes(&payloads, name, 7);
            let instrument = InstrumentId::from(name);
            let now_ns = t as u64 * 1_000;
            let minute = 60_000_000_000;
            let replay = HistoricalMarketDataReader::new(Some(market_data))
                .unwrap()
                .load_packets(&instrument, now_ns - minute, now_ns + minute)
                .unwrap();
            let last_trades = replay.last().unwrap();
            let times: Vec<_> = last_trades
                .updates()
                .iter()
                .map(|update| update.header.venue_timestamp_ns)
                .collect();
            assert_eq!(times, [Some(now_ns + 9_000_000), Some(now_ns + 10_000_000)]);

            let mut engine = MarketDataEngine::from_signal_configs(
                &[],
                [instrument.clone()],
                &SignalRegistry::with_builtins(),
            )
            .unwrap();
            let mut states = Vec::new();
            for packet in &replay {
                engine.on_packet_signal_notifications(packet.clone());
                let feed = &engine.feeds[&instrument];
                let side = |levels: &std::collections::VecDeque<monte_feed::FeedBookLevel>| -> Vec<(f64, f64)> {
                    levels.iter().map(|level| (level.price, level.quantity())).collect()
                };
                states.push(feed.is_valid().then(|| {
                    (
                        side(feed.buy_book().levels()),
                        side(feed.sell_book().levels()),
                    )
                }));
            }
            let seeded = (
                vec![(90_000.0, 1.75), (89_999.0, 2.0)],
                vec![(90_001.0, 1.2), (90_002.0, 3.0)],
            );
            let recovered = |bid| Some((vec![(90_000.0, bid)], vec![(90_001.0, 1.0)]));
            assert_eq!(
                states,
                [
                    None,
                    Some(seeded),
                    Some((
                        vec![(90_000.0, 1.75)],
                        vec![(90_001.0, 0.8), (90_002.0, 3.0)]
                    )),
                    None,
                    recovered(9.0),
                    recovered(2.5),
                    // The book update a trade caused arrives on its own.
                    recovered(2.5),
                ]
            );
            assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
        },
    );
}

#[test]
fn a_reconnect_clears_the_book_and_seeds_from_the_new_connection_only() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listed())));
    let t = chrono::Utc::now().timestamp_micros();
    let connection = |seq: i64, bid: &str| {
        frames([
            delta(t + seq, seq, json!([[bid, "1"]]), json!([])),
            image(t + seq, seq, json!([[bid, "1"]]), json!([["90010", "1"]])),
        ])
    };
    let socket = runtime.block_on(reconnecting_socket(
        3,
        Pace::Now,
        vec![
            (connection(10, "90000"), Hangup::Away),
            // The sequence continued while we were away. It is not a gap.
            (connection(50, "90005"), Hangup::Drop),
        ],
    ));
    with_recorder_env(
        "arcus_reconnect",
        &[json!({"market": "BTC-USD"})],
        &[
            ("ARCUS_REST_URL", Some(&rest)),
            ("ARCUS_WS_URL", Some(&socket.url)),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ],
        |root| {
            let result = run_until_done(&runtime, run_from_env);
            assert_gave_up(result, &socket, 1, "Arcus websocket");
            assert_eq!(
                reconnect_books(&root.join("market_data/arcus/perp/events/BTC-USD")),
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

/// Markets taken out of the config stay subscribed, so replacing entries can
/// pass the limit even though every config is within it.
#[test]
fn a_refresh_counts_the_markets_already_subscribed() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listed())));
    let env = [("ARCUS_REST_URL", Some(rest.as_str()))];
    with_recorder_env(
        "arcus_refresh",
        &[json!({"market": "BTC-USD"})],
        &env,
        |_| {
            let schema = Box::leak(Box::new(
                apache_avro::Schema::parse_str(Arcus::AVRO_SCHEMA).unwrap(),
            ));
            let initial = runtime.block_on(config()).unwrap();
            let mut app = CategoryApp::<Arcus>::from_config(initial.clone(), schema)
                .unwrap()
                .remove(0);
            let mut refresh = |pairs: std::ops::Range<usize>| {
                let mut updated = initial.clone();
                updated.markets = pairs
                    .map(|n| MarketConfig {
                        pair: format!("M{n}-USD"),
                        ..initial.markets[0].clone()
                    })
                    .collect();
                let mut sent = Vec::new();
                let sink =
                    futures_util::sink::unfold(&mut sent, |sent: &mut Vec<_>, message| async {
                        sent.push(message);
                        Ok::<_, tokio_tungstenite::tungstenite::Error>(sent)
                    });
                runtime
                    .block_on(app.refresh_config(&mut Box::pin(sink), updated))
                    .unwrap();
                sent.len()
            };
            // Beside BTC, 32 more fill the connection: three subscriptions each
            // while their books seed.
            assert_eq!(refresh(0..32), 96);
            assert_eq!(refresh(1..33), 0, "one replaced market would make 34");
        },
    );
}

/// A recorder started during a halt waits for the market, and seeds its book
/// from the first image after it reopens.
#[test]
fn a_halted_market_seeds_when_it_reopens() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut halted = listed();
    halted["markets"][0]["status"] = json!("OFFLINE");
    let rest = runtime.block_on(serve_json(move |_, _| (200, halted.clone())));
    let t = chrono::Utc::now().timestamp_micros();
    let empty = |channel: &str| json!({"type": "subscribed", "channel": channel, "id": "BTC-USD", "contents": {}});
    let connection = frames([
        empty("l2OrderbookUpdates"),
        empty("trades"),
        empty("l2Orderbook"),
        delta(t, 10, json!([["90000", "1"]]), json!([])),
        image(t, 10, json!([["90000", "1"]]), json!([["90010", "1"]])),
    ]);
    let socket = runtime.block_on(reconnecting_socket(
        3,
        Pace::Now,
        vec![(connection, Hangup::Away)],
    ));
    with_recorder_env(
        "arcus_halted",
        &[json!({"market": "BTC-USD"})],
        &[
            ("ARCUS_REST_URL", Some(&rest)),
            ("ARCUS_WS_URL", Some(&socket.url)),
            (RECONNECT_LIMIT_ENV, Some("0")),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let books = reconnect_books(&root.join("market_data/arcus/perp/events/BTC-USD"));
            assert_eq!(books[0], "Snapshot [90000.0]", "{books:?}");
        },
    );
}

#[test]
fn consecutive_gaps_stop_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listed())));
    let t = chrono::Utc::now().timestamp_micros();
    let book = || (json!([["90000", "1"]]), json!([["90001", "1"]]));
    let mut messages = Vec::new();
    // Each image seeds the book, and the next delta skips a number.
    for seq in (100..108).step_by(2) {
        let (bids, asks) = book();
        messages.push(delta(t + seq, seq, json!([]), json!([])));
        messages.push(image(t + seq, seq, bids, asks));
    }
    let socket = runtime.block_on(scripted_socket(3, messages));
    with_recorder_env(
        "arcus_gap_limit",
        &[json!({"market": "BTC-USD"})],
        &[
            ("ARCUS_REST_URL", Some(&rest)),
            ("ARCUS_WS_URL", Some(&socket.url)),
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

/// The rate limit covers the host, so exiting to be restarted at once would
/// only use up more of it. The recorder clears its books, waits, and seeds them
/// from a new connection.
#[test]
fn a_rate_limit_error_reconnects_after_a_wait() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listed())));
    let t = chrono::Utc::now().timestamp_micros();
    let connection = |seq: i64, bid: &str| {
        vec![
            delta(t + seq, seq, json!([[bid, "1"]]), json!([])),
            image(t + seq, seq, json!([[bid, "1"]]), json!([["90010", "1"]])),
        ]
    };
    let mut limited = connection(10, "90000");
    limited.push(json!({"type": "error", "message": "Message rate limit exceeded"}));
    let socket = runtime.block_on(reconnecting_socket(
        3,
        Pace::Now,
        vec![
            (frames(limited), Hangup::Drop),
            (frames(connection(50, "90005")), Hangup::Drop),
        ],
    ));
    with_recorder_env(
        "arcus_rate_limit",
        &[json!({"market": "BTC-USD"})],
        &[
            ("ARCUS_REST_URL", Some(&rest)),
            ("ARCUS_WS_URL", Some(&socket.url)),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ],
        |root| {
            let started = std::time::Instant::now();
            let result = run_until_done(&runtime, run_from_env);
            assert!(
                started.elapsed() >= Duration::from_millis(500),
                "{:?}",
                started.elapsed()
            );
            assert_gave_up(result, &socket, 1, "Arcus websocket");
            assert_eq!(
                reconnect_books(&root.join("market_data/arcus/perp/events/BTC-USD")),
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

/// Image requests past the message budget wait for room, in order. So does a
/// reconnect, before it opens a socket.
#[test]
fn messages_stay_within_the_rate_limit() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listed())));
    let env = [("ARCUS_REST_URL", Some(rest.as_str()))];
    with_recorder_env(
        "arcus_budget",
        &[json!({"market": "BTC-USD"})],
        &env,
        |_| {
            let schema = Box::leak(Box::new(
                apache_avro::Schema::parse_str(Arcus::AVRO_SCHEMA).unwrap(),
            ));
            let initial = runtime.block_on(config()).unwrap();
            let mut app = CategoryApp::<Arcus>::from_config(initial, schema)
                .unwrap()
                .remove(0);
            runtime.block_on(async {
                let send = async |app: &mut CategoryApp<Arcus>| {
                    let mut sent = Vec::new();
                    let sink =
                        futures_util::sink::unfold(&mut sent, |sent: &mut Vec<_>, message| async {
                            sent.push(message);
                            Ok::<_, tokio_tungstenite::tungstenite::Error>(sent)
                        });
                    app.resubscribe_lost_books(&mut Box::pin(sink))
                        .await
                        .unwrap();
                    sent.len()
                };
                app.request_images(
                    (0..MESSAGES_PER_MINUTE + 5).map(|n| (format!("M{n}-USD"), true)),
                );
                assert_eq!(send(&mut app).await, MESSAGES_PER_MINUTE);
                assert_eq!(send(&mut app).await, 0);
                let error = app.connect().await.map(|_| ()).unwrap_err();
                assert!(error.is::<RateLimited>(), "{error:#}");
                tokio::time::sleep(Duration::from_secs(2)).await;
                assert_eq!(send(&mut app).await, 5);
                assert_eq!(send(&mut app).await, 0);
            });
        },
    );
}

#[test]
fn refuses_more_markets_than_one_connection_can_subscribe() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ids: Vec<_> = (0..=MAX_MARKETS)
        .map(|i| json!({"market": format!("M{i}-USD")}))
        .collect();
    with_recorder_env("arcus_too_many", &ids, &[], |_| {
        let error = run_until_done(&runtime, run_from_env).expect_err("too many");
        assert!(error.to_string().contains("33 markets"), "{error:#}");
    });
}
