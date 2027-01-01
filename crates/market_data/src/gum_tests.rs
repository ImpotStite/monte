//! Frames are as captured from `wss://api.gum.ag/perps/ws` on 2026-12-23,
//! with fewer levels and shortened account keys.
use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::{
    Hangup, Pace, assert_gave_up, assert_live_replay_equivalence, batched_socket,
    captured_envelopes, capturing_nats, frames, parity_signals, reconnect_books,
    reconnecting_socket, run_until_done, scripted_socket, segment_definition, segment_files,
    serve_json, with_recorder_env,
};

const BOOK: &str = r#"{"type":"orderbook","data":{"symbol":"BTC","bids":[[47001.0,0.0002],[46996.0,3.5067]],"asks":[[47002.0,0.0002],[47004.0,0.0003]],"timestamp":1798054112,"lastUpdatedMs":0},"ts":1798054113642}"#;
const TRADE: &str = r#"{"type":"trades","data":{"symbol":"BTC","side":"Ask","price":"47012","size":"0.0002","txid":"3bcBaUye","time":1798054081,"tradingAccounts":["5YMAnCTw","7REkc742"]},"ts":1798054082007}"#;

fn parse(text: &str) -> Result<ParsedMessage<Accounts>> {
    Gum::parse_message(text)
}

#[test]
fn an_image_keeps_the_chain_and_server_clocks() {
    let ParsedMessage::CachedImage(book, Some(0)) = parse(BOOK).unwrap() else {
        panic!("not a book")
    };
    assert!(book.full);
    assert_eq!(book.pair, "BTC");
    assert_eq!(book.timestamp_ns, 1_798_054_112_000_000_000);
    assert_eq!(book.event_timestamp_ns, Some(1_798_054_113_642_000_000));
    let level = |price, size| Level { price, size };
    assert_eq!(book.bids, [level(47001.0, 0.0002), level(46996.0, 3.5067)]);
    assert_eq!(book.asks, [level(47002.0, 0.0002), level(47004.0, 0.0003)]);
}

#[test]
fn a_print_carries_the_taker_side_and_both_accounts() {
    let ParsedMessage::Trades(trades) = parse(TRADE).unwrap() else {
        panic!("not a trade")
    };
    let [trade] = trades.as_slice() else {
        panic!("{trades:?}")
    };
    assert_eq!(
        (trade.side, trade.price, trade.size),
        (Side::Sell, 47012.0, 0.0002)
    );
    assert_eq!(trade.trade_id, "3bcBaUye");
    assert_eq!(trade.timestamp_ns, 1_798_054_081_000_000_000);
    assert_eq!(trade.event_timestamp_ns, Some(1_798_054_082_007_000_000));
    let accounts = Accounts {
        buyer: "5YMAnCTw".into(),
        seller: "7REkc742".into(),
    };
    assert_eq!(trade.extra, accounts);

    let ParsedMessage::Trades(bought) = parse(&TRADE.replace("Ask", "Bid")).unwrap() else {
        panic!("not a trade")
    };
    assert_eq!(bought[0].side, Side::Buy);
}

#[test]
fn malformed_market_data_is_refused() {
    for (frame, from, to) in [
        (TRADE, "\"Ask\"", "\"Unknown\""),
        (TRADE, "0.0002", "NaN"),
        (TRADE, "0.0002", "0"),
        (TRADE, "1798054081,", "0,"),
        (TRADE, "[\"5YMAnCTw\",\"7REkc742\"]", "[\"5YMAnCTw\"]"),
        (BOOK, "[47001.0,0.0002]", "[47001.0,0.0]"),
        (BOOK, "[47001.0,0.0002]", "[-1.0,0.0002]"),
        (BOOK, "1798054112", "0"),
        (BOOK, "\"lastUpdatedMs\":0", "\"lastUpdatedMs\":-1"),
    ] {
        assert!(frame.contains(from), "{from}");
        assert!(parse(&frame.replacen(from, to, 1)).is_err(), "{to}");
    }
}

#[test]
fn only_a_refused_subscription_or_an_unknown_message_is_an_error() {
    let ack = r#"{"type":"subscription","data":{"method":"subscribe","subscription":{"type":"trades","symbol":"BTC"},"success":true},"ts":1798054113642}"#;
    let pong = r#"{"type":"request","data":{"id":"1","success":true,"data":{"pong":true}},"ts":1798054128643}"#;
    let busy = r#"{"type":"request","data":{"id":"1","success":false,"error":"Server busy"},"ts":1798054128643}"#;
    for control in [ack, pong, busy] {
        assert_eq!(parse(control).unwrap(), ParsedMessage::Control, "{control}");
    }
    let refused = ack.replace("true", "false");
    let too_long = r#"{"type":"error","data":{"message":"Field too long"},"ts":1798054128643}"#;
    for error in [refused.as_str(), too_long] {
        assert_eq!(parse(error).unwrap(), ParsedMessage::Error(error.into()));
    }
}

#[test]
fn subscribes_to_every_change_at_full_depth() {
    let messages = Gum::subscribe_messages("perp", "100", None, &["BTC".into()], &mut 1);
    let expected = [
        json!({"method": "subscribe", "subscription":
            {"type": "orderbook", "symbol": "BTC", "depth": 100, "updateMs": 0}}),
        json!({"method": "subscribe", "subscription": {"type": "trades", "symbol": "BTC"}}),
    ];
    assert_eq!(messages, expected);
}

fn listing() -> Value {
    json!([{
        "symbol": "BTC", "pubkey": "BTCmarket", "baseDecimals": 6,
        "baseLotSize": 100, "quoteLotSize": 100, "tickSize": 1.0, "stepSize": 0.0001,
        "status": "active",
        "orderLimitConfig": {"limit": {"minOrderQty": 0.0001, "minOrderNotional": 5.0}},
    }])
}

/// An image replaces the book, the print it already shows leaves it alone,
/// and the live stream carries exactly what replay reads back.
#[test]
fn live_and_replay_agree_and_a_print_leaves_the_book_alone() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|target, _| {
        assert_eq!(target, "/markets");
        (200, listing())
    }));
    let (nats, payloads) = capturing_nats();
    let ms = chrono::Utc::now().timestamp_millis();
    let seconds = ms / 1000;
    let book = |bids: Value| {
        json!({"type": "orderbook", "ts": ms, "data": {"symbol": "BTC",
        "bids": bids, "asks": [[101.0, 2.0]], "timestamp": seconds, "lastUpdatedMs": 557}})
    };
    // Two same-side fills in one read can come from different chain seconds.
    let fill = |size: &str, time: i64| {
        json!({"type": "trades", "ts": ms, "data": {"symbol": "BTC",
        "side": "Ask", "price": "100", "size": size, "txid": format!("tx{time}"), "time": time,
        "tradingAccounts": ["maker", "taker"]}})
    };
    let socket = runtime.block_on(batched_socket(
        2,
        vec![
            vec![book(json!([[100.0, 3.0], [99.0, 1.0]]))],
            // The image that shows the fills comes first, in the same read.
            vec![
                book(json!([[100.0, 2.0]])),
                fill("0.4", seconds - 10),
                fill("0.6", seconds),
            ],
        ],
    ));
    with_recorder_env(
        "gum_parity",
        &[json!({"symbol": "BTC"})],
        &[
            ("GUM_REST_URL", Some(&rest)),
            ("GUM_WS_URL", Some(&socket)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
            ("INITIAL_LOOKBACK_SECONDS", Some("5")),
        ],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );

            let name = "GUM.BTCUSDCP";
            let market_data = root.join("market_data");
            let segments = segment_files(&market_data.join("gum/perp/events/BTC"));
            let definition: gum::MarketDefinition = segment_definition(&segments[0]);
            assert_eq!(definition.instrument, name);
            let rows = crate::test_env::archived_rows(&segments[0]);
            assert_eq!(rows[0]["lastUpdatedMs"], 557);
            assert!(rows[2]["lastUpdatedMs"].is_null());

            let live = captured_envelopes(&payloads, name, 2);
            let instrument = monte_core::InstrumentId::from(name);
            let now = ms as u64 * 1_000_000;
            let replay = HistoricalMarketDataReader::new(Some(market_data))
                .unwrap()
                .load_packets(&instrument, now - 60_000_000_000, now + 60_000_000_000)
                .unwrap();
            let kinds: Vec<usize> = replay.iter().map(|packet| packet.updates().len()).collect();
            assert_eq!(kinds, [1, 3]);
            let clocks: Vec<_> = replay
                .iter()
                .flat_map(|packet| packet.updates())
                .map(|update| update.header.venue_timestamp_ns)
                .collect();
            let ns = seconds as u64 * 1_000_000_000;
            assert_eq!(
                clocks,
                [Some(ns), Some(ns), Some(ns - 10_000_000_000), Some(ns)]
            );

            let live_clocks: Vec<_> = live
                .iter()
                .flat_map(|env| env.packet.as_ref().unwrap().updates())
                .map(|update| update.header.venue_timestamp_ns)
                .collect();
            assert_eq!(live_clocks, clocks);
            for (update, time) in replay[1].updates()[1..].iter().zip([seconds - 10, seconds]) {
                let monte_feed::MarketDataUpdatePayload::PublicTrade(
                    monte_feed::PublicTradeUpdate::Gum(fill),
                ) = &update.payload
                else {
                    panic!("missing Gum metadata")
                };
                assert_eq!(fill.trade_id, format!("tx{time}"));
                assert_eq!(fill.buyer, "maker");
                assert_eq!(fill.seller, "taker");
            }

            let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
                &[],
                [instrument.clone()],
                &monte_signals::SignalRegistry::with_builtins(),
            )
            .unwrap();
            for packet in replay.clone() {
                engine.on_packet_signal_notifications(packet);
            }
            let bids: Vec<_> = engine.feeds[&instrument]
                .buy_book()
                .levels()
                .iter()
                .map(|level| (level.price, level.quantity()))
                .collect();
            // 99 left with the image. Cleaning the fills would leave 1 at 100.
            assert_eq!(bids, [(100.0, 2.0)]);

            assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
        },
    );
}

/// Images carry no sequence, so only the empty one written at each loss tells a
/// reader that the old book is gone.
#[test]
fn a_lost_connection_clears_the_book_until_the_next_image() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listing())));
    let ms = chrono::Utc::now().timestamp_millis();
    let image = |bid: f64| {
        frames([
            json!({"type": "orderbook", "ts": ms, "data": {"symbol": "BTC",
            "bids": [[bid, 1.0]], "asks": [[103.0, 1.0]], "timestamp": ms / 1000,
            "lastUpdatedMs": 0}}),
        ])
    };
    let scripts = vec![(image(100.0), Hangup::Away), (image(99.0), Hangup::Drop)];
    let socket = runtime.block_on(reconnecting_socket(2, Pace::Now, scripts));
    with_recorder_env(
        "gum_reconnect",
        &[json!({"symbol": "BTC"})],
        &[
            ("GUM_REST_URL", Some(&rest)),
            ("GUM_WS_URL", Some(&socket.url)),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ],
        |root| {
            let result = run_until_done(&runtime, run_from_env);
            assert_gave_up(result, &socket, 1, "Gum Perps websocket");
            let rows = reconnect_books(&root.join("market_data/gum/perp/events/BTC"));
            assert_eq!(
                rows,
                [
                    "Snapshot [100.0]",
                    "Snapshot []",
                    "Snapshot [99.0]",
                    "Snapshot []"
                ]
            );
        },
    );
}

#[test]
fn a_refused_subscription_stops_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listing())));
    let refusal = json!({"type": "subscription", "ts": 1_798_054_113_642_i64, "data": {
        "method": "subscribe", "subscription": {"type": "trades", "symbol": "BTC"},
        "success": false, "error": "Subscription limit reached"}});
    let socket = runtime.block_on(scripted_socket(2, vec![refusal]));
    with_recorder_env(
        "gum_refused",
        &[json!({"symbol": "BTC"})],
        &[
            ("GUM_REST_URL", Some(&rest)),
            ("GUM_WS_URL", Some(&socket.url)),
        ],
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("refused");
            assert!(
                format!("{error:#}").contains("Subscription limit reached"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn more_markets_than_a_connection_allows_are_refused_before_connecting() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ids: Vec<Value> = (0..=MAX_MARKETS)
        .map(|index| json!({"symbol": format!("M{index}")}))
        .collect();
    with_recorder_env(
        "gum_limit",
        &ids,
        &[("GUM_REST_URL", Some("http://127.0.0.1:9"))],
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("too many");
            assert!(error.to_string().contains("100 markets"), "{error:#}");
        },
    );
}
