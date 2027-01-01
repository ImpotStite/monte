//! Unit and end-to-end recorder/replay tests for BULK perpetual futures.
use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::replay::HistoricalMarketDataReader;
use crate::sequenced_obu::CategoryApp;
use crate::test_env::{
    Hangup, Pace, assert_gave_up, assert_live_replay_equivalence, batched_socket,
    captured_envelopes, capturing_nats, frames, parity_signals, reconnect_books,
    reconnecting_socket, replay_recent, run_until_done, segment_definition, segment_files,
    serve_json, whole_books, with_recorder_env, write_recorded_instruments,
};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

const SNAPSHOT: &str = r#"{"type":"l2Delta","data":{"book":{"updateType":"snapshot","symbol":"BTC-USD","levels":[[{"px":85000.0,"sz":1.5,"n":2},{"px":84999.0,"sz":2.0,"n":1}],[{"px":85001.0,"sz":1.0,"n":1},{"px":85002.0,"sz":3.0,"n":2}]],"timestamp":1798077954000000000}},"topic":"l2delta.BTC-USD"}"#;
const DELTA: &str = r#"{"type":"l2Delta","data":{"book":{"updateType":"delta","symbol":"BTC-USD","levels":[[{"px":85000.0,"sz":0.75,"n":0},{"px":84999.0,"sz":0.0,"n":0}],[{"px":85001.5,"sz":0.5,"n":0}]],"timestamp":1798077954856922173}},"topic":"l2delta.BTC-USD"}"#;
const TRADE: &str = r#"{"type":"trades","data":{"trades":[{"s":"NVDA-USD","px":140.166,"sz":2.08,"time":1798077523152,"side":true,"maker":"MkAddr1111111111111111111111111111111111111","taker":"TkAddr2222222222222222222222222222222222222","maker_fee":0.0146,"taker_fee":-0.0438,"reason_code":0}]},"topic":"trades.NVDA-USD"}"#;

fn parse(text: &str) -> Result<ParsedMessage<Extra>> {
    Bulk::parse_message(text)
}

#[test]
fn snapshot_and_deltas_carry_absolute_sizes_and_zero_removes() {
    let ParsedMessage::Obu(snap) = parse(SNAPSHOT).unwrap() else {
        panic!("expected snapshot")
    };
    assert!(snap.full && snap.incremental);
    assert_eq!(
        (snap.first_seq, snap.last_seq),
        (0, 1_798_077_954_000_000_000)
    );
    assert_eq!(snap.bids.len(), 2);
    assert_eq!(snap.asks.len(), 2);

    let ParsedMessage::Obu(delta) = parse(DELTA).unwrap() else {
        panic!("expected delta")
    };
    assert!(!delta.full && delta.incremental);
    assert_eq!(
        (delta.first_seq, delta.last_seq),
        (0, 1_798_077_954_856_922_173)
    );
    assert_eq!(
        delta.bids[0],
        Level {
            price: 85000.0,
            size: 0.75
        }
    );
    assert_eq!(
        delta.bids[1],
        Level {
            price: 84999.0,
            size: 0.0
        }
    );
    assert_eq!(
        delta.asks[0],
        Level {
            price: 85001.5,
            size: 0.5
        }
    );

    // A snapshot cannot carry a zero-size level.
    assert!(parse(&DELTA.replace("\"delta\"", "\"snapshot\"")).is_err());
    assert!(parse(&SNAPSHOT.replace("1798077954000000000", "0")).is_err());
}

#[test]
fn trades_keep_accounts_fees_reason_codes_and_identical_fills() {
    let ParsedMessage::Trades(t) = parse(TRADE).unwrap() else {
        panic!("expected trades")
    };
    assert_eq!(t.len(), 1);
    assert_eq!(t[0].side, Side::Buy);
    assert_eq!(t[0].trade_id, "");
    assert_eq!(t[0].timestamp_ns, 1_798_077_523_152_000_000);
    assert_eq!(
        t[0].extra.maker,
        "MkAddr1111111111111111111111111111111111111"
    );
    assert_eq!(
        t[0].extra.taker,
        "TkAddr2222222222222222222222222222222222222"
    );
    assert!(t[0].extra.maker_fee > 0.0 && t[0].extra.taker_fee < 0.0);
    assert_eq!(t[0].extra.reason_code, 0);

    // Every documented reason_code parses and classifies is_book_trade consistently.
    for (code, expected_book) in [(0, true), (1, false), (2, false), (3, true), (4, false)] {
        let frame = TRADE.replace("\"reason_code\":0", &format!("\"reason_code\":{code}"));
        let ParsedMessage::Trades(rows) = parse(&frame).unwrap() else {
            panic!("expected trades for reason_code {code}")
        };
        assert_eq!(rows[0].extra.reason_code, code);
        let public = rows[0]
            .extra
            .live_public_trade(monte_feed::TradeUpdate::new(
                1_798_077_523_152_000_000,
                rows[0].side,
                rows[0].price,
                rows[0].size,
            ))
            .unwrap();
        assert_eq!(public.is_book_trade(), expected_book, "reason_code {code}");
    }

    // Two identical fills in one message are both preserved.
    let single = r#"{"s":"BTC-USD","px":85001.0,"sz":0.25,"time":1798077523152,"side":false,"maker":"MkA","taker":"TkB","maker_fee":0.0,"taker_fee":-0.01,"reason_code":0}"#;
    let dup = format!(
        r#"{{"type":"trades","data":{{"trades":[{single},{single}]}},"topic":"trades.BTC-USD"}}"#
    );
    let ParsedMessage::Trades(rows) = parse(&dup).unwrap() else {
        panic!("expected two trades")
    };
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], rows[1]);
    assert_eq!(rows[0].side, Side::Sell);

    // Malformed trades are refused.
    assert!(parse(&TRADE.replace("\"sz\":2.08", "\"sz\":0")).is_err());
    assert!(parse(&TRADE.replace("\"px\":140.166", "\"px\":-1")).is_err());
    assert!(parse(&TRADE.replace("1798077523152", "0")).is_err());
}

#[test]
fn trade_without_reason_code_is_rejected() {
    let missing = TRADE.replace(",\"reason_code\":0", "");
    assert_ne!(missing, TRADE);
    let err = match parse(&missing) {
        Ok(_) => panic!("trade without reason_code parsed"),
        Err(err) => err,
    };
    let rendered = format!("{err:#}");
    assert!(
        rendered.contains("missing field `reason_code`"),
        "{rendered}"
    );
}

#[test]
fn subscribe_and_resubscribe_use_bulk_topic_format() {
    let sub = Bulk::subscribe_messages("perp", "1000", None, &["BTC-USD".into()], &mut 1);
    assert_eq!(
        sub,
        vec![json!({
            "method": "subscribe",
            "subscription": [
                {"type": "l2Delta", "symbol": "BTC-USD"},
                {"type": "trades", "symbol": "BTC-USD"}
            ]
        })]
    );
    let resub = Bulk::resubscribe_obu_messages("perp", "1000", &["BTC-USD".into()], &mut 1);
    assert_eq!(
        resub,
        vec![
            json!({"method": "unsubscribe", "topic": "l2delta.BTC-USD"}),
            json!({"method": "subscribe", "subscription": [{"type": "l2Delta", "symbol": "BTC-USD"}]})
        ]
    );
}

fn listing() -> Value {
    json!([{
        "symbol": "BTC-USD",
        "baseAsset": "BTC",
        "quoteAsset": "USD",
        "status": "TRADING",
        "pricePrecision": 2,
        "sizeDecimals": 8,
        "tickSize": 0.01,
        "sizeIncrement": 1e-8,
        "minNotional": 1.0
    }])
}

/// Covers: trade before first snapshot, snapshot, delta change + removal,
/// two identical trades in one message, every reason_code (0..=4), and
/// live/replay parity.
#[test]
fn live_and_replay_agree_across_snapshot_deltas_identical_trades_and_reason_codes() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|target, _| {
        assert_eq!(target, "/exchangeInfo");
        (200, listing())
    }));
    let (nats, payloads) = capturing_nats();
    let ms = chrono::Utc::now().timestamp_millis();
    let base_ns = ms * 1_000_000;

    let trade_obj = |px: f64, sz: f64, side: bool, t_ms: i64, rc: i64| {
        json!({
            "s": "BTC-USD", "px": px, "sz": sz, "time": t_ms, "side": side,
            "maker": "Mk111111", "taker": "Tk222222",
            "maker_fee": 0.01, "taker_fee": -0.05, "reason_code": rc
        })
    };
    let sub_ack =
        json!({"type": "subscriptionResponse", "topics": ["l2delta.BTC-USD", "trades.BTC-USD"]});
    // Trade arrives before the first snapshot; must not seed the book.
    let pre_snap_trade = json!({
        "type": "trades",
        "data": {"trades": [trade_obj(85001.0, 0.1, true, ms - 2, 0)]},
        "topic": "trades.BTC-USD"
    });
    // Delta before the first snapshot is ignored.
    let pre_snap_delta = json!({
        "type": "l2Delta",
        "data": {"book": {
            "updateType": "delta", "symbol": "BTC-USD",
            "levels": [[{"px": 84999.0, "sz": 9.0, "n": 0}], []],
            "timestamp": base_ns - 1_000_000
        }},
        "topic": "l2delta.BTC-USD"
    });
    let snap = json!({
        "type": "l2Delta",
        "data": {"book": {
            "updateType": "snapshot", "symbol": "BTC-USD",
            "levels": [
                [{"px": 85000.0, "sz": 3.0, "n": 2}, {"px": 84999.0, "sz": 1.0, "n": 1}],
                [{"px": 85001.0, "sz": 2.0, "n": 1}, {"px": 85002.0, "sz": 4.0, "n": 2}]
            ],
            "timestamp": base_ns
        }},
        "topic": "l2delta.BTC-USD"
    });
    let delta = json!({
        "type": "l2Delta",
        "data": {"book": {
            "updateType": "delta", "symbol": "BTC-USD",
            "levels": [
                [{"px": 85000.0, "sz": 2.5, "n": 0}, {"px": 84999.0, "sz": 0.0, "n": 0}],
                [{"px": 85001.0, "sz": 1.5, "n": 0}]
            ],
            "timestamp": base_ns + 500_000
        }},
        "topic": "l2delta.BTC-USD"
    });
    // Two identical fills in one message + every reason_code 1..=4.
    let multi_trades = json!({
        "type": "trades",
        "data": {"trades": [
            trade_obj(85001.0, 0.25, true, ms + 1, 0),
            trade_obj(85001.0, 0.25, true, ms + 1, 0),
            trade_obj(85000.0, 0.50, false, ms + 2, 1),
            trade_obj(85000.0, 0.50, false, ms + 3, 2),
            trade_obj(85001.0, 0.50, true, ms + 4, 3),
            trade_obj(85000.0, 0.50, false, ms + 5, 4)
        ]},
        "topic": "trades.BTC-USD"
    });

    let socket = runtime.block_on(batched_socket(
        1,
        vec![
            vec![sub_ack, pre_snap_trade, pre_snap_delta],
            vec![snap],
            vec![delta, multi_trades],
        ],
    ));

    with_recorder_env(
        "bulk_parity",
        &[json!({"symbol": "BTC-USD"})],
        &[
            ("BULK_REST_URL", Some(&rest)),
            ("BULK_WS_URL", Some(&socket)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
        ],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );

            let name = "BULK.BTCUSDCP";
            let market_data = root.join("market_data");
            let segments = segment_files(&market_data.join("bulk/perp/events/BTC-USD"));
            let definition: bulk::MarketDefinition = segment_definition(&segments[0]);
            assert_eq!(definition.instrument, name);
            assert_eq!(definition.quote, "USDC");

            let live = captured_envelopes(&payloads, name, 3);
            let instrument = monte_core::InstrumentId::from(name);
            let now = base_ns as u64;
            let replay = HistoricalMarketDataReader::new(Some(market_data))
                .unwrap()
                .load_packets(&instrument, now - 60_000_000_000, now + 60_000_000_000)
                .unwrap();

            // Packet 0: empty Snapshot marker (CLEAR_BOOK_BEFORE_FIRST_TRADE) + pre-snapshot trade
            //           (pre-snapshot delta was ignored).
            // Packet 1: snapshot.
            // Packet 2: delta (1 MultiLevelBookUpdate) + 6 trades.
            let counts: Vec<usize> = replay.iter().map(|p| p.updates().len()).collect();
            assert_eq!(counts, [2, 1, 7]);

            // Check that the pre-snapshot trade does NOT seed the book, and that
            // after snapshot + delta + all trades, 84999 was removed and 85000=2.5, 85001=1.5.
            let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
                &[],
                [instrument.clone()],
                &monte_signals::SignalRegistry::with_builtins(),
            )
            .unwrap();
            engine.on_packet_signal_notifications(replay[0].clone());
            assert!(!engine.feeds[&instrument].is_valid());
            engine.on_packet_signal_notifications(replay[1].clone());
            assert!(engine.feeds[&instrument].is_valid());
            engine.on_packet_signal_notifications(replay[2].clone());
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
            assert_eq!(bids, [(85000.0, 2.5)]);
            assert_eq!(asks, [(85001.0, 1.5), (85002.0, 4.0)]);

            // Verify all 6 trades in packet 2 preserved reason_code, maker/taker, and duplicates.
            let reasons: Vec<i64> = replay[2].updates()[1..]
                .iter()
                .map(|u| match &u.payload {
                    monte_feed::MarketDataUpdatePayload::PublicTrade(
                        monte_feed::PublicTradeUpdate::Bulk(fill),
                    ) => {
                        assert_eq!(fill.maker, "Mk111111");
                        assert_eq!(fill.taker, "Tk222222");
                        fill.reason_code
                    }
                    other => panic!("expected BULK trade, got {other:?}"),
                })
                .collect();
            assert_eq!(reasons, [0, 0, 1, 2, 3, 4]);

            assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
        },
    );
}

fn book(kind: &str, symbol: &str, bid: f64, timestamp: i64) -> Value {
    json!({
        "type": "l2Delta",
        "data": {"book": {
            "updateType": kind, "symbol": symbol,
            "levels": [[{"px": bid, "sz": 1.0, "n": 1}], [{"px": 85005.0, "sz": 1.0, "n": 1}]],
            "timestamp": timestamp
        }},
        "topic": format!("l2delta.{symbol}")
    })
}

/// A close, a drop and silence each clear the book in the archive and the live
/// stream. A delta sent before the new connection's snapshot is ignored.
#[test]
fn a_lost_connection_clears_the_book_and_returns_from_a_new_snapshot() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listing())));
    for (first_loss, last_loss, reason) in [
        (Hangup::Away, Hangup::Drop, "BULK websocket"),
        (Hangup::Silence, Hangup::Silence, "websocket silent for"),
    ] {
        let t = chrono::Utc::now().timestamp_millis() * 1_000_000;
        let btc = |kind: &str, bid: f64, after: i64| book(kind, "BTC-USD", bid, t + after);
        let scripts = vec![
            (
                frames([btc("snapshot", 85000.0, 0), btc("delta", 85001.0, 1)]),
                first_loss,
            ),
            (
                frames([
                    btc("delta", 85002.0, 2),
                    btc("snapshot", 84995.0, 3),
                    btc("delta", 84996.0, 4),
                ]),
                last_loss,
            ),
        ];
        let socket = runtime.block_on(reconnecting_socket(1, Pace::Now, scripts));
        let (nats, payloads) = capturing_nats();
        with_recorder_env(
            "bulk_reconnect",
            &[json!({"symbol": "BTC-USD"})],
            &[
                ("BULK_REST_URL", Some(&rest)),
                ("BULK_WS_URL", Some(&socket.url)),
                ("MARKET_DATA_NATS_URL", Some(&nats)),
                (RECONNECT_LIMIT_ENV, Some("1")),
            ],
            |root| {
                let result = run_until_done(&runtime, run_from_env);
                assert_gave_up(result, &socket, 1, reason);
                let market_data = root.join("market_data");
                assert_eq!(
                    reconnect_books(&market_data.join("bulk/perp/events/BTC-USD")),
                    [
                        "Snapshot [85000.0]",
                        "L2Update []",
                        "Snapshot []",
                        "Snapshot [84995.0]",
                        "L2Update []",
                        "Snapshot []",
                    ]
                );

                let name = "BULK.BTCUSDCP";
                let instrument = monte_core::InstrumentId::from(name);
                let replay = replay_recent(&market_data, name).unwrap();
                let live = captured_envelopes(&payloads, name, replay.len());
                let packets: Vec<_> = live.iter().filter_map(|e| e.packet.clone()).collect();
                let bids: Vec<_> = whole_books(&packets).into_iter().map(|b| b.0).collect();
                assert_eq!(bids, [vec![85000.0], vec![], vec![84995.0], vec![]]);
                assert_live_replay_equivalence(instrument, live, replay, &parity_signals(name));
            },
        );
    }
}

/// A new connection subscribes every market, including one added after startup.
#[test]
fn a_reconnect_subscribes_markets_added_after_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut listed = listing();
    let mut row = listed[0].clone();
    row["symbol"] = json!("NVDA-USD");
    row["baseAsset"] = json!("NVDA");
    listed.as_array_mut().unwrap().push(row);
    let rest = runtime.block_on(serve_json(move |_, _| (200, listed.clone())));
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let markets = [json!({"symbol": "BTC-USD"}), json!({"symbol": "NVDA-USD"})];
    with_recorder_env(
        "bulk_hot_add",
        &markets[..1],
        &[
            ("BULK_REST_URL", Some(&rest)),
            ("BULK_WS_URL", Some(&url)),
            ("MARKET_DATA_CONFIG_REFRESH_SECONDS", Some("1")),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ],
        |root| {
            let (dir, markets) = (root.to_path_buf(), markets.clone());
            let venue = runtime.spawn(async move {
                let t = chrono::Utc::now().timestamp_millis() * 1_000_000;
                let mut subscribed = Vec::new();
                for connection in 0..2 {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                    subscribed.push(socket.next().await.unwrap().unwrap());
                    if connection == 0 {
                        write_recorded_instruments(&dir, &markets);
                        subscribed.push(socket.next().await.unwrap().unwrap());
                    } else {
                        for symbol in ["BTC-USD", "NVDA-USD"] {
                            let frame = book("snapshot", symbol, 85000.0, t).to_string();
                            socket.send(Message::Text(frame.into())).await.unwrap();
                        }
                    }
                    let _ = socket.close(None).await;
                }
                subscribed
            });
            let error = run_until_done(&runtime, run_from_env).expect_err("gave up");
            assert!(error.to_string().contains("gave up after 1"), "{error:#}");

            let topics = |symbols: &[&str]| -> Value {
                let pairs: Vec<String> = symbols.iter().map(|s| s.to_string()).collect();
                Bulk::subscribe_messages("perp", "1000", None, &pairs, &mut 1).remove(0)
            };
            let subscribed: Vec<Value> = runtime
                .block_on(venue)
                .unwrap()
                .iter()
                .map(|m| serde_json::from_str(m.to_text().unwrap()).unwrap())
                .collect();
            assert_eq!(
                subscribed,
                [
                    topics(&["BTC-USD"]),
                    topics(&["NVDA-USD"]),
                    topics(&["BTC-USD", "NVDA-USD"]),
                ]
            );
            for symbol in ["BTC-USD", "NVDA-USD"] {
                let events = root.join("market_data/bulk/perp/events").join(symbol);
                assert_eq!(
                    reconnect_books(&events),
                    ["Snapshot [85000.0]", "Snapshot []"],
                    "{symbol}"
                );
            }
        },
    );
}

fn recorder_app(runtime: &tokio::runtime::Runtime) -> CategoryApp<Bulk> {
    let config = runtime.block_on(Bulk::load_config()).unwrap();
    let schema = Box::leak(Box::new(
        apache_avro::Schema::parse_str(Bulk::AVRO_SCHEMA).unwrap(),
    ));
    CategoryApp::from_config(config, schema).unwrap().remove(0)
}

/// If a market's first row after a recorder restart is a trade, an empty
/// Snapshot must precede it so neither live nor replay applies the trade to
/// the previous process's book.
#[test]
fn first_trade_after_restart_clears_previous_book() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listing())));
    let (nats, payloads) = capturing_nats();
    with_recorder_env(
        "bulk_restart_trade_first",
        &[json!({"symbol": "BTC-USD"})],
        &[
            ("BULK_REST_URL", Some(&rest)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
        ],
        |_| {
            let mut app = recorder_app(&runtime);
            let trade_frame = TRADE.replace("NVDA-USD", "BTC-USD");
            let ParsedMessage::Trades(trades) = parse(&trade_frame).unwrap() else {
                panic!("not trades")
            };
            let ts = 1_798_077_954_000_000_000;
            app.handle_trades(trades, ts).unwrap();
            app.flush_live().unwrap();

            // Live NATS envelope carries the empty Snapshot before the Trade.
            let live = captured_envelopes(&payloads, "BULK.BTCUSDCP", 1);
            let updates = live[0].packet.as_ref().unwrap().updates();
            assert_eq!(updates.len(), 2);
            assert!(
                updates[0]
                    .as_book_snapshot()
                    .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty()),
                "expected empty Snapshot marker before first trade"
            );
            assert!(matches!(
                &updates[1].payload,
                monte_feed::MarketDataUpdatePayload::PublicTrade(
                    monte_feed::PublicTradeUpdate::Bulk(_)
                )
            ));
        },
    );
}

/// Minute images must publish untagged (so a valid live Feed applies them) and
/// carry the timestamp of the last depth receipt so `live_feed_health` charges
/// their age against the silence limit.
#[test]
fn minute_image_publishes_untagged_and_keeps_its_depth_time() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listing())));
    let (nats, payloads) = capturing_nats();
    with_recorder_env(
        "bulk_minute_image",
        &[json!({"symbol": "BTC-USD"})],
        &[
            ("BULK_REST_URL", Some(&rest)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
        ],
        |_| {
            let mut app = recorder_app(&runtime);
            let second = 1_000_000_000;
            let start = 1_798_077_954_000_000_000;
            for (i, frame) in [SNAPSHOT, DELTA].into_iter().enumerate() {
                let received = start + i as i64 * second;
                let ParsedMessage::Obu(obu) = parse(frame).unwrap() else {
                    panic!("not obu")
                };
                app.handle_obu(obu, received, None).unwrap();
                app.flush_live().unwrap();
            }
            app.write_due_images(start + 60 * second).unwrap();
            app.flush_live().unwrap();

            let envelopes = captured_envelopes(&payloads, "BULK.BTCUSDCP", 3);
            let image_pkt = envelopes[2].packet.as_ref().unwrap();
            assert!(!image_pkt.updates()[0].is_recorder_book_snapshot());
            assert!(image_pkt.updates()[0].as_book_snapshot().is_some());
            // Timestamp must be the last depth receipt (start + 1s), not start + 60s.
            assert_eq!(image_pkt.timestamp(), (start + second) as u64);
        },
    );
}

/// Depth frames that arrive but are dropped must not hide a frozen book.
#[test]
fn only_applied_depth_resets_the_quiet_market_warning() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listing())));
    with_recorder_env(
        "bulk_quiet_market",
        &[json!({"symbol": "BTC-USD"})],
        &[("BULK_REST_URL", Some(&rest))],
        |_| {
            let mut app = recorder_app(&runtime);
            let limit = Duration::from_secs(60);
            let mut quiet_after = |frame: &str| {
                std::thread::sleep(Duration::from_millis(1));
                let before = tokio::time::Instant::now();
                let ParsedMessage::Obu(obu) = parse(frame).unwrap() else {
                    panic!("not depth")
                };
                app.handle_obu(obu, 1_798_077_954_000_000_000, None)
                    .unwrap();
                let now = before + limit - Duration::from_nanos(1);
                !app.newly_quiet_markets(now, limit).is_empty()
            };
            let stale = DELTA.replace("1798077954856922173", "1798077954000000000");
            assert!(quiet_after(DELTA), "delta before any snapshot");
            assert!(!quiet_after(SNAPSHOT), "applied snapshot");
            assert!(!quiet_after(&stale), "repeated timestamp still applies");
            assert!(!quiet_after(DELTA), "applied delta");
        },
    );
}

/// Deltas whose timestamp repeats or steps back all apply, in arrival order.
/// The archive keeps the venue's timestamp beside a unique sequence.
#[test]
fn repeated_and_backward_timestamps_apply_in_arrival_order() {
    const T: i64 = 1_798_077_954_000_000_000;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, listing())));
    with_recorder_env(
        "bulk_repeated_timestamps",
        &[json!({"symbol": "BTC-USD"})],
        &[("BULK_REST_URL", Some(&rest))],
        |root| {
            let mut app = recorder_app(&runtime);
            let mut send = |kind: &str, bid: f64, size: f64, timestamp: i64| {
                let frame = json!({"type": "l2Delta", "data": {"book": {
                    "updateType": kind, "symbol": "BTC-USD",
                    "levels": [[{"px": bid, "sz": size}], []],
                    "timestamp": timestamp
                }}});
                let ParsedMessage::Obu(obu) = parse(&frame.to_string()).unwrap() else {
                    panic!("not depth")
                };
                app.handle_obu(obu, T, None).unwrap();
            };
            send("snapshot", 100.0, 1.0, T);
            send("delta", 101.0, 1.0, T + 10);
            send("delta", 101.0, 0.0, T + 10); // removes the best bid
            send("delta", 102.0, 1.0, T + 10);
            send("delta", 103.0, 1.0, T + 5);
            send("delta", 104.0, 1.0, T + 20);
            send("snapshot", 100.0, 1.0, T + 1); // a snapshot restarts the sequence
            send("delta", 101.0, 1.0, T + 2);
            app.close_writers().unwrap();

            let mut rows = Vec::new();
            for path in segment_files(&root.join("market_data/bulk/perp/events/BTC-USD")) {
                let file = std::fs::File::open(path).unwrap();
                for row in apache_avro::Reader::new(file).unwrap() {
                    let row: Value = apache_avro::from_value(&row.unwrap()).unwrap();
                    rows.push((
                        row["timestampNs"].as_i64().unwrap() - T,
                        row["sourceSequence"].as_i64().unwrap() - T,
                    ));
                }
            }
            assert_eq!(
                rows,
                [
                    (0, 0),
                    (10, 10),
                    (10, 11),
                    (10, 12),
                    (5, 13),
                    (20, 20),
                    (1, 1),
                    (2, 2)
                ]
            );
        },
    );
}
