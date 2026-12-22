use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::test_env::{
    Hangup, Pace, assert_gave_up, assert_idle_unhealthy, captured_envelopes, capturing_nats,
    frames, reconnect_books, reconnecting_socket, replay_recent, run_until_done, scripted_socket,
    segment_files, serve_json, whole_books, write_recorded_instruments,
};
use std::path::Path;
use std::sync::atomic::Ordering;

/// An info API serving trimmed live `spotMeta`, `meta`, and `meta` for `xyz`.
/// Returns its URL.
async fn fake_info() -> String {
    let url = serve_json(|_, request| (200, info_response(request))).await;
    format!("{url}/info")
}

fn info_response(request: &JsonValue) -> JsonValue {
    match (request["type"].as_str(), request["dex"].as_str()) {
        (Some("spotMeta"), _) => json!({
            "universe": [{"name": "@107", "tokens": [150, 0], "index": 107}],
            "tokens": [
                {"name": "USDC", "szDecimals": 8, "index": 0},
                {"name": "HYPE", "szDecimals": 2, "index": 150}
            ]
        }),
        (Some("meta"), None) => json!({
            "universe": [{"szDecimals": 0, "name": "MON"}],
            "collateralToken": 0
        }),
        (Some("meta"), Some("xyz")) => json!({
            "universe": [
                {"szDecimals": 2, "name": "xyz:ANT"},
                {"szDecimals": 3, "name": "xyz:TSLA"}
            ],
            "collateralToken": 0
        }),
        (Some("outcomeMeta"), _) => json!({
            "outcomes": [{
                "outcome": 71338,
                "name": "Recurring",
                "description": "class:priceBinary|underlying:BTC|expiry:20261215-0600|targetPrice:47448|period:1d",
                "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
                "quoteToken": "USDC"
            }]
        }),
        _ => json!(null),
    }
}

/// A websocket that reads `subscriptions` messages, sends one `l2` snapshot
/// for `coin` timestamped now, and closes.
async fn one_book_socket(coin: &str, subscriptions: usize) -> String {
    let book = json!({
        "channel": "l2",
        "data": {
            "s": {
                "coin": coin,
                "time": chrono::Utc::now().timestamp_millis(),
                "levels": [
                    [{"px": "101.5", "sz": "2.25", "n": 3}],
                    [{"px": "101.75", "sz": "1.5", "n": 1}]
                ]
            }
        }
    });
    scripted_socket(subscriptions, vec![book]).await.url
}

/// Run `body` over a scratch root with the fake info API and `coins` as the
/// recorded instruments.
fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    coins: &[&str],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let info_url = runtime.block_on(fake_info());
    let entries: Vec<JsonValue> = coins.iter().map(|coin| json!({"coin": coin})).collect();
    let mut all_vars = vec![
        ("HYPERLIQUID_INFO_URL", Some(info_url.as_str())),
        ("HYPERLIQUID_WS_URL", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

fn px_level(px: &str) -> JsonValue {
    json!({"px": px, "sz": "1", "n": 1})
}

/// `xyz:ANT`'s `l2` snapshot at `time_ms`, its levels at `bids` and `asks`.
fn ant_book(time_ms: i64, bids: &[&str], asks: &[&str]) -> JsonValue {
    let levels = |prices: &[&str]| prices.iter().map(|px| px_level(px)).collect::<Vec<_>>();
    let book = json!({"coin": "xyz:ANT", "time": time_ms, "levels": [levels(bids), levels(asks)]});
    json!({"channel": "l2", "data": {"s": book}})
}

/// A resubscription can repeat old trades and fill a gap in the same batch.
/// Distinct trades in one block share the same timestamp.
#[test]
fn reconnect_records_overlapping_trades_once_live_and_in_replay() {
    const INSTRUMENT: &str = "HYPERLIQUID.XYZ.ANTUSDCP";
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    let trade = |id: i64| json!({
        "coin": "xyz:ANT", "side": "B", "px": id.to_string(), "sz": "0.5",
        "time": now, "hash": "0xabc", "tid": id, "users": ["0x1", "0x2"]
    });
    let batch = |a, b| json!({"channel": "trades", "data": [trade(a), trade(b)]});
    let socket = runtime.block_on(reconnecting_socket(
        3,
        Pace::Now,
        vec![
            (frames([batch(101, 102)]), Hangup::Expired),
            (frames([batch(102, 103)]), Hangup::Drop),
        ],
    ));
    let (nats_url, payloads) = capturing_nats();
    with_recorder_env(
        &runtime,
        "hyperliquid_overlap",
        &["xyz:ANT"],
        &[
            ("HYPERLIQUID_WS_URL", Some(socket.url.as_str())),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
            // Other recorder tests may hold the environment lock for several seconds.
            ("INITIAL_LOOKBACK_SECONDS", Some("3600")),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ],
        |root| {
            let error = run_until_done(&runtime, run_from_env).expect_err("gave up");
            assert_eq!(error.to_string(), "gave up after 1 reconnects in a row");
            let prices = |packets: &[monte_engine::MarketDataPacket]| {
                packets.iter().flat_map(|packet| packet.updates())
                    .filter_map(|update| update.as_trade_update())
                    .map(|trade| trade.price)
                    .collect::<Vec<_>>()
            };
            let replayed = replay_recent(&root.join("market_data"), INSTRUMENT).unwrap();
            let live: Vec<_> = captured_envelopes(&payloads, INSTRUMENT, 4)
                .into_iter()
                .filter_map(|envelope| envelope.packet)
                .collect();
            assert_eq!(prices(&replayed), [101.0, 102.0, 103.0]);
            assert_eq!(prices(&live), prices(&replayed));
        },
    );
}

/// An expired connection is recovered without splitting a window, its book unseeded. Its `bbo`
/// (venue time +2000 ms) is newer than the next one's first book (+1999 ms), a snapshot or a
/// `bbo`; either way, live and in replay, the new book holds none of the old: neither the old
/// top over the new snapshot, nor the new `bbo` dropped as stale. Losing it too gives up.
/// Acknowledgements, pongs, pings and empty trade batches (on the prefix fast path or the
/// general one) do not make a connection healthy, and a stop while the recorder waits to
/// reconnect ends it at once, its segment whole.
#[test]
fn lost_connections_reconnect_in_process() {
    const INSTRUMENT: &str = "HYPERLIQUID.XYZ.ANTUSDCP";
    const EVENTS: &str = "market_data/hyperliquid/events/xyz:ANT";
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Record `xyz:ANT` from `ws_url` with `vars`, check the root, and tell how it ended.
    let record = |ws_url: &str, vars: &[(&str, Option<&str>)], check: &mut dyn FnMut(&Path)| {
        let own = [("HYPERLIQUID_WS_URL", Some(ws_url))];
        let (vars, mut ended) = ([&own[..], vars].concat(), None);
        with_recorder_env(&runtime, "hl_reconnect", &["xyz:ANT"], &vars, |root| {
            // Exclude time spent waiting for other tests to release the environment lock.
            let started = std::time::Instant::now();
            let result = run_until_done(&runtime, run_from_env);
            ended = Some((result, started.elapsed()));
            check(root);
        });
        ended.unwrap()
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let bbo = |offset_ms: i64, bid: &str, ask: &str| {
        json!({"channel": "bbo", "data": {
            "coin": "xyz:ANT", "time": now_ms + offset_ms, "bbo": [px_level(bid), px_level(ask)]
        }})
    };
    let old = frames([
        ant_book(now_ms + 1_000, &["100.0", "99.0"], &["101.0"]),
        bbo(2_000, "100.5", "100.8"),
    ]);
    // Both losses clear the book, including the one that exhausts the budget.
    let old_books = [(vec![100.0, 99.0], vec![101.0]), (vec![], vec![])];
    for bbo_first in [false, true] {
        let (mut next, mut books) = (Vec::new(), old_books.to_vec());
        let mut rows = vec!["L2Book [100.0, 99.0]", "Bbo []", "L2Book []"];
        if bbo_first {
            next.push(bbo(1_999, "99.5", "100.5"));
            books.push((vec![99.5], vec![100.5]));
            rows.push("Bbo []");
        }
        next.push(ant_book(now_ms + 1_999, &["99.0"], &["102.0"]));
        books.push((vec![99.0], vec![102.0]));
        rows.push("L2Book [99.0]");
        books.push((vec![], vec![]));
        rows.push("L2Book []");
        // One live envelope per message and per loss.
        let (envelopes, next) = (old.len() + 2 + next.len(), frames(next));
        let scripts = vec![(old.clone(), Hangup::Expired), (next, Hangup::Drop)];
        let socket = runtime.block_on(reconnecting_socket(3, Pace::Now, scripts));
        let (nats_url, payloads) = capturing_nats();
        let limit = (RECONNECT_LIMIT_ENV, Some("1"));
        let vars = [limit, ("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
        let (result, _) = record(&socket.url, &vars, &mut |root| {
            let archived = reconnect_books(&root.join(EVENTS));
            assert_eq!(archived, rows, "{bbo_first}");
            let replayed = replay_recent(&root.join("market_data"), INSTRUMENT).unwrap();
            assert_eq!(whole_books(&replayed), books, "{bbo_first}: replay");
            let live = captured_envelopes(&payloads, INSTRUMENT, envelopes);
            let live: Vec<_> = live.into_iter().filter_map(|e| e.packet).collect();
            assert_eq!(whole_books(&live), books, "{bbo_first}: live");
        });
        assert_gave_up(result, &socket, 1, "Hyperliquid websocket");
    }

    let text = |text: &str| Message::Text(text.to_string().into());
    let subscribed = text(r#"{"channel":"subscriptionResponse","data":{"method":"subscribe"}}"#);
    let mut control = vec![subscribed, text(r#"{"channel":"pong"}"#)];
    control.push(Message::Ping(Vec::new().into()));
    let fast = vec![text(r#"{"channel":"trades","data":[]}"#)];
    let general = vec![text(r#"{"channel": "trades", "data": []}"#)];
    let idle = (3, Hangup::Away, "closed by the venue");
    let controls = vec![vec![], control, fast, general];
    assert_idle_unhealthy(&runtime, idle, controls, |url| {
        record(url, &[(RECONNECT_LIMIT_ENV, Some("1"))], &mut |_| {}).0
    });

    let book = frames([ant_book(now_ms, &["101.5"], &["102.0"])]);
    let scripts = vec![(book, Hangup::Expired)];
    let socket = runtime.block_on(reconnecting_socket(3, Pace::Now, scripts));
    let limit = (RECONNECT_LIMIT_ENV, Some("1000"));
    let vars = [limit, ("RUN_SECONDS", Some("1"))];
    let (result, elapsed) = record(&socket.url, &vars, &mut |root| {
        let rows = reconnect_books(&root.join(EVENTS));
        assert_eq!(rows, ["L2Book [101.5]", "L2Book []"]);
    });
    result.expect("stopped, not failed");
    assert!(elapsed < Duration::from_secs(5), "shutdown took {elapsed:?}");
    assert_eq!(socket.connections.load(Ordering::SeqCst), 1);
}

/// The host lists only the coin; the recorder names the market by the
/// checked-in rule and writes the definition it looked up into the segment.
#[test]
fn a_recording_carries_the_definition_it_looked_up() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ws_url = runtime.block_on(one_book_socket("xyz:ANT", 3));
    with_recorder_env(
        &runtime,
        "hyperliquid_definition",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(ws_url.as_str()))],
        |root| {
            let result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
            });
            let error = result
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );

            let files = segment_files(&root.join("market_data/hyperliquid/events/xyz:ANT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let metadata = reader.user_metadata();
            let definition: MarketDefinition =
                serde_json::from_slice(&metadata["market_definition"]).unwrap();
            assert_eq!(definition.instrument, "HYPERLIQUID.XYZ.ANTUSDCP");
            assert_eq!(definition.coin, "xyz:ANT");
            assert_eq!(definition.dex.as_deref(), Some("xyz"));
            assert_eq!(definition.sz_decimals, 2);
            assert_eq!(metadata["market_symbol"], b"XYZ.ANTUSDCP");
            assert_eq!(reader.count(), 1, "the one book");
        },
    );
}

#[test]
fn a_coin_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "hyperliquid_unlisted",
        &["MON", "xyz:NOPE"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(
                format!("{error:#}").contains("Hyperliquid lists no perp xyz:NOPE"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn the_recorded_instruments_file_lists_coins_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "hyperliquid_twice", &["MON", "MON"], &[], |_| {
        let error = runtime.block_on(Config::from_env()).err().expect("refused");
        assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    });
    // An instrument ID is not a coin.
    with_recorder_env(&runtime, "hyperliquid_ids", &["MON"], &[], |root| {
        // Overwrite the file the variable names with instrument IDs.
        write_recorded_instruments(root, &["HYPERLIQUID.MONUSDCP"]);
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
        "hyperliquid_reload",
        &["MON", "@107"],
        &[],
        |_| {
            let config = runtime
                .block_on(Config::from_env())
                .expect("startup config");
            let symbols: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.symbol.as_str())
                .collect();
            assert_eq!(symbols, ["MONUSDCP", "HYPEUSDC"]);
            crate::archive_lock::claim(&config.data_dir).expect("startup claims the archive");
            runtime
                .block_on(Config::from_env())
                .expect("a config reload while this process holds the archive");
        },
    );
}

/// A market no sidecar names replays by the instrument ID its
/// segments' definition gives it.
#[test]
fn a_newly_listed_market_replays_from_its_segments() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ws_url = runtime.block_on(one_book_socket("xyz:TSLA", 3));
    with_recorder_env(
        &runtime,
        "hyperliquid_replay",
        &["xyz:TSLA"],
        &[("HYPERLIQUID_WS_URL", Some(ws_url.as_str()))],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            let result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
            });
            result
                .expect("the recorder ends")
                .expect_err("the venue closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("HYPERLIQUID.XYZ.TSLAUSDCP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 1, "the one book");
            let error = reader
                .load_packets(
                    &monte_core::InstrumentId::from("HYPERLIQUID.NVDAUSDCPXYZ"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("no Hyperliquid market recorded under"),
                "{error:#}"
            );
        },
    );
}

/// The live stream carries exactly the updates replay builds from the
/// recording, `bbo` corrections included: a live book moves on every `bbo`
/// that moves a replayed one, not only on the ~5 s `l2Book` images.
#[test]
fn live_updates_are_what_replay_builds_from_the_recording() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "hyperliquid_live_bbo", &["MON"], &[], |root| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let market = config.markets[0].clone();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/hyperliquid_market_event.avsc")).unwrap(),
        ));
        let mut recorder = MarketRuntime {
            instrument: market.instrument(),
            l2_book: None,
            l2_timestamp_ns: None,
            min_trade_timestamp_ns: 0,
            recent_trades: Default::default(),
            book: HyperliquidBookState::default(),
            live: LiveBatcher::new(
                BestEffortNatsPublisher::disabled(),
                LiveEnvelopeHeader::for_market("HYPERLIQUID", &market.symbol, None, "test"),
            ),
            writer: new_background(
                schema,
                Codec::Null,
                config.data_dir.clone(),
                &market,
                0,
                None,
            )
            .unwrap(),
            config: market.clone(),
        };

        let level = |price: f64, size: f64| HyperliquidLevel {
            price,
            size,
            num_orders: 1,
        };
        let start_ns = now_timestamp_ns().unwrap();
        let event = |offset_ms: i64, payload| HyperliquidEvent {
            timestamp_ns: start_ns,
            received_timestamp_ns: start_ns + offset_ms * 1_000_000,
            payload,
        };
        let events = [
            event(
                0,
                HyperliquidPayload::L2Book {
                    bids: vec![level(0.0094, 5000.0), level(0.009399, 7000.0)],
                    asks: vec![level(0.009402, 4000.0), level(0.009403, 9000.0)],
                },
            ),
            // The market moves up between images: the top bid and ask both
            // change, and the old asks below the new top ask leave the book.
            event(
                130,
                HyperliquidPayload::Bbo {
                    bid: Some(level(0.009403, 2000.0)),
                    ask: Some(level(0.009405, 3000.0)),
                },
            ),
            // Repeats the top: no change, so no update, but still an envelope.
            event(
                260,
                HyperliquidPayload::Bbo {
                    bid: Some(level(0.009403, 2000.0)),
                    ask: Some(level(0.009405, 3000.0)),
                },
            ),
            event(
                300,
                HyperliquidPayload::Trade {
                    side: Side::Buy,
                    price: 0.009405,
                    size: 1000.0,
                    hash: "0x1".to_owned(),
                    trade_id: "7".to_owned(),
                    users: Vec::new(),
                },
            ),
        ];

        let mut live = Vec::new();
        for event in events {
            let updates = recorder.live_updates(&event);
            let sequence_number = recorder.live.sequence_for(event.received_timestamp_ns);
            let payload = crate::live_publish::encode_envelope(
                crate::live_publish::LiveEnvelopeMeta::new(
                    "HYPERLIQUID",
                    &market.symbol,
                    sequence_number,
                    "test",
                    event.timestamp_ns,
                    event.received_timestamp_ns,
                )
                .with_market_type("perp"),
                updates,
            );
            let parsed = crate::live_consume::parse_market_data_envelope(&payload)
                .unwrap()
                .expect("parsed live envelope");
            live.push(
                parsed
                    .packet
                    .map(|packet| packet.into_updates())
                    .unwrap_or_default(),
            );
            recorder
                .writer
                .hold_with(event.received_timestamp_ns, move || {
                    event.to_avro(sequence_number)
                });
        }
        recorder.writer.close().unwrap();

        // The moving bbo reaches the live book as compact book deltas (1 new bid,
        // 2 removed better asks, 1 new ask); the repeat publishes nothing.
        assert_eq!(live.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1, 0, 1]);
        let moved = live[1][0]
            .as_multi_level_book_update()
            .expect("compact multi-level book delta on live bbo");
        assert_eq!(
            moved
                .updates
                .iter()
                .map(|u| (u.side, u.price, u.qty_before, u.qty_after))
                .collect::<Vec<_>>(),
            vec![
                (monte_core::Side::Buy, 0.009403, 0.0, 2000.0),
                (monte_core::Side::Sell, 0.009402, 0.0, 0.0),
                (monte_core::Side::Sell, 0.009403, 0.0, 0.0),
                (monte_core::Side::Sell, 0.009405, 0.0, 3000.0),
            ]
        );

        let reader =
            crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
        let mut replayed: Vec<_> = reader
            .load_packets(
                &market.instrument(),
                (start_ns - 1_000_000_000) as u64,
                (start_ns + 5_000_000_000) as u64,
            )
            .unwrap()
            .into_iter()
            .flat_map(|packet| packet.into_updates())
            .collect();
        // Replay notes each update's venue time for a simulator on venue time;
        // the live stream, which only strategies read, does not carry it.
        for update in &mut replayed {
            if !matches!(
                update.payload,
                monte_engine::MarketDataUpdatePayload::PublicTrade(_)
            ) {
                update.header.venue_timestamp_ns = None;
            }
        }
        assert_eq!(live.concat(), replayed);
    });
}

/// `l2Book` and `bbo` messages older than `min_trade_timestamp_ns` must not be
/// dropped, while stale trades older than the lookback are still filtered.
#[test]
fn book_and_bbo_older_than_lookback_are_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = chrono::Utc::now().timestamp_millis() - 3_600_000;
    let book = json!({
        "channel": "l2Book",
        "data": {
            "coin": "xyz:ANT",
            "time": old_ms,
            "levels": [
                [{"px": "101.5", "sz": "2.25", "n": 3}],
                [{"px": "101.75", "sz": "1.5", "n": 1}]
            ]
        }
    });
    let bbo = json!({
        "channel": "bbo",
        "data": {
            "coin": "xyz:ANT",
            "time": old_ms + 100,
            "bbo": [
                {"px": "101.55", "sz": "2.0", "n": 2},
                {"px": "101.75", "sz": "1.5", "n": 1}
            ]
        }
    });
    let stale_trade = json!({
        "channel": "trades",
        "data": [{
            "coin": "xyz:ANT",
            "side": "B",
            "px": "101.75",
            "sz": "0.5",
            "time": old_ms,
            "hash": "0xabc",
            "tid": 1,
            "users": ["0x1", "0x2"]
        }]
    });
    let socket = runtime.block_on(scripted_socket(3, vec![book, bbo, stale_trade]));
    with_recorder_env(
        &runtime,
        "hyperliquid_lookback",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let files = segment_files(&root.join("market_data/hyperliquid/events/xyz:ANT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader =
                apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let event_types: Vec<String> = reader
                .map(|row| match row.unwrap() {
                    apache_avro::types::Value::Record(fields) => fields
                        .into_iter()
                        .find(|(name, _)| name == "eventType")
                        .and_then(|(_, value)| match value {
                            apache_avro::types::Value::Enum(_, label) => Some(label),
                            _ => None,
                        })
                        .expect("eventType enum"),
                    other => panic!("expected record, got {other:?}"),
                })
                .collect();
            assert_eq!(
                event_types,
                vec!["L2Book".to_string(), "Bbo".to_string()],
                "l2Book and bbo must be kept even when older than the lookback, while stale trade is dropped"
            );
        },
    );
}

/// Every fill in a single Hyperliquid `trades` frame shares one receive
/// timestamp and must go out in one live envelope (same sequence number),
/// matching replay's packet grouping.
#[test]
fn a_multi_trade_frame_shares_one_envelope_sequence() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let trades = json!({
        "channel": "trades",
        "data": [
            {
                "coin": "xyz:ANT",
                "side": "B",
                "px": "101.75",
                "sz": "0.5",
                "time": now_ms,
                "hash": "0x1",
                "tid": 1,
                "users": ["0x1", "0x2"]
            },
            {
                "coin": "xyz:ANT",
                "side": "B",
                "px": "101.80",
                "sz": "0.75",
                "time": now_ms,
                "hash": "0x2",
                "tid": 2,
                "users": ["0x1", "0x3"]
            }
        ]
    });
    let socket = runtime.block_on(scripted_socket(3, vec![trades]));
    with_recorder_env(
        &runtime,
        "hyperliquid_multi_trade_frame",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let files = segment_files(&root.join("market_data/hyperliquid/events/xyz:ANT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader =
                apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let sequences: Vec<i64> = reader
                .map(|row| match row.unwrap() {
                    apache_avro::types::Value::Record(fields) => fields
                        .into_iter()
                        .find(|(name, _)| name == "sequenceNumber")
                        .and_then(|(_, value)| match value {
                            apache_avro::types::Value::Long(seq) => Some(seq),
                            _ => None,
                        })
                        .expect("sequenceNumber long"),
                    other => panic!("expected record, got {other:?}"),
                })
                .collect();
            assert_eq!(sequences, vec![0, 0]);
        },
    );
}

fn deflate_base64(payload: &JsonValue) -> String {
    use base64::Engine as _;
    use flate2::{Compression, write::DeflateEncoder};
    use std::io::Write;

    let bytes = serde_json::to_vec(payload).unwrap();
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&bytes).unwrap();
    let compressed = encoder.finish().unwrap();
    base64::engine::general_purpose::STANDARD.encode(compressed)
}

/// The recorder subscribes to `l2` (`{"type":"l2","c":...}`), `bbo`, and
/// `trades`, reconstructs both uncompressed (`u`) and raw-DEFLATE compressed
/// (`c`) diffs independently of interleaved `bbo` updates, and drops level
/// `order_count` on diff-derived snapshots so counts are never stale.
#[test]
fn l2_snapshot_and_diffs_reconstruct_and_replay_across_bbo() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();

    let snapshot = json!({
        "channel": "l2",
        "data": {
            "s": {
                "coin": "xyz:ANT",
                "time": now_ms,
                "levels": [
                    [
                        {"px": "101.5", "sz": "2.0", "n": 3},
                        {"px": "101.0", "sz": "4.0", "n": 2}
                    ],
                    [
                        {"px": "102.0", "sz": "1.5", "n": 1},
                        {"px": "102.5", "sz": "3.0", "n": 4}
                    ]
                ]
            }
        }
    });
    // Interleaved BBO shifts the top of HyperliquidBookState, which must not
    // shift the index-based removals of the next `l2` diff.
    let bbo = json!({
        "channel": "bbo",
        "data": {
            "coin": "xyz:ANT",
            "time": now_ms + 100,
            "bbo": [
                {"px": "101.75", "sz": "5.0", "n": 1},
                {"px": "102.25", "sz": "2.5", "n": 2}
            ]
        }
    });
    // Uncompressed diff: remove bid[1] (101.0) and ask[0] (102.0), update
    // bid 101.5 -> 6.0 and insert bid 101.75 (5.0) + ask 103.0 (8.0).
    let uncompressed_diff = json!({
        "channel": "l2",
        "data": {
            "u": {
                "c": "xyz:ANT",
                "t": now_ms + 500,
                "l": [
                    [{"p": "101.5", "s": "6.0"}, {"p": "101.75", "s": "5.0"}],
                    [{"p": "103.0", "s": "8.0"}]
                ],
                "r": [[1], [0]]
            }
        }
    });
    // Compressed diff: remove bid[0] (101.75) and ask[1] (103.0), update
    // ask 102.5 -> 9.0.
    let compressed_diff = json!({
        "channel": "l2",
        "data": {
            "c": deflate_base64(&json!({
                "c": "xyz:ANT",
                "t": now_ms + 1000,
                "l": [[], [{"p": "102.5", "s": "9.0"}]],
                "r": [[0], [1]]
            }))
        }
    });

    let socket = runtime.block_on(scripted_socket(
        3,
        vec![snapshot, bbo, uncompressed_diff, compressed_diff],
    ));
    with_recorder_env(
        &runtime,
        "hyperliquid_l2_diffs",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let updates: Vec<_> = reader
                .load_packets(
                    &monte_core::InstrumentId::from("HYPERLIQUID.XYZ.ANTUSDCP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap()
                .into_iter()
                .flat_map(|p| p.into_updates())
                .collect();
            assert_eq!(updates.len(), 4, "snapshot, bbo, u-diff, c-diff");

            // 1. Initial snapshot preserves venue order counts.
            let snap0 = updates[0].as_book_snapshot().unwrap();
            assert_eq!(snap0.bids[0].order_count, Some(3));
            assert_eq!(snap0.asks[0].order_count, Some(1));

            // 3. Uncompressed diff produces sorted book with unknown order counts.
            let snap2 = updates[2].as_book_snapshot().unwrap();
            assert_eq!(
                snap2
                    .bids
                    .iter()
                    .map(|l| (l.price, l.quantity(), l.order_count))
                    .collect::<Vec<_>>(),
                vec![(101.75, 5.0, None), (101.5, 6.0, None)]
            );
            assert_eq!(
                snap2
                    .asks
                    .iter()
                    .map(|l| (l.price, l.quantity(), l.order_count))
                    .collect::<Vec<_>>(),
                vec![(102.5, 3.0, None), (103.0, 8.0, None)]
            );

            // 4. Compressed diff applies on top of the uncompressed diff state.
            let snap3 = updates[3].as_book_snapshot().unwrap();
            assert_eq!(
                snap3
                    .bids
                    .iter()
                    .map(|l| (l.price, l.quantity(), l.order_count))
                    .collect::<Vec<_>>(),
                vec![(101.5, 6.0, None)]
            );
            assert_eq!(
                snap3
                    .asks
                    .iter()
                    .map(|l| (l.price, l.quantity(), l.order_count))
                    .collect::<Vec<_>>(),
                vec![(102.5, 9.0, None)]
            );
        },
    );
}

#[test]
fn subscribe_market_uses_l2_bbo_and_trades() {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct RecordingSink(Vec<JsonValue>);
    impl Sink<Message> for RecordingSink {
        type Error = WsError;
        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            let Message::Text(text) = item else {
                panic!("expected text frame");
            };
            self.0.push(serde_json::from_str(&text).unwrap());
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "hyperliquid_sub_shape", &["xyz:ANT"], &[], |_| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let market = config.markets[0].clone();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/hyperliquid_market_event.avsc")).unwrap(),
        ));
        let app = App::new(config, schema).unwrap();
        let mut sink = RecordingSink(Vec::new());
        runtime
            .block_on(app.subscribe_market(&mut sink, &market))
            .unwrap();
        assert_eq!(
            sink.0,
            vec![
                json!({"method": "subscribe", "subscription": {"type": "l2", "c": "xyz:ANT"}}),
                json!({"method": "subscribe", "subscription": {"type": "bbo", "coin": "xyz:ANT"}}),
                json!({"method": "subscribe", "subscription": {"type": "trades", "coin": "xyz:ANT"}}),
            ]
        );
    });
}

/// Subscribing a coin sends its latest trades. One added while recording skips
/// those from before it was added, as every coin does at startup.
#[test]
fn a_hot_added_coin_skips_older_trades() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "hyperliquid_hot_add", &["xyz:ANT"], &[], |_| {
        let updated = runtime.block_on(Config::from_env()).unwrap();
        let mut config = updated.clone();
        config.markets.clear();
        // Recording began an hour before the coin was added.
        config.initial_lookback = Duration::from_secs(3600);
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/hyperliquid_market_event.avsc")).unwrap(),
        ));
        let mut app = App::new(config, schema).unwrap();
        app.add_market(&updated, updated.markets[0].clone())
            .unwrap();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let trade = |id: i64, time: i64| {
            json!({
                "coin": "xyz:ANT", "side": "B", "px": "101.75", "sz": "0.5",
                "time": time, "hash": "0xabc", "tid": id, "users": ["0x1", "0x2"]
            })
        };
        let trades = json!({
            "channel": "trades",
            "data": [trade(1, now_ms - 600_000), trade(2, now_ms)]
        });
        app.handle_text(&trades.to_string(), now_ms * 1_000_000)
            .unwrap();
        let recorded: Vec<_> = app.markets["xyz:ANT"]
            .recent_trades
            .iter()
            .map(|(_, id)| id.as_str())
            .collect();
        assert_eq!(recorded, ["2"]);
    });
}

/// An `l2` diff before the initial snapshot fails the recorder so the service
/// restarts and re-seeds cleanly.
#[test]
fn l2_diff_before_snapshot_errors() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let diff = json!({
        "channel": "l2",
        "data": {
            "u": {
                "c": "xyz:ANT",
                "t": now_ms,
                "l": [[{"p": "101.5", "s": "1.0"}], []],
                "r": [[], []]
            }
        }
    });
    let socket = runtime.block_on(scripted_socket(3, vec![diff]));
    with_recorder_env(
        &runtime,
        "hyperliquid_l2_diff_before_snap",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
        |_| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("diff before snapshot must error");
            assert!(
                format!("{error:#}").contains("arrived before snapshot"),
                "{error:#}"
            );
        },
    );
}

/// An out-of-bounds removal index in an `l2` diff fails the recorder so it
/// reconnects rather than silently drifting.
#[test]
fn l2_diff_out_of_bounds_removal_errors() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let snapshot = json!({
        "channel": "l2",
        "data": {
            "s": {
                "coin": "xyz:ANT",
                "time": now_ms,
                "levels": [
                    [{"px": "101.5", "sz": "2.0", "n": 1}],
                    [{"px": "102.0", "sz": "1.5", "n": 1}]
                ]
            }
        }
    });
    let bad_diff = json!({
        "channel": "l2",
        "data": {
            "u": {
                "c": "xyz:ANT",
                "t": now_ms + 500,
                "l": [[], []],
                "r": [[5], []]
            }
        }
    });
    let socket = runtime.block_on(scripted_socket(3, vec![snapshot, bad_diff]));
    with_recorder_env(
        &runtime,
        "hyperliquid_l2_oob_removal",
        &["xyz:ANT"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
        |_| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("out-of-bounds removal must error");
            assert!(format!("{error:#}").contains("out of bounds"), "{error:#}");
        },
    );
}

#[test]
fn l2_decompress_rejects_malformed_and_oversized_payloads() {
    use base64::Engine as _;
    use flate2::{Compression, write::DeflateEncoder};
    use std::io::Write;

    let bad_b64 = l2::decompress_diff("not-valid-base64!!!").unwrap_err();
    assert!(
        format!("{bad_b64:#}").contains("base64-decode"),
        "{bad_b64:#}"
    );

    // Valid base64, invalid raw DEFLATE bytes.
    let bad_deflate =
        l2::decompress_diff(&base64::engine::general_purpose::STANDARD.encode(b"\xff\xff\xff"))
            .unwrap_err();
    assert!(
        format!("{bad_deflate:#}").contains("deflate-decompress"),
        "{bad_deflate:#}"
    );

    // Valid raw DEFLATE that expands past MAX_DECOMPRESSED_BYTES.
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder
        .write_all(&vec![b'a'; l2::MAX_DECOMPRESSED_BYTES + 16])
        .unwrap();
    let encoded = base64::engine::general_purpose::STANDARD.encode(encoder.finish().unwrap());
    let oversized = l2::decompress_diff(&encoded).unwrap_err();
    assert!(
        format!("{oversized:#}").contains("exceeds maximum decompressed size"),
        "{oversized:#}"
    );
}

/// Public MON wire frames captured 2026-12-11: initial snapshot, the already
/// reflected same-time diff, then a later valid diff. Replay must preserve
/// the snapshot and next real state without applying the duplicate twice.
#[test]
fn recorded_duplicate_initial_l2_diff_preserves_book_and_replay() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let messages: Vec<JsonValue> = include_str!(
        "../../../tests/fixtures/hyperliquid_l2_duplicate_startup_2026-12-11.jsonl"
    )
    .lines()
    .map(|line| serde_json::from_str(line).unwrap())
    .collect();
    let socket = runtime.block_on(scripted_socket(3, messages));
    with_recorder_env(
        &runtime,
        "hyperliquid_duplicate_initial_diff",
        &["MON"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let before = now_timestamp_ns().unwrap() - 60_000_000_000;
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .unwrap()
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("closed by the venue"),
                "{error:#}"
            );
            let after = now_timestamp_ns().unwrap() + 60_000_000_000;
            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &InstrumentId::from("HYPERLIQUID.MONUSDCP"),
                    before as u64,
                    after as u64,
                )
                .unwrap();
            let books: Vec<_> = packets
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| u.as_book_snapshot())
                .collect();
            assert_eq!(books.len(), 2);
            assert_eq!(books[0].bids.len(), 20);
            assert_eq!(
                books[1].bids.len(),
                20,
                "duplicate diff is already represented by the initial snapshot"
            );
            assert_eq!(books[1].asks.len(), 20);
            assert_eq!(books[1].bids[0].price, 0.006462);
            assert_eq!(books[1].bids[0].quantity(), 24832.0);
            assert_eq!(books[1].asks[0].price, 0.006466);
            assert_eq!(books[1].bids.last().unwrap().price, 0.006433);
        },
    );
}

/// HIP-4 outcome markets resolve via `outcomeMeta`, subscribe only to `l2` and
/// `trades` (omitting `bbo` because `bbo` lacks complemented liquidity), ignore
/// any unsolicited `bbo` frame, and replay both `l2` snapshots and `trades`.
#[test]
fn hip4_outcome_omits_bbo_and_replays_l2_and_trades() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let l2_snapshot = json!({
        "channel": "l2",
        "data": {
            "s": {
                "coin": "#713380",
                "time": now_ms,
                "levels": [
                    [{"px": "0.49729", "sz": "159", "n": 1}, {"px": "0.49", "sz": "50", "n": 1}],
                    [{"px": "0.49772", "sz": "1000", "n": 1}, {"px": "0.518", "sz": "50", "n": 1}]
                ]
            }
        }
    });
    // Unsolicited direct-only bbo that would have stripped 0.49772 if applied.
    let unsolicited_bbo = json!({
        "channel": "bbo",
        "data": {
            "coin": "#713380",
            "time": now_ms + 50,
            "bbo": [
                {"px": "0.49729", "sz": "159", "n": 1},
                {"px": "0.518", "sz": "50", "n": 1}
            ]
        }
    });
    let trade = json!({
        "channel": "trades",
        "data": [{
            "coin": "#713380",
            "side": "B",
            "px": "0.49772",
            "sz": "25",
            "time": now_ms + 100,
            "hash": "0xfeed",
            "tid": 42,
            "users": ["0x1", "0x2"]
        }]
    });
    // Outcome markets subscribe to only 2 channels (`l2` and `trades`, no `bbo`).
    let socket = runtime.block_on(scripted_socket(2, vec![l2_snapshot, unsolicited_bbo, trade]));
    with_recorder_env(
        &runtime,
        "hyperliquid_hip4_outcome",
        &["#713380"],
        &[("HYPERLIQUID_WS_URL", Some(socket.url.as_str()))],
        |root| {
            let before = now_timestamp_ns().unwrap() - 60_000_000_000;
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .unwrap()
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("closed by the venue"),
                "{error:#}"
            );
            let after = now_timestamp_ns().unwrap() + 60_000_000_000;
            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let instrument = InstrumentId::from("HYPERLIQUID.OUTCOME.71338_YES");
            let packets = reader
                .load_packets(&instrument, before as u64, after as u64)
                .unwrap();
            let updates: Vec<_> = packets.into_iter().flat_map(|p| p.into_updates()).collect();
            // Exactly 1 BookSnapshot and 1 PublicTrade (unsolicited bbo ignored).
            assert_eq!(updates.len(), 2, "{updates:?}");
            let snap = updates[0].as_book_snapshot().expect("first update is l2 snapshot");
            assert_eq!(snap.bids[0].price, 0.49729);
            assert_eq!(snap.asks[0].price, 0.49772);
            let trade = updates[1]
                .as_trade_update()
                .expect("second update is trade");
            assert_eq!(trade.price, 0.49772);
            assert_eq!(trade.size, 25.0);
            assert_eq!(trade.side, monte_core::Side::Buy);
        },
    );
}


