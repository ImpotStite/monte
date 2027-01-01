use super::*;
use crate::test_env::{
    replay_recent, scripted_socket, segment_definition, segment_files, segment_rows, serve_json,
};
use monte_engine::MarketDataUpdatePayload;
use serde_json::Value as JsonValue;
use std::path::Path;

/// A fake `/v1/orderbook/instruments` API serving trimmed live responses.
async fn fake_instruments() -> String {
    serve_json(|target, _| {
        let Some(query) = target.strip_prefix("/v1/orderbook/instruments?markets=") else {
            return (404, json!({"error": {"name": 404, "message": "Not found"}}));
        };
        let all = [
            json!({
                "market": "KRW-BTC",
                "quote_currency": "KRW",
                "tick_size": "1000",
                "supported_levels": ["0", "10000", "100000"]
            }),
            json!({
                "market": "USDT-BTC",
                "quote_currency": "USDT",
                "tick_size": "0.01",
                "supported_levels": ["0"]
            }),
            json!({
                "market": "BTC-ETH",
                "quote_currency": "BTC",
                "tick_size": "0.00000001",
                "supported_levels": ["0"]
            }),
        ];
        let mut matched = Vec::new();
        for requested in query.split(',') {
            let Some(item) = all
                .iter()
                .find(|entry| entry["market"].as_str() == Some(requested))
            else {
                return (
                    404,
                    json!({"error": {"name": 404, "message": "Code not found"}}),
                );
            };
            matched.push(item.clone());
        }
        (200, JsonValue::Array(matched))
    })
    .await
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn orderbook_msg(code: &str, ts_ms: i64) -> JsonValue {
    json!({
        "ty": "orderbook",
        "cd": code,
        "tms": ts_ms,
        "tas": 1.5,
        "tbs": 2.25,
        "obu": [
            {
                "ap": 63700000.0,
                "bp": 63677000.0,
                "as": 0.5,
                "bs": 1.25
            },
            {
                "ap": 63710000.0,
                "bp": 63670000.0,
                "as": 1.0,
                "bs": 1.0
            },
            {
                "ap": 0.0,
                "bp": 0.0,
                "as": 0.0,
                "bs": 0.0
            }
        ],
        "st": "REALTIME",
        "lv": 0
    })
}

#[allow(clippy::too_many_arguments)]
fn trade_msg(
    code: &str,
    trade_ts_ms: i64,
    publish_ts_ms: i64,
    ask_bid: &str,
    price: f64,
    volume: f64,
    seq: i64,
    stream_type: &str,
) -> JsonValue {
    json!({
        "ty": "trade",
        "cd": code,
        "tms": publish_ts_ms,
        "td": "2026-12-06",
        "ttm": "22:00:00",
        "ttms": trade_ts_ms,
        "tp": price,
        "tv": volume,
        "ab": ask_bid,
        "sid": seq,
        "st": stream_type
    })
}

fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[&str],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let rest_url = runtime.block_on(fake_instruments());
    let entries: Vec<JsonValue> = markets.iter().map(|m| json!({"market": m})).collect();
    let mut all_vars = vec![
        ("UPBIT_REST_URL", Some(rest_url.as_str())),
        ("UPBIT_WS_URL", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

fn record_until_close(runtime: &tokio::runtime::Runtime, root: &Path) {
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

/// The host lists only the Upbit market code (`KRW-BTC`); the recorder names
/// it `UPBIT.BTCKRW`, writes the market definition into the segment header,
/// assigns venue timestamps to `venue_timestamp_ns`, skips SNAPSHOT trades,
/// and replays cleanly from the segment alone.
#[test]
fn a_recording_carries_definition_venue_timestamps_and_replays() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let base_ms = now_ms();
    let ob_ts_ms = base_ms;
    let trade_exec_ms = base_ms + 12;
    let trade_pub_ms = base_ms + 58;
    let sell_exec_ms = base_ms + 25;
    let sell_pub_ms = base_ms + 70;

    // 1 subscription message sent by the recorder.
    let socket = runtime.block_on(scripted_socket(
        1,
        vec![
            // Snapshot trade on subscribe must be skipped.
            trade_msg(
                "KRW-BTC",
                base_ms - 5000,
                base_ms - 4950,
                "BID",
                63700000.0,
                0.1,
                100,
                "SNAPSHOT",
            ),
            // Keepalive status frame must be ignored.
            json!({"status": "UP"}),
            // Orderbook snapshot (with trailing 0/0 padded level filtered out).
            orderbook_msg("KRW-BTC", ob_ts_ms),
            // Realtime buy-aggressor trade (BID).
            trade_msg(
                "KRW-BTC",
                trade_exec_ms,
                trade_pub_ms,
                "BID",
                63700000.0,
                0.25,
                101,
                "REALTIME",
            ),
            // Realtime sell-aggressor trade (ASK).
            trade_msg(
                "KRW-BTC",
                sell_exec_ms,
                sell_pub_ms,
                "ASK",
                63677000.0,
                0.5,
                102,
                "REALTIME",
            ),
        ],
    ));

    with_recorder_env(
        &runtime,
        "upbit_definition_and_replay",
        &["KRW-BTC"],
        &[("UPBIT_WS_URL", Some(socket.url.as_str()))],
        |root| {
            record_until_close(&runtime, root);
            let files = segment_files(&root.join("market_data/upbit/events/KRW-BTC"));
            assert_eq!(files.len(), 1, "{files:?}");

            let definition: MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "UPBIT.BTCKRW");
            assert_eq!(definition.market, "KRW-BTC");
            assert_eq!(definition.base, "BTC");
            assert_eq!(definition.quote, "KRW");
            assert_eq!(definition.tick_size, "1000");

            // 1 orderbook + 2 realtime trades (snapshot trade + status skipped).
            assert_eq!(segment_rows(&files[0]), 3);

            // Verify archived eventTimestampNs (publish time) vs timestampNs (venue execution time).
            let archived: Vec<(Option<i64>, i64)> = {
                let file = std::fs::File::open(&files[0]).unwrap();
                let reader = apache_avro::Reader::new(file).unwrap();
                reader
                    .map(|row| {
                        let Value::Record(fields) = row.unwrap() else {
                            panic!("expected Avro record");
                        };
                        let event_ts = match &fields
                            .iter()
                            .find(|(name, _)| name == "eventTimestampNs")
                            .unwrap()
                            .1
                        {
                            Value::Union(_, inner) => match inner.as_ref() {
                                Value::Long(v) => Some(*v),
                                Value::Null => None,
                                other => panic!("unexpected eventTimestampNs: {other:?}"),
                            },
                            other => panic!("unexpected eventTimestampNs: {other:?}"),
                        };
                        let ts = match &fields
                            .iter()
                            .find(|(name, _)| name == "timestampNs")
                            .unwrap()
                            .1
                        {
                            Value::Long(v) => *v,
                            other => panic!("unexpected timestampNs: {other:?}"),
                        };
                        (event_ts, ts)
                    })
                    .collect()
            };
            assert_eq!(
                archived,
                vec![
                    (Some(ob_ts_ms * 1_000_000), ob_ts_ms * 1_000_000),
                    (Some(trade_pub_ms * 1_000_000), trade_exec_ms * 1_000_000),
                    (Some(sell_pub_ms * 1_000_000), sell_exec_ms * 1_000_000),
                ]
            );

            let packets = replay_recent(&root.join("market_data"), "UPBIT.BTCKRW").unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            assert_eq!(updates.len(), 3);

            // 1st update: BookSnapshot with 2 non-zero bids & 2 non-zero asks,
            // venue_timestamp_ns = ob_ts_ms * 1_000_000.
            assert_eq!(
                updates[0].header.venue_timestamp_ns,
                Some((ob_ts_ms * 1_000_000) as u64)
            );
            match &updates[0].payload {
                MarketDataUpdatePayload::Snapshot(monte_engine::SnapshotUpdate::BookSnapshot(
                    snapshot,
                )) => {
                    assert_eq!(snapshot.bids.len(), 2);
                    assert_eq!(snapshot.asks.len(), 2);
                    assert_eq!(snapshot.bids[0].price, 63677000.0);
                    assert_eq!(snapshot.bids[0].quantity(), 1.25);
                    assert_eq!(snapshot.asks[0].price, 63700000.0);
                    assert_eq!(snapshot.asks[0].quantity(), 0.5);
                }
                other => panic!("expected BookSnapshot, got {other:?}"),
            }

            // 2nd update: Buy aggressor trade using trade_timestamp (not publish timestamp).
            assert_eq!(
                updates[1].header.venue_timestamp_ns,
                Some((trade_exec_ms * 1_000_000) as u64)
            );
            match &updates[1].payload {
                MarketDataUpdatePayload::PublicTrade(
                    monte_engine::PublicTradeUpdate::TradeUpdate(trade),
                ) => {
                    assert_eq!(trade.side, Side::Buy);
                    assert_eq!(trade.price, 63700000.0);
                    assert_eq!(trade.size, 0.25);
                }
                other => panic!("expected Trade, got {other:?}"),
            }

            // 3rd update: Sell aggressor trade using trade_timestamp.
            assert_eq!(
                updates[2].header.venue_timestamp_ns,
                Some((sell_exec_ms * 1_000_000) as u64)
            );
            match &updates[2].payload {
                MarketDataUpdatePayload::PublicTrade(
                    monte_engine::PublicTradeUpdate::TradeUpdate(trade),
                ) => {
                    assert_eq!(trade.side, Side::Sell);
                    assert_eq!(trade.price, 63677000.0);
                    assert_eq!(trade.size, 0.5);
                }
                other => panic!("expected Trade, got {other:?}"),
            }

            // Unknown instrument returns a clear error.
            let error = replay_recent(&root.join("market_data"), "UPBIT.NOPEKRW").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Upbit market recorded under"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn refuses_websocket_error_frame() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(
        1,
        vec![json!({
            "error": {
                "name": "INVALID_PARAM",
                "message": "bad codes"
            }
        })],
    ));
    with_recorder_env(
        &runtime,
        "upbit_ws_error",
        &["KRW-BTC"],
        &[("UPBIT_WS_URL", Some(socket.url.as_str()))],
        |_root| {
            let result = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
            });
            let error = result.expect("the recorder ends").expect_err("ws error");
            assert!(
                format!("{error:#}").contains("INVALID_PARAM"),
                "unexpected error: {error:#}"
            );
        },
    );
}

#[test]
fn a_market_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "upbit_unlisted", &["KRW-NOPE"], &[], |_| {
        let error = runtime
            .block_on(Config::from_env())
            .err()
            .expect("unlisted market must fail startup");
        assert!(
            format!("{error:#}").contains("Code not found") || format!("{error:#}").contains("404"),
            "{error:#}"
        );
    });
}

#[test]
fn the_recorded_instruments_file_lists_markets_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "upbit_duplicate",
        &["KRW-BTC", "KRW-BTC"],
        &[],
        |_| {
            let error = runtime
                .block_on(Config::from_env())
                .err()
                .expect("duplicate market must fail startup");
            assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
        },
    );
}

#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "upbit_reload_lock", &["KRW-BTC"], &[], |_| {
        let (_, reloaded) = crate::test_env::startup_and_reload(
            || runtime.block_on(Config::from_env()),
            |config| &config.data_dir,
        );
        assert_eq!(reloaded.markets.len(), 1);
    });
}

/// Upbit's production WS v1 sends UTF-8 JSON inside Binary frames. Verify
/// Binary frame decoding, asymmetric 0-padded book filtering, that old
/// orderbook snapshots are NOT dropped by `INITIAL_LOOKBACK_SECONDS`, and that
/// stale REALTIME trades ARE dropped.
#[test]
fn binary_frames_and_lookback_filter_work_as_specified() {
    let runtime = tokio::runtime::Runtime::new().unwrap();

    // Spin up a minimal WS server that reads the subscribe frame and sends
    // Binary frames (matching Upbit's production framing), then closes.
    let ws_url = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let sub = ws.next().await.unwrap().unwrap();
            let sub_json: JsonValue = serde_json::from_str(&sub.into_text().unwrap()).unwrap();
            // Verify subscription payload shape.
            assert_eq!(sub_json[1]["type"], "orderbook");
            assert_eq!(sub_json[1]["codes"], json!(["KRW-BTC.30"]));
            assert_eq!(sub_json[2]["type"], "trade");
            assert_eq!(sub_json[2]["codes"], json!(["KRW-BTC"]));
            assert_eq!(sub_json[2]["is_only_realtime"], true);
            assert_eq!(sub_json[3]["format"], "SIMPLE");

            // Timestamp after subscription so waiting for the test environment
            // cannot age the fresh trade past the five-second lookback.
            let fresh_ms = now_ms();
            let stale_ms = fresh_ms - 120_000;
            let frames = vec![
                // Old orderbook snapshot with asymmetric padding (2 bids, 1 ask).
                json!({
                    "ty": "orderbook",
                    "cd": "KRW-BTC",
                    "tms": stale_ms,
                    "obu": [
                        {"ap": 63700000.0, "bp": 63677000.0, "as": 0.5, "bs": 1.25},
                        {"ap": 0.0, "bp": 63670000.0, "as": 0.0, "bs": 1.0}
                    ],
                    "st": "SNAPSHOT"
                }),
                // Stale REALTIME trade -> dropped by INITIAL_LOOKBACK_SECONDS=5.
                trade_msg(
                    "KRW-BTC",
                    stale_ms,
                    stale_ms + 40,
                    "BID",
                    63700000.0,
                    0.1,
                    200,
                    "REALTIME",
                ),
                // Fresh REALTIME trade -> kept.
                trade_msg(
                    "KRW-BTC",
                    fresh_ms,
                    fresh_ms + 40,
                    "ASK",
                    63677000.0,
                    0.2,
                    201,
                    "REALTIME",
                ),
            ];
            for frame in frames {
                ws.send(Message::Binary(frame.to_string().into_bytes().into()))
                    .await
                    .unwrap();
            }
            ws.send(Message::Close(None)).await.unwrap();
        });
        format!("ws://{addr}")
    });

    with_recorder_env(
        &runtime,
        "upbit_binary_and_lookback",
        &["KRW-BTC"],
        &[
            ("UPBIT_WS_URL", Some(ws_url.as_str())),
            ("INITIAL_LOOKBACK_SECONDS", Some("5")),
        ],
        |root| {
            record_until_close(&runtime, root);
            let files = segment_files(&root.join("market_data/upbit/events/KRW-BTC"));
            assert_eq!(files.len(), 1);
            // 1 stale orderbook snapshot (kept) + 1 fresh trade (kept); stale trade dropped.
            assert_eq!(segment_rows(&files[0]), 2);

            let packets = replay_recent(&root.join("market_data"), "UPBIT.BTCKRW").unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            assert_eq!(updates.len(), 2);
            match &updates[0].payload {
                MarketDataUpdatePayload::Snapshot(monte_engine::SnapshotUpdate::BookSnapshot(
                    snapshot,
                )) => {
                    assert_eq!(snapshot.bids.len(), 2);
                    assert_eq!(snapshot.asks.len(), 1);
                }
                other => panic!("expected BookSnapshot, got {other:?}"),
            }
        },
    );
}

/// Upbit replaces the connection's subscription on each subscribe message, so
/// hot-adding a market must re-send all active markets (sorted).
#[test]
fn hot_reload_resubscribes_with_all_active_markets() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "upbit_hot_reload", &["KRW-BTC"], &[], |_root| {
        let initial = runtime.block_on(Config::from_env()).unwrap();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/upbit_market_event.avsc")).unwrap(),
        ));
        let mut app = App::new(initial.clone(), schema).unwrap();
        let mut new_config = initial;
        new_config.markets.push(
            MarketConfig::new(MarketDefinition {
                schema_version: upbit::DEFINITION_SCHEMA_VERSION,
                instrument: "UPBIT.BTCUSDT".to_owned(),
                market: "USDT-BTC".to_owned(),
                kind: "spot".to_owned(),
                base: "BTC".to_owned(),
                quote: "USDT".to_owned(),
                tick_size: "0.01".to_owned(),
            })
            .unwrap(),
        );

        let mut sent: Vec<Message> = Vec::new();
        {
            let mut sink = Box::pin(futures_util::sink::unfold(
                &mut sent,
                |buf: &mut Vec<Message>, msg| async move {
                    buf.push(msg);
                    Ok::<_, WsError>(buf)
                },
            ));
            runtime
                .block_on(app.refresh_config(&mut sink, new_config))
                .unwrap();
        }
        app.close_writers().unwrap();

        assert_eq!(sent.len(), 1);
        let sub: JsonValue = serde_json::from_str(&sent[0].clone().into_text().unwrap()).unwrap();
        assert_eq!(sub[1]["codes"], json!(["KRW-BTC.30", "USDT-BTC.30"]));
        assert_eq!(sub[2]["codes"], json!(["KRW-BTC", "USDT-BTC"]));
    });
}

/// The live stream builds `MarketDataUpdate`s through the same normalizer
/// replay uses (`LevelEvent::into_updates` + `live_updates_from_market_data_updates`),
/// so live and replay match update-for-update (including `venue_timestamp_ns`
/// and empty-update envelopes for zero-size trades).
#[test]
fn live_updates_are_what_replay_builds_from_the_recording() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "upbit_live_replay_parity",
        &["KRW-BTC"],
        &[],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let market = config.markets[0].clone();
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../schemas/upbit_market_event.avsc")).unwrap(),
            ));
            let mut recorder = MarketRuntime {
                symbol: market.symbol.clone(),
                instrument: market.instrument(),
                last_orderbook_timestamp_ns: None,
                live: LiveBatcher::new(
                    BestEffortNatsPublisher::disabled(),
                    LiveEnvelopeHeader::for_market(
                        upbit::VENUE,
                        &market.symbol,
                        Some("spot"),
                        "test",
                    ),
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
            };

            let start_ns = now_timestamp_ns().unwrap();
            let events = [
                UpbitEvent {
                    event_timestamp_ns: Some(start_ns - 5_000_000),
                    timestamp_ns: start_ns - 5_000_000,
                    received_timestamp_ns: start_ns,
                    market: market.market.clone(),
                    symbol: market.symbol.clone(),
                    source_sequence: None,
                    payload: UpbitPayload::Snapshot {
                        bids: vec![Level {
                            price: 63677000.0,
                            size: 1.25,
                        }],
                        asks: vec![Level {
                            price: 63700000.0,
                            size: 0.5,
                        }],
                    },
                },
                UpbitEvent {
                    event_timestamp_ns: Some(start_ns + 55_000_000),
                    timestamp_ns: start_ns + 10_000_000,
                    received_timestamp_ns: start_ns + 56_000_000,
                    market: market.market.clone(),
                    symbol: market.symbol.clone(),
                    source_sequence: Some(101),
                    payload: UpbitPayload::Trade {
                        side: Side::Buy,
                        price: 63700000.0,
                        size: 0.25,
                        trade_id: "101".to_owned(),
                        extra: (),
                    },
                },
                // Zero-size trade: archived and numbered, produces no update in live or replay.
                UpbitEvent {
                    event_timestamp_ns: Some(start_ns + 64_000_000),
                    timestamp_ns: start_ns + 20_000_000,
                    received_timestamp_ns: start_ns + 65_000_000,
                    market: market.market.clone(),
                    symbol: market.symbol.clone(),
                    source_sequence: Some(102),
                    payload: UpbitPayload::Trade {
                        side: Side::Sell,
                        price: 63677000.0,
                        size: 0.0,
                        trade_id: "102".to_owned(),
                        extra: (),
                    },
                },
            ];

            let mut live = Vec::new();
            for event in events {
                let updates = recorder.live_updates(&event);
                live.push(
                    updates
                        .into_iter()
                        .map(|update| match update {
                            LiveMarketDataUpdate::Update(update) => *update,
                            other => panic!("not a normalized update: {other:?}"),
                        })
                        .collect::<Vec<_>>(),
                );
                let sequence_number = recorder.live.sequence_for(event.received_timestamp_ns);
                recorder
                    .writer
                    .hold_with(event.received_timestamp_ns, move || {
                        event.into_avro(sequence_number)
                    });
            }
            recorder.writer.release().unwrap();
            recorder.writer.close().unwrap();

            assert_eq!(live.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1, 0]);

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let replayed: Vec<_> = reader
                .load_packets(
                    &market.instrument(),
                    (start_ns - 1_000_000_000) as u64,
                    (start_ns + 1_000_000_000) as u64,
                )
                .unwrap()
                .into_iter()
                .flat_map(|packet| packet.into_updates())
                .collect();
            assert_eq!(live.concat(), replayed);
        },
    );
}

/// On hot-reload re-subscribe, Upbit can emit a SNAPSHOT orderbook older than
/// the last REALTIME orderbook already applied; it must be ignored.
#[test]
fn older_orderbook_snapshots_from_resubscribe_are_ignored() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let base_ms = now_ms();
    let socket = runtime.block_on(scripted_socket(
        1,
        vec![
            orderbook_msg("KRW-BTC", base_ms),
            orderbook_msg("KRW-BTC", base_ms - 500),
            orderbook_msg("KRW-BTC", base_ms + 100),
        ],
    ));
    with_recorder_env(
        &runtime,
        "upbit_stale_resub_ob",
        &["KRW-BTC"],
        &[("UPBIT_WS_URL", Some(socket.url.as_str()))],
        |root| {
            record_until_close(&runtime, root);
            let files = segment_files(&root.join("market_data/upbit/events/KRW-BTC"));
            assert_eq!(files.len(), 1);
            // The older snapshot (base_ms - 500) must be dropped, leaving 2 rows.
            assert_eq!(segment_rows(&files[0]), 2);
        },
    );
}
