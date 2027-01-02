//! The Binance recorder end to end, against a fake `exchangeInfo` and
//! websockets.

use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::test_env::{
    Hangup, Pace, assert_gave_up, assert_idle_unhealthy, frames, pinging_socket, reconnect_books,
    reconnecting_socket, replay_recent, replayed_best_bid, run_until_done, scripted_socket,
    segment_definition, segment_files, serve_json, silent_socket, whole_books, with_recorder_env,
    write_recorded_instruments,
};
use std::sync::atomic::Ordering;

/// The documented `exchangeInfo` shapes, trimmed: `BTCUSDT` on spot and
/// USD-M, and `DOGEUSDT`, which no sidecar names, on USD-M.
/// Binance refuses this machine, so these are not copied from live responses.
fn exchange_info(target: &str) -> (u16, JsonValue) {
    let symbol = |symbol: &str, base: &str| {
        json!({
            "symbol": symbol, "status": "TRADING", "baseAsset": base, "quoteAsset": "USDT",
            "contractType": "PERPETUAL", "marginAsset": "USDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.00001"},
                {"filterType": "LOT_SIZE", "stepSize": "1"}
            ]
        })
    };
    if let Some(query) = target.strip_prefix("/api/v3/exchangeInfo?symbols=") {
        if query.contains("NOPE") {
            return (400, json!({"code": -1121, "msg": "Invalid symbol."}));
        }
        return (200, json!({"symbols": [symbol("BTCUSDT", "BTC")]}));
    }
    if target == "/fapi/v1/exchangeInfo" {
        return (
            200,
            json!({"symbols": [symbol("BTCUSDT", "BTC"), symbol("DOGEUSDT", "DOGE")]}),
        );
    }
    (404, json!({"msg": target}))
}

fn entries(markets: &[(&str, &str)]) -> Vec<JsonValue> {
    markets
        .iter()
        .map(|(category, symbol)| json!({"category": category, "symbol": symbol}))
        .collect()
}

/// Run `body` with the fake `exchangeInfo`, `markets` recorded, the spot and
/// USD-M websockets at `spot_ws` and `usdm_ws`, the partial book stream (no
/// REST depth snapshots), and `category` as `BINANCE_CATEGORY`.
fn with_binance(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    sockets: (&str, &str),
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    with_binance_vars(runtime, name, markets, sockets, category, None, &[], body);
}

/// [`with_binance`], with REST also serving `depth` as every depth snapshot,
/// and then `vars` set over its own.
#[allow(clippy::too_many_arguments)]
pub(super) fn with_binance_vars(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    (spot_ws, usdm_ws): (&str, &str),
    category: Option<&str>,
    depth: Option<JsonValue>,
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(move |target, _| match &depth {
        Some(depth) if target.contains("/depth?") => (200, depth.clone()),
        _ => exchange_info(target),
    }));
    with_recorder_env(
        name,
        &entries(markets),
        &[
            ("BINANCE_SPOT_REST_URL", Some(rest_url.as_str())),
            ("BINANCE_USDM_REST_URL", Some(rest_url.as_str())),
            ("BINANCE_SPOT_WS_URL", Some(spot_ws)),
            ("BINANCE_USDM_WS_URL", Some(usdm_ws)),
            ("BINANCE_PERP_WS_URL", None),
            ("BINANCE_WS_URL", None),
            ("BINANCE_BOOK_STREAM", Some("partial")),
            ("BINANCE_DEPTH_LEVELS", None),
            ("BINANCE_DEPTH_INTERVAL", None),
            ("BINANCE_BOOK_TICKER", None),
            ("BINANCE_USDM_FAST_DEPTH", None),
            ("BINANCE_SPOT_SBE", None),
            ("BINANCE_SBE_API_KEY", None),
            ("BINANCE_SPOT_SBE_WS_URL", None),
            ("BINANCE_CATEGORY", category),
        ]
        .into_iter()
        .chain(vars.iter().copied())
        .collect::<Vec<_>>(),
        body,
    );
}

/// Spot's connection closing must end the process, not just spot's loop:
/// otherwise USD-M keeps the process alive, systemd never restarts it, and
/// spot is not recorded until someone notices.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, usdm) =
        runtime.block_on(async { (scripted_socket(0, Vec::new()).await, silent_socket().await) });
    with_binance(
        &runtime,
        "binance_close",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
        (&spot.url, &usdm.url),
        None,
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Binance spot websocket closed by the venue",
            )
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, usdm) =
        runtime.block_on(async { (scripted_socket(0, Vec::new()).await, silent_socket().await) });
    with_binance(
        &runtime,
        "binance_category",
        &[("spot", "BTCUSDT")],
        (&spot.url, &usdm.url),
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(spot.connections.load(Ordering::SeqCst), 1);
            assert_eq!(
                usdm.connections.load(Ordering::SeqCst),
                0,
                "perp is another unit's"
            );
            let venue = root.join("market_data").join("binance");
            assert!(venue.join("spot").join(".writer.lock").exists());
            assert!(!venue.join("usdm").exists(), "nothing written for perp");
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
    let depth = json!({
        "stream": "dogeusdt@depth20@100ms",
        "data": {
            "e": "depthUpdate", "E": now_ms, "T": now_ms, "s": "DOGEUSDT",
            "U": 10, "u": 11, "pu": 9,
            "b": [["0.2", "5"]], "a": [["0.2001", "6"]]
        }
    });
    let usdm = runtime.block_on(scripted_socket(0, vec![depth]));
    with_binance(
        &runtime,
        "binance_definition",
        &[("perp", "DOGEUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("binance/usdm/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: binance::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "BINANCE.DOGEUSDTP");
            assert_eq!(definition.category, binance::Category::Perp);
            assert_eq!(definition.tick_size, "0.00001");

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BINANCE.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 1, "the one book");
        },
    );
}

/// Adding a market to the file subscribes it on the open connection. Binance
/// answers the request before the market's first message.
#[test]
fn a_hot_added_market_records_on_the_open_connection() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let depth = json!({
        "stream": "dogeusdt@depth20@100ms",
        "data": {
            "e": "depthUpdate", "E": now_ms, "T": now_ms, "s": "DOGEUSDT",
            "U": 10, "u": 11, "pu": 9,
            "b": [["0.2", "5"]], "a": [["0.2001", "6"]]
        }
    });
    let messages = vec![json!({"result": null, "id": 1}), depth];
    let usdm = runtime.block_on(scripted_socket(1, messages));
    with_binance_vars(
        &runtime,
        "binance_hot_add",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        None,
        &[("MARKET_DATA_CONFIG_REFRESH_SECONDS", Some("1"))],
        |root| {
            let (dir, connections) = (root.to_path_buf(), usdm.connections.clone());
            runtime.spawn(async move {
                while connections.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let both = entries(&[("perp", "BTCUSDT"), ("perp", "DOGEUSDT")]);
                write_recorded_instruments(&dir, &both);
            });
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Binance usdm websocket closed by the venue",
            );
            let events = root.join("market_data/binance/usdm/events");
            assert_eq!(segment_files(&events.join("DOGEUSDT")).len(), 1);
        },
    );
}

#[test]
fn unlisted_repeated_and_other_category_entries_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (markets, category, error) in [
        (&[("spot", "NOPEUSDT")][..], None, "Invalid symbol"),
        (
            &[("perp", "NOPEUSDT")],
            None,
            "Binance lists no perp symbol NOPEUSDT",
        ),
        (
            &[("perp", "BTCUSDT"), ("perp", "BTCUSDT")],
            None,
            "listed twice",
        ),
        (
            &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
            Some("spot"),
            "BINANCE_CATEGORY=spot records no perp market BTCUSDT",
        ),
    ] {
        with_binance(
            &runtime,
            "binance_refused",
            markets,
            ("ws://unused", "ws://unused"),
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // An instrument ID is not a Binance market.
    with_binance(
        &runtime,
        "binance_ids",
        &[("spot", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |root| {
            crate::test_env::write_recorded_instruments(root, &["BINANCE.BTCUSDT"]);
            assert!(runtime.block_on(Config::from_env()).is_err());
        },
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_binance(
        &runtime,
        "binance_reload",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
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

/// Partial-depth book snapshots older than `min_event_timestamp_ns` must not
/// be dropped, while stale trades older than the lookback are still filtered.
#[test]
fn partial_depth_older_than_lookback_is_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = chrono::Utc::now().timestamp_millis() - 3_600_000;
    let stale_depth = json!({
        "stream": "dogeusdt@depth20@100ms",
        "data": {
            "e": "depthUpdate",
            "E": old_ms,
            "T": old_ms,
            "s": "DOGEUSDT",
            "U": 10,
            "u": 11,
            "pu": 9,
            "b": [["0.2", "5"]],
            "a": [["0.2001", "6"]]
        }
    });
    let stale_trade = json!({
        "stream": "dogeusdt@trade",
        "data": {
            "e": "trade",
            "E": old_ms,
            "T": old_ms,
            "s": "DOGEUSDT",
            "t": 1,
            "p": "0.20005",
            "q": "10",
            "m": false,
            "X": "MARKET"
        }
    });
    let usdm = runtime.block_on(scripted_socket(0, vec![stale_depth, stale_trade]));
    with_binance(
        &runtime,
        "binance_lookback",
        &[("perp", "DOGEUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let files = segment_files(&root.join("market_data/binance/usdm/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let event_types = crate::test_env::segment_event_types(&files[0]);
            assert_eq!(
                event_types,
                vec!["Snapshot".to_string()],
                "partial-depth snapshot must be kept even when older than the lookback, while stale trade is dropped"
            );
        },
    );
}

/// A connection that stops sending frames (including pongs to our pings),
/// without closing, ends the recorder within `SILENCE_LIMIT`.
#[test]
fn a_silent_connection_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let usdm = runtime.block_on(silent_socket());
    with_binance(
        &runtime,
        "binance_silent",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Binance usdm websocket silent for",
            )
        },
    );
}

/// Record diff-depth `BTCUSDT` on `category` from `sockets` with `vars` too,
/// `check` the root, and return how the recorder ended.
fn record_from(
    runtime: &tokio::runtime::Runtime,
    (category, sockets): (&str, (&str, &str)),
    vars: &[(&str, Option<&str>)],
    check: impl FnOnce(&std::path::Path),
) -> anyhow::Result<()> {
    let (markets, mut ended) = ([(category, "BTCUSDT")], None);
    let vars = [&[("BINANCE_BOOK_STREAM", Some("diff"))][..], vars].concat();
    with_binance_vars(
        runtime,
        "binance_reconnect",
        &markets,
        sockets,
        Some(category),
        None,
        &vars,
        |root| {
            ended = Some(run_until_done(runtime, run_from_env));
            check(root);
        },
    );
    ended.unwrap()
}

/// A closed, then a dropped connection are recovered without splitting a window, each loss
/// unseeding the book: the new diffs, even one continuing the old book, wait for a new REST
/// snapshot. Then the recorder gives up on a venue that is down. Pings, acknowledgements and
/// trade frames with no trades do not make a USD-M or Spot SBE connection healthy.
#[test]
fn lost_connections_reconnect_in_process() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    // The REST snapshots the connections' diffs wait for, in turn.
    let snapshots = [
        json!({"lastUpdateId": 101, "E": now_ms, "T": now_ms,
               "bids": [["100.0", "5.0"], ["99.0", "4.0"]], "asks": [["101.0", "6.0"]]}),
        json!({"lastUpdateId": 104, "E": now_ms + 50, "T": now_ms + 50,
               "bids": [["150.0", "1.0"]], "asks": [["151.0", "1.0"]]}),
    ];
    let fetched = std::sync::Arc::new(tokio::sync::Notify::new());
    let fetches = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let rest_url = runtime.block_on(serve_json({
        let (fetched, fetches) = (fetched.clone(), fetches.clone());
        move |target, _| {
            if !target.contains("/depth?") {
                return exchange_info(target);
            }
            fetched.notify_one();
            let index = fetches.fetch_add(1, Ordering::SeqCst).min(1);
            (200, snapshots[index].clone())
        }
    }));
    let diff = |first: i64, last: i64, previous: i64, bid: &str| {
        json!({"stream": "btcusdt@depth@100ms", "data": {
            "e": "depthUpdate", "E": now_ms + last, "T": now_ms + last, "s": "BTCUSDT",
            "U": first, "u": last, "pu": previous, "b": [[bid, "2.0"]], "a": []
        }})
    };
    // The second connection's diff names the first's last `u` as its `pu`.
    let first = frames([diff(100, 102, 99, "100.0")]);
    let second = frames([diff(103, 105, 102, "150.0")]);
    let scripts = vec![(first, Hangup::Away), (second, Hangup::Drop)];
    let usdm = runtime.block_on(reconnecting_socket(0, Pace::Hold(fetched), scripts));
    let vars = [
        ("BINANCE_USDM_REST_URL", Some(rest_url.as_str())),
        ("BINANCE_BOOK_TICKER", Some("false")),
        ("BINANCE_USDM_FAST_DEPTH", Some("0")),
        (RECONNECT_LIMIT_ENV, Some("3")),
    ];
    let sockets = ("perp", ("ws://unused", usdm.url.as_str()));
    let recording = crate::events::recording::Recording::start();
    let result = record_from(&runtime, sockets, &vars, |root| {
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "a snapshot each");
        let rows = reconnect_books(&root.join("market_data/binance/usdm/events/BTCUSDT"));
        let first = ["Snapshot [100.0, 99.0]", "L2Update []", "Snapshot []"];
        let second = ["Snapshot [150.0]", "L2Update []", "Snapshot []"];
        assert_eq!(rows, [first, second].concat());
        // Replayed, the second connection's book starts afresh too.
        let replayed = replay_recent(&root.join("market_data"), "BINANCE.BTCUSDTP").unwrap();
        let (first, second) = ((vec![100.0, 99.0], vec![101.0]), (vec![150.0], vec![151.0]));
        let none = (vec![], vec![]);
        assert_eq!(whole_books(&replayed), [first, none.clone(), second, none]);
    });
    assert_gave_up(result, &usdm, 3, "failed to connect");
    recording.assert_reconnected("usdm");

    let ping = || Message::Ping(Vec::new().into());
    let limit = (RECONNECT_LIMIT_ENV, Some("1"));
    let usdm = [
        limit,
        ("BINANCE_BOOK_TICKER", Some("false")),
        ("BINANCE_USDM_FAST_DEPTH", Some("0")),
    ];
    let idle = (0, Hangup::Away, "closed by the venue");
    assert_idle_unhealthy(&runtime, idle, vec![vec![], vec![ping()]], |url| {
        record_from(&runtime, ("perp", ("ws://unused", url)), &usdm, |_| {})
    });

    let shutdown = Message::Text(r#"{"e":"serverShutdown","E":1700000000000}"#.into());
    let ack = Message::Text(r#"{"result":null,"id":1}"#.into());
    let now_us = chrono::Utc::now().timestamp_micros();
    let no_trades = sbe::test_encode::encode_trades(now_us, now_us, -2, -2, &[], "BTCUSDT");
    let controls = vec![
        vec![shutdown.clone()],
        vec![ping(), ack, shutdown.clone()],
        vec![Message::Binary(no_trades.into()), shutdown],
    ];
    let idle = (0, Hangup::Drop, "serverShutdown");
    assert_idle_unhealthy(&runtime, idle, controls, |url| {
        let sbe = [
            limit,
            ("BINANCE_SBE_API_KEY", Some("test-key")),
            ("BINANCE_SPOT_SBE_WS_URL", Some(url)),
        ];
        let unused = ("ws://unused", "ws://unused");
        record_from(&runtime, ("spot", unused), &sbe, |_| {})
    });
}

/// A connection that keeps pinging but sends no data, without closing, ends
/// the recorder within `DATA_SILENCE_LIMIT`, though its frames keep
/// `SILENCE_LIMIT` from firing.
#[test]
fn a_connection_that_only_pings_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let usdm = runtime.block_on(pinging_socket());
    with_binance(
        &runtime,
        "binance_pinging",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Binance usdm websocket sent no data for",
            )
        },
    );
}

#[test]
fn stream_urls_include_book_ticker_fast_depth_and_spot_sbe_when_configured() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Default diff mode: Spot has @bookTicker, USD-M has @bookTicker + @depth@0ms.
    with_binance_vars(
        &runtime,
        "binance_streams_default",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        None,
        None,
        &[("BINANCE_BOOK_STREAM", Some("diff"))],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let sym = "BTCUSDT".to_string();
            let spot_url = config.ws_url_for(BinanceCategory::Spot, [&sym]).unwrap();
            assert_eq!(
                spot_url,
                "ws://spot/stream?streams=btcusdt@depth@100ms/btcusdt@trade/btcusdt@bookTicker"
            );
            let usdm_url = config.ws_url_for(BinanceCategory::Usdm, [&sym]).unwrap();
            assert_eq!(
                usdm_url,
                "ws://usdm/stream?streams=btcusdt@depth@100ms/btcusdt@trade/btcusdt@bookTicker/btcusdt@depth@0ms"
            );
        },
    );

    // Explicit opt-out of @bookTicker and @depth@0ms.
    with_binance_vars(
        &runtime,
        "binance_streams_opt_out",
        &[("perp", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("perp"),
        None,
        &[
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_BOOK_TICKER", Some("false")),
            ("BINANCE_USDM_FAST_DEPTH", Some("0")),
        ],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let sym = "BTCUSDT".to_string();
            let usdm_url = config.ws_url_for(BinanceCategory::Usdm, [&sym]).unwrap();
            assert_eq!(
                usdm_url,
                "ws://usdm/stream?streams=btcusdt@depth@100ms/btcusdt@trade"
            );
        },
    );

    // Spot SBE auto-enables when BINANCE_SBE_API_KEY is set and fails fast if
    // BINANCE_SPOT_SBE=true without any API key.
    with_binance_vars(
        &runtime,
        "binance_streams_sbe",
        &[("spot", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("spot"),
        None,
        &[
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_SBE_API_KEY", Some("test-ed25519-key")),
            ("BINANCE_SPOT_SBE_WS_URL", Some("ws://spot-sbe")),
        ],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            assert!(config.uses_sbe(BinanceCategory::Spot));
            let sym = "BTCUSDT".to_string();
            let spot_url = config.ws_url_for(BinanceCategory::Spot, [&sym]).unwrap();
            assert_eq!(
                spot_url,
                "ws://spot-sbe/stream?streams=btcusdt@depth/btcusdt@trade/btcusdt@bestBidAsk"
            );
        },
    );
    with_binance_vars(
        &runtime,
        "binance_streams_sbe_missing_key",
        &[("spot", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("spot"),
        None,
        &[
            ("BINANCE_SPOT_SBE", Some("true")),
            ("BINANCE_SBE_API_KEY", Some("  ")),
            ("BINANCE_API_KEY", None),
        ],
        |_| {
            let err = runtime
                .block_on(Config::from_env())
                .err()
                .expect("missing key");
            assert!(
                format!("{err:#}").contains("BINANCE_SBE_API_KEY"),
                "{err:#}"
            );
        },
    );

    // Empty BINANCE_SBE_API_KEY="" must not auto-enable SBE; BINANCE_SPOT_SBE=true
    // without a key must not fail BINANCE_CATEGORY=perp; uppercase "0MS" must
    // normalize and avoid duplicate @depth@0ms.
    with_binance_vars(
        &runtime,
        "binance_streams_edge_cases",
        &[("perp", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("perp"),
        None,
        &[
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_SPOT_SBE", Some("true")),
            ("BINANCE_SBE_API_KEY", Some("")),
            ("BINANCE_API_KEY", None),
            ("BINANCE_DEPTH_INTERVAL", Some(" 0MS ")),
            ("BINANCE_BOOK_TICKER", Some("")),
        ],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            assert!(!config.uses_sbe(BinanceCategory::Usdm));
            assert!(
                config.book_ticker,
                "empty bool env falls back to default true"
            );
            let sym = "BTCUSDT".to_string();
            let usdm_url = config.ws_url_for(BinanceCategory::Usdm, [&sym]).unwrap();
            assert_eq!(
                usdm_url,
                "ws://usdm/stream?streams=btcusdt@depth@0ms/btcusdt@trade/btcusdt@bookTicker"
            );
        },
    );
}

#[test]
fn usdm_book_ticker_and_fast_depth_arbitrate_and_survive_fast_gap() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let rest_snapshot = json!({
        "lastUpdateId": 100,
        "E": now_ms,
        "T": now_ms,
        "bids": [["100.0", "5.0"], ["99.0", "4.0"]],
        "asks": [["101.0", "6.0"], ["102.0", "7.0"]]
    });
    let depth_served = Arc::new(Notify::new());
    let depth_served_rest = depth_served.clone();
    let rest_url = runtime.block_on(serve_json(move |target, _| {
        if target.contains("/depth?") {
            depth_served_rest.notify_one();
            (200, rest_snapshot.clone())
        } else {
            exchange_info(target)
        }
    }));

    // 1. Canonical @depth@100ms bridging snapshot (U=100, u=102)
    // 2. Contiguous @depth@0ms fast diff (pu=102, u=104) setting 100.5 -> 2.0
    // 3. Fresh @bookTicker (u=106) overlaying top 100.6 -> 1.5
    // 4. Gapped @depth@0ms (pu=105 != 104) — must NOT clear book or trigger REST resync
    // 5. Canonical @depth@100ms catching up (pu=102, u=108)
    let frames = vec![
        json!({
            "stream": "btcusdt@depth@100ms",
            "data": {
                "e": "depthUpdate", "E": now_ms, "T": now_ms, "s": "BTCUSDT",
                "U": 100, "u": 102, "pu": 99,
                "b": [["100.0", "6.0"]], "a": []
            }
        }),
        json!({
            "stream": "btcusdt@depth@0ms",
            "data": {
                "e": "depthUpdate", "E": now_ms + 5, "T": now_ms + 5, "s": "BTCUSDT",
                "U": 103, "u": 104, "pu": 102,
                "b": [["100.5", "2.0"]], "a": []
            }
        }),
        json!({
            "stream": "btcusdt@bookTicker",
            "data": {
                "e": "bookTicker", "u": 106, "E": now_ms + 10, "T": now_ms + 10,
                "s": "BTCUSDT", "b": "100.6", "B": "1.5", "a": "101.0", "A": "6.0"
            }
        }),
        json!({
            "stream": "btcusdt@depth@0ms",
            "data": {
                "e": "depthUpdate", "E": now_ms + 15, "T": now_ms + 15, "s": "BTCUSDT",
                "U": 106, "u": 107, "pu": 105,
                "b": [["99.0", "999.0"]], "a": []
            }
        }),
        json!({
            "stream": "btcusdt@depth@100ms",
            "data": {
                "e": "depthUpdate", "E": now_ms + 100, "T": now_ms + 100, "s": "BTCUSDT",
                "U": 103, "u": 108, "pu": 102,
                "b": [["100.5", "0.0"], ["100.6", "1.5"], ["99.0", "10.0"]], "a": []
            }
        }),
    ];
    let ws_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut iter = frames.into_iter();
            if let Some(first) = iter.next() {
                let _ = ws.send(Message::Text(first.to_string().into())).await;
                // Wait for the recorder's REST snapshot fetch to complete before
                // sending fast-depth and BBO frames.
                depth_served.notified().await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            for frame in iter {
                let _ = ws.send(Message::Text(frame.to_string().into())).await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = ws.send(Message::Close(None)).await;
        });
        format!("ws://{addr}")
    });
    with_binance_vars(
        &runtime,
        "binance_usdm_arb",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &ws_url),
        Some("perp"),
        None,
        &[
            ("BINANCE_USDM_REST_URL", Some(&rest_url)),
            ("BINANCE_BOOK_STREAM", Some("diff")),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let files = segment_files(&root.join("market_data/binance/usdm/events/BTCUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let updates = crate::replay::replay_binance_archive_file(
                &files[0],
                &monte_core::InstrumentId::from("BINANCE.BTCUSDTP"),
            )
            .unwrap();
            // Verify no empty snapshot (gap) was emitted, @depth@0ms (100.5 -> 2.0)
            // arrived before @bookTicker (100.6), and gapped @depth@0ms (99.0 -> 999.0)
            // never reached replay.
            let mut book = crate::local_book::LocalBook::default();
            let mut saw_fast_depth_price = false;
            let mut saw_bbo_price = false;
            for update in updates {
                match &update.payload {
                    monte_engine::MarketDataUpdatePayload::Snapshot(
                        monte_engine::SnapshotUpdate::BookSnapshot(snap),
                    ) => {
                        assert!(
                            !snap.bids.is_empty(),
                            "@depth@0ms gap must not emit an empty unseed snapshot"
                        );
                        let bids: Vec<_> = snap
                            .bids
                            .iter()
                            .map(|l| Level {
                                price: l.price,
                                size: l.quantity(),
                            })
                            .collect();
                        let asks: Vec<_> = snap
                            .asks
                            .iter()
                            .map(|l| Level {
                                price: l.price,
                                size: l.quantity(),
                            })
                            .collect();
                        book.reset(&bids, &asks);
                    }
                    monte_engine::MarketDataUpdatePayload::Level(
                        monte_engine::LevelUpdate::MultiLevelBookUpdate(update),
                    ) => {
                        let changes: Vec<_> = update
                            .updates
                            .iter()
                            .map(|u| LevelChange {
                                side: u.side,
                                price: u.price,
                                size: u.qty_after,
                            })
                            .collect();
                        book.apply(&changes);
                        if book.best_bid() == Some(100.5) && book.size_at(Side::Buy, 100.5) == 2.0 {
                            assert!(!saw_bbo_price, "@depth@0ms should precede @bookTicker");
                            saw_fast_depth_price = true;
                        }
                        if book.best_bid() == Some(100.6) {
                            saw_bbo_price = true;
                        }
                        assert_ne!(
                            book.size_at(Side::Buy, 99.0),
                            999.0,
                            "gapped @depth@0ms update must be dropped"
                        );
                    }
                    _ => {}
                }
            }
            assert!(
                saw_fast_depth_price,
                "expected @depth@0ms fast diff 100.5 -> 2.0 to reach replay"
            );
            assert!(
                saw_bbo_price,
                "expected @bookTicker BBO 100.6 to reach replay"
            );
            assert_eq!(book.best_bid(), Some(100.6));
            assert_eq!(book.size_at(Side::Buy, 99.0), 10.0);
        },
    );
}

/// The fast and canonical streams split updates at different ids, so a fast
/// frame often starts before the canonical diff it follows. Only a frame that
/// starts after the last update held is a gap.
#[test]
fn a_fast_depth_frame_overlapping_the_canonical_diff_is_applied() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_binance_vars(
        &runtime,
        "binance_fast_depth_overlap",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        Some("perp"),
        None,
        &[("BINANCE_BOOK_STREAM", Some("diff"))],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap(),
            ));
            let mut app = CategoryApp::from_config(config, schema)
                .unwrap()
                .pop()
                .unwrap();
            // The first diff asks for a REST snapshot on this runtime.
            let _runtime = runtime.enter();
            let send = |app: &mut CategoryApp, stream: &str, ids: [i64; 3], size: &str| {
                let received = now_timestamp_ns().unwrap();
                let ms = received / 1_000_000;
                let [first, last, previous] = ids;
                let message = json!({"stream": format!("btcusdt@{stream}"), "data": {
                    "e": "depthUpdate", "E": ms, "T": ms, "s": "BTCUSDT",
                    "U": first, "u": last, "pu": previous, "b": [["100.5", size]], "a": []
                }});
                app.handle_text(&message.to_string(), received).unwrap();
            };
            send(&mut app, "depth@100ms", [100, 105, 99], "1");
            app.handle_depth_snapshot(SnapshotResult {
                symbol: "BTCUSDT".to_string(),
                snapshot: Ok(depth_snapshot::DepthSnapshot {
                    last_update_id: 100,
                    event_time_ms: None,
                    transaction_time_ms: None,
                    bids: vec![Level {
                        price: 100.0,
                        size: 5.0,
                    }],
                    asks: vec![Level {
                        price: 101.0,
                        size: 6.0,
                    }],
                }),
            })
            .unwrap();
            // Overlaps 103 to 105, then one that continues it.
            send(&mut app, "depth@0ms", [103, 108, 102], "2");
            send(&mut app, "depth@0ms", [109, 110, 108], "3");
            // 111 is missing, so this and the frame after it are dropped.
            send(&mut app, "depth@0ms", [112, 113, 111], "9");
            send(&mut app, "depth@0ms", [114, 115, 113], "9");
            app.close_writers().unwrap();
            let best_bid = replayed_best_bid(&root.join("market_data"), "BINANCE.BTCUSDTP");
            assert_eq!(best_bid, (100.5, 3.0));
        },
    );
}

/// `@bookTicker` often shows a fill before its trade arrives, so the trade must
/// not come off the book again.
#[test]
fn a_trade_the_book_ticker_already_showed_leaves_the_book_alone() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_binance(
        &runtime,
        "binance_ticker_before_trade",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        Some("perp"),
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap(),
            ));
            let mut app = CategoryApp::from_config(config, schema)
                .unwrap()
                .pop()
                .unwrap();
            let received = now_timestamp_ns().unwrap();
            let ms = received / 1_000_000;
            for (delay_ms, stream, data) in [
                (
                    0,
                    "depth20@100ms",
                    json!({
                        "e": "depthUpdate", "E": ms, "T": ms, "s": "BTCUSDT", "U": 10, "u": 11,
                        "pu": 9, "b": [["100", "5"], ["99", "4"]], "a": [["101", "6"]]
                    }),
                ),
                (
                    10,
                    "bookTicker",
                    json!({
                        "e": "bookTicker", "u": 12, "E": ms + 5, "T": ms + 5, "s": "BTCUSDT",
                        "b": "100", "B": "3", "a": "101", "A": "6"
                    }),
                ),
                (
                    11,
                    "trade",
                    json!({
                        "e": "trade", "E": ms + 5, "T": ms + 5, "s": "BTCUSDT", "t": 42,
                        "p": "100", "q": "2", "m": true, "X": "MARKET"
                    }),
                ),
            ] {
                let message = json!({"stream": format!("btcusdt@{stream}"), "data": data});
                app.handle_text(&message.to_string(), received + delay_ms * 1_000_000)
                    .unwrap();
            }
            app.close_writers().unwrap();
            let best_bid = replayed_best_bid(&root.join("market_data"), "BINANCE.BTCUSDTP");
            assert_eq!(best_bid, (100.0, 3.0));
        },
    );
}

#[test]
fn spot_sbe_binary_streams_authenticate_record_and_replay() {
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = chrono::Utc::now().timestamp_micros();
    let rest_snapshot = json!({
        "lastUpdateId": 500,
        "bids": [["100.0", "5.0"], ["99.0", "4.0"]],
        "asks": [["101.0", "6.0"]]
    });
    let depth_served = Arc::new(Notify::new());
    let depth_served_rest = depth_served.clone();
    let rest_url = runtime.block_on(serve_json(move |target, _| {
        if target.contains("/depth?") {
            depth_served_rest.notify_one();
            (200, rest_snapshot.clone())
        } else {
            exchange_info(target)
        }
    }));

    let bin_frames = vec![
        sbe::test_encode::encode_depth_diff(
            now_us,
            501,
            502,
            -2,
            -2,
            &[(10_000, 700)],
            &[],
            "BTCUSDT",
        ),
        sbe::test_encode::encode_best_bid_ask(
            now_us + 1_000,
            505,
            -2,
            -2,
            10_050,
            250,
            10_100,
            600,
            "BTCUSDT",
        ),
        sbe::test_encode::encode_trades(
            now_us + 2_000,
            now_us + 1_900,
            -2,
            -2,
            &[(77, 10_100, 125, false)],
            "BTCUSDT",
        ),
    ];

    let seen_key: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen_key_server = seen_key.clone();
    let ws_url = runtime.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_hdr_async(
                stream,
                move |req: &Request, resp: Response| {
                    if let Some(val) = req.headers().get("X-MBX-APIKEY") {
                        *seen_key_server.lock().unwrap() = val.to_str().ok().map(str::to_owned);
                    }
                    Ok(resp)
                },
            )
            .await
            .unwrap();
            let mut iter = bin_frames.into_iter();
            if let Some(first) = iter.next() {
                let _ = ws.send(Message::Binary(first.into())).await;
                depth_served.notified().await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            for frame in iter {
                let _ = ws.send(Message::Binary(frame.into())).await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = ws.send(Message::Close(None)).await;
        });
        format!("ws://{addr}")
    });

    with_binance_vars(
        &runtime,
        "binance_spot_sbe",
        &[("spot", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        Some("spot"),
        None,
        &[
            ("BINANCE_SPOT_REST_URL", Some(&rest_url)),
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_SBE_API_KEY", Some("ed25519-sbe-secret-key")),
            ("BINANCE_SPOT_SBE_WS_URL", Some(&ws_url)),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(
                seen_key.lock().unwrap().as_deref(),
                Some("ed25519-sbe-secret-key"),
                "Spot SBE handshake must send X-MBX-APIKEY"
            );
            let files = segment_files(&root.join("market_data/binance/spot/events/BTCUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let updates = crate::replay::replay_binance_archive_file(
                &files[0],
                &monte_core::InstrumentId::from("BINANCE.BTCUSDT"),
            )
            .unwrap();
            let mut book = crate::local_book::LocalBook::default();
            let mut saw_trade = false;
            for update in updates {
                match &update.payload {
                    monte_engine::MarketDataUpdatePayload::Snapshot(
                        monte_engine::SnapshotUpdate::BookSnapshot(snap),
                    ) => {
                        let bids: Vec<_> = snap
                            .bids
                            .iter()
                            .map(|l| Level {
                                price: l.price,
                                size: l.quantity(),
                            })
                            .collect();
                        let asks: Vec<_> = snap
                            .asks
                            .iter()
                            .map(|l| Level {
                                price: l.price,
                                size: l.quantity(),
                            })
                            .collect();
                        book.reset(&bids, &asks);
                    }
                    monte_engine::MarketDataUpdatePayload::Level(
                        monte_engine::LevelUpdate::MultiLevelBookUpdate(update),
                    ) => {
                        let changes: Vec<_> = update
                            .updates
                            .iter()
                            .map(|u| LevelChange {
                                side: u.side,
                                price: u.price,
                                size: u.qty_after,
                            })
                            .collect();
                        book.apply(&changes);
                    }
                    monte_engine::MarketDataUpdatePayload::PublicTrade(
                        monte_engine::PublicTradeUpdate::Binance(update),
                    ) => {
                        assert_eq!(update.trade_update.price, 101.0);
                        assert_eq!(update.trade_update.size, 1.25);
                        saw_trade = true;
                    }
                    _ => {}
                }
            }
            assert!(saw_trade, "expected SBE trade to archive and replay");
            assert_eq!(book.best_bid(), Some(100.5));
            assert_eq!(book.size_at(Side::Buy, 100.5), 2.5);
            assert_eq!(book.size_at(Side::Buy, 100.0), 7.0);
        },
    );
}

#[test]
fn live_and_replay_match_for_usdm_depth_and_trade_in_one_packet() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    with_binance_vars(
        &runtime,
        "binance_usdm_packet_parity",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        Some("perp"),
        None,
        &[("MARKET_DATA_NATS_URL", Some(&nats_url))],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap(),
            ));
            let mut app = CategoryApp::from_config(config, schema)
                .unwrap()
                .pop()
                .unwrap();
            // A single socket read carries a flat partial-depth snapshot and
            // a Binance trade with its own maker flag and venue timestamp.
            let received = now_timestamp_ns().unwrap();
            let ms = received / 1_000_000 - 5;
            let depth = json!({
                "stream": "btcusdt@depth20@100ms",
                "data": {"e":"depthUpdate","E":ms,"T":ms,"s":"BTCUSDT",
                         "U":10,"u":11,"pu":9,
                         "b":[["100","5"]],"a":[["101","6"]]}
            });
            let trade = json!({
                "stream": "btcusdt@trade",
                "data": {"e":"trade","E":ms+1,"T":ms+1,"s":"BTCUSDT",
                         "t":42,"p":"101","q":"2","m":false,"X":"MARKET"}
            });
            // The same buy order also filled an RPI order.
            let rpi = json!({
                "stream": "btcusdt@trade",
                "data": {"e":"trade","E":ms+1,"T":ms+1,"s":"BTCUSDT",
                         "t":43,"p":"100.5","q":"3","m":false,"X":"RPI"}
            });
            app.handle_text(&depth.to_string(), received).unwrap();
            app.handle_text(&trade.to_string(), received).unwrap();
            app.handle_text(&rpi.to_string(), received).unwrap();
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let instrument = monte_core::InstrumentId::from("BINANCE.BTCUSDTP");
            let live = crate::test_env::captured_envelopes(&payloads, instrument.as_str(), 1);
            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(&instrument, received as u64, received as u64 + 1)
                .unwrap();
            assert_eq!(packets.len(), 1);
            let updates = packets[0].updates();
            assert_eq!(updates.len(), 3);
            assert!(updates[0].as_book_snapshot().is_some());
            let monte_engine::MarketDataUpdatePayload::PublicTrade(rpi) = &updates[2].payload
            else {
                panic!("expected the RPI trade last");
            };
            assert!(rpi.is_rpi_trade() && !rpi.is_book_trade(), "{rpi:?}");
            assert_eq!(rpi.trade_update().side, Side::Buy);
            let monte_engine::MarketDataUpdatePayload::PublicTrade(
                monte_feed::PublicTradeUpdate::Binance(trade),
            ) = &updates[1].payload
            else {
                panic!("expected a Binance trade after the snapshot");
            };
            assert_eq!(trade.buyer_is_maker, Some(false));
            assert_eq!(trade.trade_update.size, 2.0);
            assert_eq!(
                updates[1].header.venue_timestamp_ns,
                Some((ms + 1) as u64 * 1_000_000)
            );
            // The equivalence check below holds live to the same updates.
            crate::test_env::assert_one_aggressor_order(&instrument, &packets, 2);
            let signals = crate::test_env::parity_signals(instrument.as_str());
            crate::test_env::assert_live_replay_equivalence(instrument, live, packets, &signals);
        },
    );
}
