use super::*;
use crate::level_events::Level;
use crate::test_env::with_env;
use monte_core::InstrumentId;
use std::collections::BTreeMap;
use std::fs;

/// A recorded Kraken session: a USDC/USD book snapshot, 30 seconds of its
/// updates with their checksums, and its trades.
const MESSAGES: &str = include_str!("../../../../tests/fixtures/kraken/messages.jsonl");
/// The same for BTC/USD and ETH/USD, whose books rest at the subscribed
/// depth so the recorder drops levels Kraken does not remove.
const DEEP_MESSAGES: &str =
    include_str!("../../../../tests/fixtures/kraken/messages_btc_eth.jsonl");
const PAIR: &str = "USDC/USD";

fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "kraken-{name}-{}-{}",
        std::process::id(),
        now_timestamp_ns().unwrap()
    ));
    let _ = fs::remove_dir_all(&root);
    root
}

fn market(pair: &str, symbol: &str, price_precision: u32) -> MarketConfig {
    let (base, quote) = pair.split_once('/').unwrap();
    MarketConfig::new(monte_venues::kraken::MarketDefinition {
        schema_version: 1,
        instrument: format!("KRAKEN.{symbol}"),
        pair: pair.to_string(),
        kind: "spot".to_string(),
        base: base.to_string(),
        quote: quote.to_string(),
        price_precision,
        qty_precision: 8,
        min_base_amount: None,
        min_quote_amount: None,
        tick_size: None,
        maker_protection_millis: None,
    })
    .unwrap()
}

fn test_app(root: &std::path::Path) -> App {
    test_app_for(root, vec![market(PAIR, "USDCUSD", 4)])
}

fn test_app_for(root: &std::path::Path, markets: Vec<MarketConfig>) -> App {
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/kraken_market_event.avsc")).unwrap(),
    ));
    let futures = markets[0].futures;
    let config = Config {
        futures,
        ws_url: "ws://127.0.0.1:1".to_string(),
        data_dir: root.join("kraken"),
        run_seconds: None,
        segment_duration: crate::test_env::ONE_SEGMENT,
        avro_codec: AvroCodecChoice::Null,
        book_depth: 1000,
        markets,
    };
    App::new(config, schema).unwrap()
}

/// No spool and no live stream, so the test writes only its own archive.
fn quiet_env(body: impl FnOnce()) {
    with_env(
        &[
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("MARKET_DATA_NATS_URL", None),
            ("NATS_URL", None),
            ("NATS_ADDR", None),
        ],
        body,
    );
}

/// What replay builds from the archive is the book the recorder verified
/// against every one of Kraken's checksums, and the trades on the side of
/// their aggressor.
#[test]
fn the_archive_replays_to_the_book_the_recorder_verified() {
    let root = temp_root("archive");
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let vars = [
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
    ];
    with_env(&vars, || {
        let mut app = test_app(&root);
        for line in MESSAGES.lines() {
            app.handle_text(line, now_timestamp_ns().unwrap()).unwrap();
        }
        assert!(app.resubscribe.is_empty(), "every checksum matched");
        let market = &app.markets[PAIR];
        assert!(market.state.synced());
        let (bids, asks) = market.book.image();
        let envelopes = market.live.sequences_taken() as usize;
        app.close_writers().unwrap();

        let replayed = replay_archive(&root, "KRAKEN.USDCUSD", 10_000.0);
        assert_eq!(replayed.packets, envelopes, "one packet per live envelope");
        assert_eq!(replayed.bids, bids);
        assert_eq!(replayed.asks, asks);
        assert_eq!(
            replayed.trades.len(),
            MESSAGES.matches("\"trade_id\"").count()
        );
        // `{"side":"buy","price":0.9997,"qty":222.65616526,...}`: a buyer
        // took the ask.
        assert_eq!(replayed.trades[0], (Side::Buy, 0.9997, 222.65616526));
        crate::test_env::assert_live_matches_archive(&payloads, &root, "KRAKEN.USDCUSD");
    });
    let _ = fs::remove_dir_all(&root);
}

/// The same round trip on the books that rest at the subscribed depth. Most
/// of their messages bring a level into the top 1000 without naming the one
/// it displaced, so the recorder removes that one itself; replay rebuilds
/// the recorder's book only if those removals are archived with the rest.
#[test]
fn the_archive_replays_to_the_deep_books_the_recorder_verified() {
    let root = temp_root("deep-archive");
    quiet_env(|| {
        let mut app = test_app_for(
            &root,
            vec![
                market("BTC/USD", "BTCUSD", 1),
                market("ETH/USD", "ETHUSD", 2),
            ],
        );
        for line in DEEP_MESSAGES.lines() {
            app.handle_text(line, now_timestamp_ns().unwrap()).unwrap();
        }
        assert!(app.resubscribe.is_empty(), "every checksum matched");
        let recorded = ["BTC/USD", "ETH/USD"].map(|pair| (pair, app.markets[pair].book.image()));
        app.close_writers().unwrap();

        let mut trades = 0;
        for ((pair, (bids, asks)), (instrument, scale)) in recorded
            .into_iter()
            .zip([("KRAKEN.BTCUSD", 10.0), ("KRAKEN.ETHUSD", 100.0)])
        {
            // Kraken serves at most 1000 levels a side and both pairs fill it.
            assert_eq!((bids.len(), asks.len()), (1000, 1000), "{pair}");
            let replayed = replay_archive(&root, instrument, scale);
            assert_eq!(replayed.bids, bids, "{pair} bids");
            assert_eq!(replayed.asks, asks, "{pair} asks");
            trades += replayed.trades.len();
        }
        // Every trade of the window, which ETH/USD had none of in its ten
        // seconds, so they are all BTC/USD's.
        assert_eq!(trades, DEEP_MESSAGES.matches("\"trade_id\"").count());
    });
    let _ = fs::remove_dir_all(&root);
}

/// Prices as integer ticks, to key a map.
fn key(price: f64, scale: f64) -> i64 {
    (price * scale).round() as i64
}

fn levels(side: &BTreeMap<i64, f64>, bids: bool, scale: f64) -> Vec<Level> {
    let level = |(price, size): (&i64, &f64)| Level {
        price: *price as f64 / scale,
        size: *size,
    };
    if bids {
        side.iter().rev().map(level).collect()
    } else {
        side.iter().map(level).collect()
    }
}

/// The book and trades replay builds from an archived instrument, with
/// prices keyed as integer ticks at `scale`.
struct Replayed {
    bids: Vec<Level>,
    asks: Vec<Level>,
    trades: Vec<(Side, f64, f64)>,
    packets: usize,
}

fn replay_archive(root: &std::path::Path, instrument: &str, scale: f64) -> Replayed {
    let now = now_timestamp_ns().unwrap();
    let packets = crate::replay::load_kraken_test_packets(
        root,
        &InstrumentId::from(instrument),
        (now - 3_600_000_000_000) as u64,
        (now + 60_000_000_000) as u64,
    )
    .unwrap();
    let mut bids = BTreeMap::new();
    let mut asks = BTreeMap::new();
    let mut trades = Vec::new();
    for update in packets.iter().flat_map(|packet| packet.updates()) {
        if let Some(snapshot) = update.as_book_snapshot() {
            bids.clear();
            asks.clear();
            for level in &snapshot.bids {
                bids.insert(key(level.price, scale), level.quantity());
            }
            for level in &snapshot.asks {
                asks.insert(key(level.price, scale), level.quantity());
            }
        } else if let Some(changes) = update.as_multi_level_book_update() {
            for change in &changes.updates {
                let side = match change.side {
                    Side::Buy => &mut bids,
                    Side::Sell => &mut asks,
                };
                if change.qty_after == 0.0 {
                    side.remove(&key(change.price, scale));
                } else {
                    side.insert(key(change.price, scale), change.qty_after);
                }
            }
        } else if let Some(trade) = update.as_trade_update() {
            trades.push((trade.side, trade.price, trade.size));
        }
    }
    Replayed {
        bids: levels(&bids, true, scale),
        asks: levels(&asks, false, scale),
        trades,
        packets: packets.len(),
    }
}

/// A non-crossed update is published optimistically before BTreeMap mutation
/// and CRC32 verification; when its checksum fails, the recorder immediately
/// emits an empty-snapshot unseed marker (live and archived), drops subsequent
/// updates until the resubscribe snapshot arrives, and exits after 3
/// consecutive mismatches.
#[test]
fn a_checksum_mismatch_drops_the_book_until_a_new_snapshot() {
    let root = temp_root("mismatch");
    quiet_env(|| {
        let mut app = test_app(&root);
        let mut lines = MESSAGES
            .lines()
            .filter(|line| line.contains("\"channel\":\"book\""));
        let snapshot = lines.next().unwrap();
        assert!(snapshot.contains("\"type\":\"snapshot\""));
        let corrupted = corrupt(lines.next().unwrap());

        app.handle_text(snapshot, now_timestamp_ns().unwrap())
            .unwrap();
        assert_eq!(app.markets[PAIR].live.sequences_taken(), 1);

        // Non-crossed update publishes optimistically (seq 1), fails CRC32,
        // and immediately emits an empty-snapshot unseed marker (seq 2).
        app.handle_text(&corrupted, now_timestamp_ns().unwrap())
            .unwrap();
        assert_eq!(
            app.markets[PAIR].live.sequences_taken(),
            3,
            "optimistic diff + immediate unseed snapshot"
        );
        assert!(!app.markets[PAIR].state.synced());
        assert_eq!(app.resubscribe, vec![PAIR.to_string()]);

        app.handle_text(lines.next().unwrap(), now_timestamp_ns().unwrap())
            .unwrap();
        assert_eq!(
            app.markets[PAIR].live.sequences_taken(),
            3,
            "waiting for a snapshot"
        );
        app.write_due_images(i64::MAX).unwrap();
        assert_eq!(
            app.markets[PAIR].live.sequences_taken(),
            3,
            "no image of a lost book"
        );

        app.handle_text(snapshot, now_timestamp_ns().unwrap())
            .unwrap();
        assert!(app.markets[PAIR].state.synced());
        assert_eq!(app.markets[PAIR].live.sequences_taken(), 4);

        // A second mismatch straight after the snapshot is still recovered
        // from; a third, with no verified update between, ends the recorder.
        app.handle_text(&corrupted, now_timestamp_ns().unwrap())
            .unwrap();
        app.handle_text(snapshot, now_timestamp_ns().unwrap())
            .unwrap();
        let error = app
            .handle_text(&corrupted, now_timestamp_ns().unwrap())
            .unwrap_err();
        assert!(error.to_string().contains("3 times"), "{error:#}");
        app.flush_live().unwrap();
        app.close_writers().unwrap();

        // Replay sees the empty-snapshot unseed markers in the archive and
        // never sees the unverified corrupted diffs.
        let now = now_timestamp_ns().unwrap();
        let packets = crate::replay::load_kraken_test_packets(
            &root,
            &InstrumentId::from("KRAKEN.USDCUSD"),
            (now - 3_600_000_000_000) as u64,
            (now + 60_000_000_000) as u64,
        )
        .unwrap();
        let empty_snapshots = packets
            .iter()
            .flat_map(|packet| packet.updates())
            .filter_map(|update| update.as_book_snapshot())
            .filter(|snap| snap.bids.is_empty() && snap.asks.is_empty())
            .count();
        assert_eq!(
            empty_snapshots, 3,
            "each mismatch archives an empty-snapshot unseed marker"
        );
        let l2_updates = packets
            .iter()
            .flat_map(|packet| packet.updates())
            .filter(|update| update.as_multi_level_book_update().is_some())
            .count();
        assert_eq!(l2_updates, 0, "corrupted diffs are not archived");
    });
    let _ = fs::remove_dir_all(&root);
}

/// A crossed diff falls back to the verified path so crossed levels are never
/// published optimistically; if its checksum fails, only the empty-snapshot
/// unseed marker is emitted.
#[test]
fn a_crossed_diff_is_never_published_optimistically() {
    let root = temp_root("crossed-diff");
    quiet_env(|| {
        let mut app = test_app(&root);
        let snapshot = MESSAGES
            .lines()
            .find(|line| {
                line.contains("\"channel\":\"book\"") && line.contains("\"type\":\"snapshot\"")
            })
            .unwrap();
        app.handle_text(snapshot, now_timestamp_ns().unwrap())
            .unwrap();
        assert_eq!(app.markets[PAIR].live.sequences_taken(), 1);

        // Bid at 2.0000 crosses USDC/USD best ask (~1.0000), with a bogus checksum.
        let crossed = serde_json::json!({
            "channel": "book",
            "type": "update",
            "data": [{
                "symbol": PAIR,
                "bids": [{"price": 2.0000, "qty": 10.0}],
                "asks": [],
                "checksum": 0,
                "timestamp": "2026-11-11T05:30:01.000000Z"
            }]
        })
        .to_string();
        app.handle_text(&crossed, now_timestamp_ns().unwrap())
            .unwrap();
        // Only the empty-snapshot unseed marker (seq 1) was emitted — NOT the crossed diff.
        assert_eq!(
            app.markets[PAIR].live.sequences_taken(),
            2,
            "crossed diff must not be published optimistically; only unseed marker emitted"
        );
        assert!(!app.markets[PAIR].state.synced());
        assert_eq!(app.resubscribe, vec![PAIR.to_string()]);
        app.flush_live().unwrap();
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

/// A verified update clears the count, so mismatches far apart never end
/// the recorder.
#[test]
fn a_verified_update_clears_the_mismatch_count() {
    let root = temp_root("mismatch-reset");
    quiet_env(|| {
        let mut app = test_app(&root);
        let book = MESSAGES
            .lines()
            .filter(|line| line.contains("\"channel\":\"book\""))
            .collect::<Vec<_>>();
        let corrupted = corrupt(book[1]);
        app.handle_text(book[0], now_timestamp_ns().unwrap())
            .unwrap();
        for _ in 0..5 {
            app.handle_text(&corrupted, now_timestamp_ns().unwrap())
                .unwrap();
            app.handle_text(book[0], now_timestamp_ns().unwrap())
                .unwrap();
            app.handle_text(book[1], now_timestamp_ns().unwrap())
                .unwrap();
            assert_eq!(app.markets[PAIR].consecutive_mismatches, 0);
        }
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

/// An update with its checksum changed.
fn corrupt(update: &str) -> String {
    let checksum = update
        .split("\"checksum\":")
        .nth(1)
        .unwrap()
        .split(',')
        .next()
        .unwrap();
    update.replace(
        &format!("\"checksum\":{checksum}"),
        &format!("\"checksum\":{}", checksum.parse::<u32>().unwrap() ^ 1),
    )
}

/// Kraken's recent-trades snapshot is not archived: the trades in it were
/// archived when they printed, and a reconnect would write them twice.
#[test]
fn a_trade_snapshot_is_not_archived() {
    let root = temp_root("trade-snapshot");
    quiet_env(|| {
        let mut app = test_app(&root);
        let trade = MESSAGES
            .lines()
            .find(|line| line.contains("\"channel\":\"trade\""))
            .unwrap();
        app.handle_text(
            &trade.replace("\"type\":\"update\"", "\"type\":\"snapshot\""),
            now_timestamp_ns().unwrap(),
        )
        .unwrap();
        assert_eq!(app.markets[PAIR].live.sequences_taken(), 0);
        app.handle_text(trade, now_timestamp_ns().unwrap()).unwrap();
        assert_eq!(app.markets[PAIR].live.sequences_taken(), 1);
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_failed_request_ends_the_recorder() {
    let root = temp_root("failed-request");
    quiet_env(|| {
        let mut app = test_app(&root);
        let error = app
            .handle_text(
                r#"{"method":"subscribe","success":false,"error":"Currency pair not supported"}"#,
                now_timestamp_ns().unwrap(),
            )
            .unwrap_err();
        assert!(error.to_string().contains("request failed"), "{error:#}");
        app.close_writers().unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn recorded_events_match_the_schema() {
    let level = |price, size| Level { price, size };
    let payloads = [
        KrakenPayload::Snapshot {
            bids: vec![level(0.9996, 1.0)],
            asks: vec![level(0.9997, 2.0)],
        },
        KrakenPayload::L2Update {
            changes: vec![crate::level_events::LevelChange {
                side: Side::Sell,
                price: 0.9997,
                size: 0.0,
            }],
        },
        KrakenPayload::Trade {
            side: Side::Buy,
            price: 0.9997,
            size: 3.0,
            trade_id: "1".to_string(),
            extra: KrakenTradeExtra {
                ord_type: Some("market".to_string()),
            },
        },
        KrakenPayload::Trade {
            side: Side::Sell,
            price: 0.9996,
            size: 3.0,
            trade_id: "2".to_string(),
            extra: KrakenTradeExtra { ord_type: None },
        },
    ];
    let events = payloads.map(|payload| KrakenEvent {
        timestamp_ns: 1,
        received_timestamp_ns: 2,
        source_sequence: Some(3),
        pair: PAIR.to_string(),
        symbol: "USDCUSD".to_string(),
        payload,
    });
    crate::test_env::assert_event_schema(
        include_str!("../../schemas/kraken_market_event.avsc"),
        events,
        KrakenEvent::to_avro,
    );
}

/// An `AssetPairs` serving trimmed live answers for USDC/USD and DOGE/USD,
/// and Kraken's error for any other pair.
async fn fake_asset_pairs() -> String {
    crate::test_env::serve_json(|target, _| {
        let pair = |price: u32| {
            serde_json::json!({
                "altname": "x", "wsname": "x", "base": "x", "quote": "ZUSD", "lot": "unit",
                "pair_decimals": price, "lot_decimals": 8, "lot_multiplier": 1, "status": "online"
            })
        };
        (
            200,
            match target {
                "/0/public/AssetPairs?pair=USDC%2FUSD" => {
                    serde_json::json!({"error": [], "result": {"USDC/USD": pair(4)}})
                }
                "/0/public/AssetPairs?pair=DOGE%2FUSD" => {
                    serde_json::json!({"error": [], "result": {"DOGE/USD": pair(7)}})
                }
                _ => serde_json::json!({"error": ["EQuery:Unknown asset pair"]}),
            },
        )
    })
    .await
}

/// Run `body` over a scratch root, unregistered, with the fake `AssetPairs`
/// and `pairs` as the recorded instruments.
fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    pairs: &[&str],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(fake_asset_pairs());
    let entries: Vec<serde_json::Value> = pairs
        .iter()
        .map(|pair| serde_json::json!({"pair": pair}))
        .collect();
    let mut all_vars = vec![
        ("KRAKEN_REST_URL", Some(rest_url.as_str())),
        ("KRAKEN_WS_URL", None),
        ("KRAKEN_BOOK_DEPTH", None),
    ];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

fn run_against(name: &str, socket: &crate::test_env::VenueSocket) -> anyhow::Error {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut result = None;
    with_recorder_env(
        &runtime,
        name,
        &["USDC/USD"],
        &[("KRAKEN_WS_URL", Some(&socket.url))],
        |_| {
            result = Some(runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(20), run_from_env())
                    .await
                    .unwrap_or_else(|_| Err(anyhow!("recorder still running after 20s")))
            }));
        },
    );
    result
        .unwrap()
        .expect_err("the recorder ends with an error")
}

/// The host lists only the pair; the recorder takes its precisions from the
/// venue, names it by the checked-in rule, and writes the definition into
/// the segment. A pair no sidecar names replays by that name.
#[test]
fn a_recording_carries_the_definition_it_looked_up_and_replays_by_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let trade = serde_json::json!({
        "channel": "trade", "type": "update",
        "data": [{"symbol": "DOGE/USD", "side": "buy", "price": 0.1234567, "qty": 100.5,
                  "ord_type": "market", "trade_id": 7, "timestamp": now}]
    });
    // Two subscribes: book and trade.
    let socket = runtime.block_on(crate::test_env::scripted_socket(2, vec![trade]));
    with_recorder_env(
        &runtime,
        "kraken_definition",
        &["DOGE/USD"],
        &[("KRAKEN_WS_URL", Some(socket.url.as_str()))],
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
            let files =
                crate::test_env::segment_files(&root.join("market_data/kraken/events/DOGE-USD"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: monte_venues::kraken::MarketDefinition =
                crate::test_env::segment_definition(&files[0]);
            let rows = crate::test_env::segment_rows(&files[0]);
            assert_eq!(definition.instrument, "KRAKEN.DOGEUSD");
            assert_eq!(definition.pair, "DOGE/USD");
            assert_eq!(definition.price_precision, 7);
            assert_eq!(rows, 1, "the one trade");

            let packets =
                crate::test_env::replay_recent(&root.join("market_data"), "KRAKEN.DOGEUSD")
                    .unwrap();
            assert_eq!(packets.len(), 1, "the one trade");
            let error = crate::test_env::replay_recent(&root.join("market_data"), "KRAKEN.NOPEUSD")
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("no Kraken market recorded under"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_pair_the_venue_does_not_list_is_refused_at_startup() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "kraken_unlisted",
        &["USDC/USD", "XBT/USD"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(
                format!("{error:#}").contains("Kraken lists no pair XBT/USD"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn the_recorded_instruments_file_lists_pairs_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(
        &runtime,
        "kraken_twice",
        &["USDC/USD", "USDC/USD"],
        &[],
        |_| {
            let error = runtime.block_on(Config::from_env()).err().expect("refused");
            assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
        },
    );
    // An instrument ID is not a pair entry.
    with_recorder_env(&runtime, "kraken_ids", &["USDC/USD"], &[], |root| {
        crate::test_env::write_recorded_instruments(root, &["KRAKEN.USDCUSD"]);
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
        "kraken_reload",
        &["USDC/USD", "DOGE/USD"],
        &[],
        |_| {
            let (config, _) = crate::test_env::startup_and_reload(
                || runtime.block_on(Config::from_env()),
                |config| &config.data_dir,
            );
            let symbols: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.symbol.as_str())
                .collect();
            assert_eq!(symbols, ["USDCUSD", "DOGEUSD"]);
        },
    );
}

#[test]
fn a_close_frame_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Closed after the book and trade subscribes.
    let socket = runtime.block_on(crate::test_env::scripted_socket(2, Vec::new()));
    let error = run_against("kraken_close", &socket);
    assert!(
        error
            .to_string()
            .contains("Kraken websocket closed by the venue"),
        "{error:#}"
    );
}

/// A connection that stops sending, without closing, ends the recorder too:
/// Kraken's heartbeats mean silence is never a quiet market.
#[test]
fn a_silent_connection_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(crate::test_env::silent_socket());
    let error = run_against("kraken_silent", &socket);
    assert!(error.to_string().contains("sent nothing"), "{error:#}");
}

#[test]
fn default_book_depth_is_500() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "kraken_default_depth", &["USDC/USD"], &[], |_| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        assert_eq!(config.book_depth, 500);
    });
}

#[test]
fn kraken_futures_socket_close_finalizes_a_replayable_segment() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(crate::test_env::serve_json(|target, _| {
        assert_eq!(target, "/instruments");
        (
            200,
            json!({"instruments":[{
                "symbol":"PF_XBTUSD","type":"flexible_futures","tickSize":1,
                "contractSize":1,"tradeable":true,"suspended":false,"isExpired":false,
                "base":"BTC","quote":"USD","contractValueTradePrecision":4
            }]}),
        )
    }));
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let trade = json!({"channel":"trade","type":"update","data":[{
        "symbol":"PF_XBTUSD","side":"buy","price":46705,"qty":0.0467,
        "ord_type":"limit","trade_id":118133020,"timestamp":now
    }]});
    let socket = runtime.block_on(crate::test_env::scripted_socket(2, vec![trade]));
    with_recorder_env(
        &runtime,
        "futures",
        &["PF_XBTUSD"],
        &[
            ("KRAKEN_FUTURES_WS_URL", Some(socket.url.as_str())),
            ("KRAKEN_FUTURES_REST_URL", Some(&rest)),
        ],
        |root| {
            let err = runtime.block_on(run_futures_from_env()).unwrap_err();
            assert!(err.to_string().contains("closed by the venue"), "{err:#}");
            let data = root.join("market_data");
            let files = crate::test_env::segment_files(&data.join("kraken/events/PF_XBTUSD"));
            assert_eq!(files.len(), 1);
            let definition: monte_venues::kraken::MarketDefinition =
                crate::test_env::segment_definition(&files[0]);
            assert_eq!(definition.instrument, "KRAKEN.BTCUSDP");
            assert_eq!(definition.qty_precision, 4);
            let recent = crate::test_env::replay_recent(&data, &definition.instrument).unwrap();
            assert_eq!(recent.len(), 1);
            let updates = recent[0].updates();
            assert_eq!(updates.len(), 2);
            let marker = updates[0].as_book_snapshot().unwrap();
            assert!(marker.bids.is_empty() && marker.asks.is_empty());
            assert_eq!(updates[1].header.source_sequence, Some(118133020));
        },
    );
}

fn futures_product(pair: &str, instrument: &str) -> MarketConfig {
    MarketConfig::new(monte_venues::kraken::MarketDefinition {
        schema_version: 1,
        instrument: instrument.into(),
        pair: pair.into(),
        kind: "perp".into(),
        base: "USDC".into(),
        quote: "USD".into(),
        price_precision: 4,
        qty_precision: 8,
        min_base_amount: None,
        min_quote_amount: None,
        tick_size: None,
        maker_protection_millis: None,
    })
    .unwrap()
}

#[test]
fn kraken_futures_last_level_deleted_reseeds_on_the_first_returning_delta() {
    let root = temp_root("futures-empty");
    quiet_env(|| {
        let pair = "PF_USDCUSD";
        let mut app = test_app_for(&root, vec![futures_product(pair, "KRAKEN.USDCUSDP")]);
        let now = now_timestamp_ns().unwrap();
        for (i, kind, qty, expected) in [
            (0, "snapshot", 1, BookState::Verified),
            (1, "update", 0, BookState::Empty),
            (2, "update", 1, BookState::Verified),
        ] {
            let checksum = if qty == 0 { 0 } else { crc32fast::hash(b"11") };
            let frame = json!({"channel":"book","type":kind,"data":[{"symbol":pair,
                "timestamp":"2026-12-20T02:47:37.208666294Z",
                "bids":[{"price":1,"qty":qty}],"asks":[],"checksum":checksum}]});
            app.handle_text(&frame.to_string(), now + i).unwrap();
            assert!(app.markets[pair].state == expected);
        }
        app.close_writers().unwrap();
    });
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn kraken_futures_verifies_before_publishing_and_batches_one_read() {
    let root = temp_root("futures-batch");
    quiet_env(|| {
        // Reuse the captured book digits and checksums with a linear product ID.
        let pair = "PF_USDCUSD";
        let instrument = "KRAKEN.USDCUSDP";
        let product = futures_product(pair, instrument);
        let mut app = test_app_for(&root, vec![product]);
        let requested = Instant::now() - SILENCE_LIMIT - Duration::from_millis(1);
        app.markets.get_mut(pair).unwrap().trade_requested = Some(requested);
        assert!(app.markets[pair].check_subscription(pair).is_err());
        app.handle_text(&json!({"method":"subscribe","success":true,"result":{"symbol":pair,"channel":"trade"}}).to_string(), 1).unwrap();
        app.markets[pair].check_subscription(pair).unwrap();
        app.markets.get_mut(pair).unwrap().book_requested = Some(requested);
        assert!(app.markets[pair].check_subscription(pair).is_err());
        let mut frames = MESSAGES
            .lines()
            .filter(|s| s.contains("\"channel\":\"book\""))
            .map(|s| s.replace(PAIR, pair));
        let now = now_timestamp_ns().unwrap();
        app.handle_text(&frames.next().unwrap(), now).unwrap();
        app.markets[pair].check_subscription(pair).unwrap();
        app.flush_live().unwrap();
        for _ in 0..3 {
            app.handle_text(&frames.next().unwrap(), now + 1).unwrap();
        }
        // One socket read can include several engine timestamps.
        let trades = json!({"channel":"trade","type":"update","data":[
            {"symbol":pair,"trade_id":118134940,"price":1,"qty":0.3217,"side":"sell","timestamp":"2026-12-20T02:47:37.208666294Z"},
            {"symbol":pair,"trade_id":118134941,"price":1,"qty":0.008,"side":"sell","timestamp":"2026-12-20T02:47:37.209161977Z"}
        ]});
        app.handle_text(&trades.to_string(), now + 1).unwrap();
        let batch = &app.markets[pair].live;
        let (event, received) = batch.pending_timestamps().unwrap();
        let meta = crate::live_publish::LiveEnvelopeMeta::new(
            "KRAKEN", "USDCUSDP", 1, "test", event, received,
        );
        let wire =
            crate::live_publish::encode_envelope(meta, batch.pending_updates().unwrap().to_vec());
        let decoded = crate::live_consume::parse_market_data_envelope(&wire)
            .unwrap()
            .unwrap()
            .packet
            .unwrap();
        app.flush_live().unwrap();
        assert!(app.markets[pair].state.synced());
        assert_eq!(app.markets[pair].live.sequences_taken(), 2);
        app.handle_text(&corrupt(&frames.next().unwrap()), now + 2)
            .unwrap();
        app.flush_live().unwrap();
        assert!(!app.markets[pair].state.synced());
        assert_eq!(app.markets[pair].live.sequences_taken(), 3);
        app.close_writers().unwrap();
        let packets = crate::replay::load_kraken_test_packets(
            &root,
            &InstrumentId::from(instrument),
            (now - 1) as u64,
            (now + 3) as u64,
        )
        .unwrap();
        let live = decoded.updates();
        let archived = packets[1].updates();
        assert_eq!(live.len(), 5);
        assert_ne!(
            live[3].header.venue_timestamp_ns,
            live[4].header.venue_timestamp_ns
        );
        assert_eq!(live, archived);
        assert_eq!(live[3].header.source_sequence, Some(118134940));
        assert_eq!(live[4].header.source_sequence, Some(118134941));
        assert_eq!(packets[2].updates()[0].header.venue_timestamp_ns, None);
        let replay = replay_archive(&root, instrument, 10_000.);
        assert_eq!(replay.packets, 3);
        assert!(replay.bids.is_empty() && replay.asks.is_empty());
    });
    let _ = fs::remove_dir_all(&root);
}

/// Spot and futures share this recorder, so each event must say which it is.
#[tokio::test]
async fn events_name_the_recorder_they_came_from() {
    let root = temp_root("event-venue");
    let _env = crate::test_env::env_guard(&[
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
        ("MARKET_DATA_NATS_URL", None),
        ("NATS_URL", None),
        ("NATS_ADDR", None),
    ]);
    for (venue, pair, first, added) in [
        (
            "kraken",
            PAIR,
            market(PAIR, "USDCUSD", 4),
            market("BTC/USD", "BTCUSD", 1),
        ),
        (
            "kraken_futures",
            "PF_USDCUSD",
            futures_product("PF_USDCUSD", "KRAKEN.USDCUSDP"),
            futures_product("PF_XBTUSD", "KRAKEN.BTCUSDP"),
        ),
    ] {
        let mut app = test_app_for(&root.join(venue), vec![first]);
        let config = |ws_url: &str, markets| Config {
            futures: app.futures,
            ws_url: ws_url.to_string(),
            data_dir: app.data_dir.clone(),
            run_seconds: None,
            segment_duration: crate::test_env::ONE_SEGMENT,
            avro_codec: AvroCodecChoice::Null,
            book_depth: app.book_depth,
            markets,
        };
        let adds = config(&app.ws_url, vec![added]);
        let moves = config("ws://127.0.0.1:2", Vec::new());
        let mut ws = futures_util::sink::drain().sink_map_err(|never| match never {});
        let recording = crate::events::recording::Recording::start();
        app.refresh_config(&mut ws, adds).await.unwrap();
        app.refresh_config(&mut ws, moves).await.unwrap();
        let mut books = MESSAGES
            .lines()
            .filter(|line| line.contains("\"channel\":\"book\""))
            .map(|line| line.replace(PAIR, pair));
        let now = now_timestamp_ns().unwrap();
        app.handle_text(&books.next().unwrap(), now).unwrap();
        app.handle_text(&corrupt(&books.next().unwrap()), now + 1)
            .unwrap();
        let events = recording.take();
        let logged: Vec<_> = events
            .iter()
            .map(|event| (&*event["event"], &*event["venue"]))
            .collect();
        assert_eq!(
            logged,
            [
                ("market_data.market.added", venue),
                ("market_data.config.restart_required", venue),
                ("market_data.book.lost", venue),
            ]
        );
        app.close_writers().unwrap();
    }
    let _ = fs::remove_dir_all(&root);
}
