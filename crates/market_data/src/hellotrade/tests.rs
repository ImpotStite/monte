use super::event::{Direction, Payload};
use super::*;
fn book(bids: Value, asks: Value) -> Value {
    json!({"type":"marketData","channel":"orderbook","data":{"symbol":"BTC","timeStamp":10,"bids":bids,"asks":asks}})
}
fn trade(q: &str) -> Value {
    json!({"type":"marketData","channel":"trades","data":{"symbol":"BTC","price":"101","quantity":q,"timestamp":11}})
}
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/hellotrade/messages.jsonl"
);
/// Every market recorded before the recorder resolved its own, resolved from
/// the instrument listing the recorded session opened with.
pub(super) fn fixture_markets() -> Vec<RecordedMarket> {
    let raw_symbols: Vec<String> = [
        "BTC", "ETH", "SOL", "QQQ", "SPY", "NVDA", "TSLA", "EWY", "AMZN", "XAU", "XAG",
    ]
    .map(String::from)
    .to_vec();
    let listing = recorded_listing(std::ffi::OsStr::new(FIXTURE)).unwrap();
    market::resolve(&raw_symbols, &listing)
        .unwrap()
        .iter()
        .map(|definition| RecordedMarket::new(definition).unwrap())
        .collect()
}
fn parse(state: &mut MarketState, m: Value) -> event::Event {
    state.parse(&m, 20_000_000, 0, "test").unwrap()
}
#[test]
fn snapshot_boundaries_corrections_and_side_inference() {
    let mut s = MarketState::default();
    parse(
        &mut s,
        book(
            json!([{"price":"99","quantity":"2"}]),
            json!([{"price":"101","quantity":"3"}]),
        ),
    );
    assert!(
        parse(&mut s, trade("1"))
            .updates("HELLOTRADE.BTCUSDCP")
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        parse(&mut s, trade("0")).payload,
        Payload::SnapshotEnd
    ));
    let event = parse(&mut s, trade("1"));
    assert!(matches!(
        event.payload,
        Payload::Trade {
            side: Some(Direction::Buy),
            snapshot: false,
            ..
        }
    ));
    assert_eq!(event.updates("HELLOTRADE.BTCUSDCP").unwrap().len(), 1);
    let correction = parse(&mut s, trade("-1"));
    assert!(matches!(correction.payload, Payload::Correction { .. }));
    assert!(
        correction
            .updates("HELLOTRADE.BTCUSDCP")
            .unwrap_err()
            .to_string()
            .contains("cancellation")
    );
    // A new session must suppress the recent-trades snapshot again.
    assert!(
        parse(&mut MarketState::default(), trade("1"))
            .updates("HELLOTRADE.BTCUSDCP")
            .unwrap()
            .is_empty()
    );
}
#[test]
fn book_levels_keep_the_venues_order_count() {
    let event = parse(
        &mut MarketState::default(),
        book(
            json!([
                {"price":"99","quantity":"2","numberOfOrders":"7"},
                // Wider than a level's count holds: unknown, not a failed book.
                {"price":"98","quantity":"1","numberOfOrders":"4294967296"},
            ]),
            json!([{"price":"101","quantity":"3"}]),
        ),
    );
    let updates = event.updates("HELLOTRADE.BTCUSDCP").unwrap();
    let snapshot = updates[0].as_book_snapshot().unwrap();
    assert_eq!(snapshot.bids[0].order_count, Some(7));
    assert_eq!(snapshot.bids[1].order_count, None);
    assert_eq!(snapshot.asks[0].order_count, None);
}
#[test]
fn empty_or_crossed_books_do_not_seed_a_false_side() {
    let mut s = MarketState::default();
    parse(&mut s, trade("0"));
    parse(&mut s, book(json!([]), json!([])));
    assert!(matches!(
        parse(&mut s, trade("1")).payload,
        Payload::Trade { side: None, .. }
    ));
    parse(
        &mut s,
        book(
            json!([{"price":"102","quantity":"1"}]),
            json!([{"price":"101","quantity":"1"}]),
        ),
    );
    assert!(matches!(
        parse(&mut s, trade("1")).payload,
        Payload::Trade { side: None, .. }
    ));
}
#[test]
fn malformed_numbers_and_ordering_are_rejected() {
    let mut s = MarketState::default();
    assert!(s.parse(&trade("NaN"), 1, 0, "test").is_err());
    let unsorted = book(
        json!([{"price":"99","quantity":"1"},{"price":"100","quantity":"1"}]),
        json!([]),
    );
    assert!(s.parse(&unsorted, 1, 0, "test").is_err());
}
#[test]
fn fixture_parses_without_losing_live_trade_multiplicity() {
    let rows = include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl");
    let mut states: HashMap<String, MarketState> = HashMap::new();
    let mut books = 0;
    let mut live = 0;
    for row in rows.lines() {
        let row: Value = serde_json::from_str(row).unwrap();
        let message = &row["message"];
        if message["type"] != "marketData" {
            continue;
        }
        let Some(symbol) = message["data"]["symbol"].as_str() else {
            continue;
        };
        let event = states
            .entry(symbol.into())
            .or_default()
            .parse(
                message,
                row["received_ns"].as_str().unwrap().parse().unwrap(),
                0,
                "fixture",
            )
            .unwrap();
        if matches!(event.payload, Payload::Book { .. }) {
            books += 1;
        }
        if matches!(
            event.payload,
            Payload::Trade {
                snapshot: false,
                ..
            }
        ) {
            live += 1;
        }
    }
    assert!(books >= 200);
    assert!(live > 0);
    let mut state = MarketState::default();
    parse(&mut state, trade("0"));
    for _ in 0..2 {
        assert!(matches!(
            parse(&mut state, trade("1")).payload,
            Payload::Trade {
                snapshot: false,
                ..
            }
        ));
    }
}
#[test]
fn archive_rotation_has_book_checkpoint_and_replay_matches() {
    use crate::replay::hellotrade::HelloTradeHistoricalSource;
    use monte_core::InstrumentId;
    let root = env::temp_dir().join(format!(
        "hellotrade-test-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let mut recording =
        Recording::new(&fixture_markets(), root.clone(), 1, true, 1_100_000_000).unwrap();
    recording
        .on_message(
            book(
                json!([{"price":"99","quantity":"2"}]),
                json!([{"price":"101","quantity":"3"}]),
            ),
            1_100_000_000,
        )
        .unwrap();
    recording.on_message(trade("0"), 1_200_000_000).unwrap();
    recording.on_message(trade("1"), 2_100_000_000).unwrap();
    recording.close().unwrap();
    let source = HelloTradeHistoricalSource;
    let packets = source
        .load_packets(
            &root,
            &InstrumentId::from("HELLOTRADE.BTCUSDCP"),
            2_000_000_000,
            2_200_000_000,
            false,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();
    assert_eq!(
        packets.len(),
        2,
        "book checkpoint must precede the live trade"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn typed_avro_round_trips_every_payload_without_json_fields() {
    use apache_avro::Writer;
    let schema =
        Schema::parse_str(include_str!("../../schemas/hellotrade_market_event.avsc")).unwrap();
    let mut state = MarketState::default();
    let fixture: Value = serde_json::from_str(
        include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl")
            .lines()
            .find(|l| l.contains("activityStatus"))
            .unwrap(),
    )
    .unwrap();
    let messages = vec![
        book(
            json!([{"price":"99","quantity":"2","numberOfOrders":"7"}]),
            json!([{"price":"101","quantity":"3","numberOfOrders":"8"}]),
        ),
        trade("1"),
        trade("0"),
        trade("1"),
        trade("-1"),
        fixture["message"].clone(),
    ];
    let events = messages
        .into_iter()
        .map(|m| parse(&mut state, m))
        .collect::<Vec<_>>();
    let mut writer = Writer::new(&schema, Vec::new());
    for event in &events {
        let value = event.to_avro();
        if let apache_avro::types::Value::Record(fields) = &value {
            assert!(
                !fields
                    .iter()
                    .any(|(name, _)| name.to_lowercase().contains("json"))
            );
            assert!(matches!(
                fields.last().unwrap().1,
                apache_avro::types::Value::Union(..)
            ));
        }
        writer.append(value).unwrap();
    }
    let bytes = writer.into_inner().unwrap();
    let path =
        std::env::temp_dir().join(format!("hellotrade-roundtrip-{}.avro", std::process::id()));
    std::fs::write(&path, bytes).unwrap();
    let decoded = crate::avro_decode::read_all::<avro::ArchivedEvent>(&path)
        .unwrap()
        .into_iter()
        .map(|row| event::Event::try_from(row).unwrap())
        .collect::<Vec<_>>();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(events, decoded);
    if let Payload::Book { bids, .. } = &decoded[0].payload {
        assert_eq!(bids[0].number_of_orders, Some(7));
    } else {
        panic!("book expected");
    }
}

#[test]
fn replay_cancellations_respect_interval_and_preserve_book_seed() {
    use crate::replay::hellotrade::HelloTradeHistoricalSource;
    use monte_core::InstrumentId;
    let root = env::temp_dir().join(format!(
        "hellotrade-cancellations-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let mut recording =
        Recording::new(&fixture_markets(), root.clone(), 900, true, 1_000_000_000).unwrap();
    recording.on_message(trade("-1"), 1_000_000_000).unwrap();
    recording
        .on_message(
            book(
                json!([{"price":"99","quantity":"2"}]),
                json!([{"price":"101","quantity":"3"}]),
            ),
            2_000_000_000,
        )
        .unwrap();
    recording.on_message(trade("0"), 2_100_000_000).unwrap();
    recording.on_message(trade("-1"), 3_000_000_000).unwrap();
    recording.on_message(trade("1"), 4_000_000_000).unwrap();
    // A correction in the same packet must not remove the positive print.
    recording.on_message(trade("-1"), 4_000_000_000).unwrap();
    recording.on_message(trade("-1"), 5_000_000_000).unwrap();
    recording.close().unwrap();
    let source = HelloTradeHistoricalSource;
    for (start, end, timestamps) in [
        (1_000_000_000, 2_000_000_000, vec![]),
        (3_000_000_000, 4_000_000_000, vec![3_000_000_000]),
        (
            3_000_000_000,
            5_000_000_000,
            vec![3_000_000_000, 4_000_000_000],
        ),
        (5_000_000_000, 6_000_000_000, vec![5_000_000_000]),
    ] {
        let packets = source
            .load_packets(
                &root,
                &InstrumentId::from("HELLOTRADE.BTCUSDCP"),
                start,
                end,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(
            packets.iter().map(|p| p.timestamp()).collect::<Vec<_>>(),
            timestamps
        );
        assert!(packets.iter().all(|p| p.updates().len() == 1));
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn live_stream_subject_matches_the_strategy_subscription() {
    use crate::live_consume::market_data_subject_for_instrument;
    use monte_core::InstrumentId;
    let root = env::temp_dir().join(format!(
        "hellotrade-subject-test-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let recording = Recording::new(&fixture_markets(), root.clone(), 900, true, now_ns()).unwrap();
    let published = recording.markets["BTC"].live.subject();
    assert_eq!(published, "md.hellotrade.btcusdcp.default");
    assert_eq!(
        published,
        market_data_subject_for_instrument(&InstrumentId::from("HELLOTRADE.BTCUSDCP"), "default")
    );
    let _ = std::fs::remove_dir_all(root);
}

/// A recorded session that lists BTC and DOGE, then books and trades DOGE.
fn doge_session(dir: &std::path::Path) -> String {
    let listing: Vec<Value> = include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["message"].clone())
        .filter(|message| message["channel"] == "instruments" && message["type"] == "marketData")
        .filter(|message| {
            message["data"]["symbol"] == "BTC" || message["data"]["lastMessage"] == "Y"
        })
        .collect();
    let mut doge = listing[0].clone();
    doge["data"]["symbol"] = json!("DOGE");
    doge["data"]["id"] = json!(99);
    let now = now_ns();
    let mut book = book(
        json!([{"price":"0.123","quantity":"100"}]),
        json!([{"price":"0.124","quantity":"50"}]),
    );
    book["data"]["symbol"] = json!("DOGE");
    let mut trade = trade("10");
    trade["data"]["symbol"] = json!("DOGE");
    let messages = [listing[0].clone(), doge, listing[1].clone(), book, trade];
    let lines: String = messages
        .iter()
        .enumerate()
        .map(|(index, message)| {
            json!({"received_ns": (now + index as i64).to_string(), "message": message}).to_string()
                + "\n"
        })
        .collect();
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("session.jsonl");
    std::fs::write(&path, lines).unwrap();
    path.to_string_lossy().into_owned()
}

/// Run the recorder over a recorded session with `raw_symbols` as the
/// recorded instruments, in a scratch root. Returns the root and the result.
fn record_session(
    name: &str,
    raw_symbols: &[&str],
    session: impl FnOnce(&std::path::Path) -> String,
) -> (PathBuf, Result<()>) {
    let root = env::temp_dir().join(format!("{name}-{}-{}", std::process::id(), now_ns()));
    let input = session(&root);
    let entries: Vec<Value> = raw_symbols
        .iter()
        .map(|raw| json!({"native_id": raw}))
        .collect();
    let instruments = crate::test_env::write_recorded_instruments(&root, &entries);
    let market_data = root.join("market_data").to_string_lossy().into_owned();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut result = None;
    crate::test_env::with_env(
        &[
            ("HELLOTRADE_INPUT_JSONL", Some(input.as_str())),
            ("MARKET_DATA_ROOT", Some(market_data.as_str())),
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            (
                crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV,
                Some(instruments.as_str()),
            ),
            ("AVRO_CODEC", Some("null")),
            ("SEGMENT_SECONDS", Some("86400")),
            ("HELLOTRADE_LEVELS", None),
            ("HELLOTRADE_ORDERBOOK_INTERVAL_MS", None),
        ],
        || result = Some(runtime.block_on(run_from_env())),
    );
    (root, result.unwrap())
}

/// The host lists only the symbol; the recorder names the market by the
/// checked-in rule and writes the definition from the instrument listing
/// into the segment. A symbol no sidecar names replays by that
/// name.
#[test]
fn a_recording_carries_the_definition_it_looked_up_and_replays_by_it() {
    let (root, result) = record_session("hellotrade-definition", &["DOGE"], doge_session);
    result.unwrap();
    let market_data = root.join("market_data");
    let files = crate::test_env::segment_files(&market_data.join("hellotrade/events/DOGE"));
    assert_eq!(files.len(), 1, "{files:?}");
    let definition: MarketDefinition = crate::test_env::segment_definition(&files[0]);
    let rows = crate::test_env::segment_rows(&files[0]);
    assert_eq!(definition.instrument, "HELLOTRADE.DOGEUSDCP");
    assert_eq!(definition.id, 99);
    // The DOGE instrument message, its book, and its trade.
    assert_eq!(rows, 3);
    assert!(
        crate::test_env::segment_files(&market_data.join("hellotrade/events/BTC")).is_empty(),
        "BTC is listed but not recorded"
    );

    let packets = crate::test_env::replay_recent(&market_data, "HELLOTRADE.DOGEUSDCP").unwrap();
    assert!(!packets.is_empty());
    let error = crate::test_env::replay_recent(&market_data, "HELLOTRADE.NOPEUSDCP").unwrap_err();
    assert!(
        format!("{error:#}").contains("no HelloTrade market recorded under"),
        "{error:#}"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn a_symbol_the_venue_does_not_list_is_refused_at_startup() {
    let (root, result) = record_session("hellotrade-unlisted", &["BTC", "NOPE"], doge_session);
    let error = result.unwrap_err();
    assert!(
        format!("{error:#}").contains("HelloTrade lists no instrument NOPE"),
        "{error:#}"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn the_recorded_instruments_file_lists_symbols_once() {
    let (root, result) = record_session("hellotrade-twice", &["BTC", "BTC"], doge_session);
    let error = result.unwrap_err();
    assert!(format!("{error:#}").contains("listed twice"), "{error:#}");
    let _ = std::fs::remove_dir_all(root);
}

/// A replay that starts well into a segment, before that segment's first
/// book, reads only that segment: the one before ends more than the file
/// search's slack earlier. Its book comes from the checkpoint the segment
/// opens with. HelloTrade sends a book only when it changes, so a quiet
/// market would otherwise replay without one until its next change.
#[test]
fn a_replay_inside_a_segment_seeds_from_its_opening_checkpoint() {
    use crate::replay::hellotrade::HelloTradeHistoricalSource;
    use monte_core::InstrumentId;
    let root = env::temp_dir().join(format!(
        "hellotrade-checkpoint-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let mut recording =
        Recording::new(&fixture_markets(), root.clone(), 2, true, 1_100_000_000).unwrap();
    recording
        .on_message(
            book(
                json!([{"price":"99","quantity":"2"}]),
                json!([{"price":"101","quantity":"3"}]),
            ),
            1_100_000_000,
        )
        .unwrap();
    // The next segment starts at 2s, with no book of its own.
    recording.on_message(trade("0"), 2_100_000_000).unwrap();
    recording.on_message(trade("1"), 3_500_000_000).unwrap();
    recording.close().unwrap();
    let packets = HelloTradeHistoricalSource
        .load_packets(
            &root,
            &InstrumentId::from("HELLOTRADE.BTCUSDCP"),
            3_200_000_000,
            3_600_000_000,
            false,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();
    assert_eq!(
        packets.iter().map(|p| p.timestamp()).collect::<Vec<_>>(),
        vec![3_200_000_000, 3_500_000_000],
        "the checkpoint's book seeds the replay, then the trade"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn live_envelope_uses_venue_timestamp_for_event_ts_ns() {
    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let root = env::temp_dir().join(format!(
            "hellotrade-event-ts-{}-{}",
            std::process::id(),
            now_ns()
        ));
        let mut recording =
            Recording::new(&fixture_markets(), root.clone(), 900, true, 1_000_000_000).unwrap();

        // Book message has venue timeStamp = 10 ms (= 10_000_000 ns) and receive time = 1_100_000_000 ns.
        recording
            .on_message(
                book(
                    json!([{"price":"99","quantity":"2"}]),
                    json!([{"price":"101","quantity":"3"}]),
                ),
                1_100_000_000,
            )
            .unwrap();
        assert_eq!(
            recording.markets["BTC"].live.pending_timestamps(),
            Some((10_000_000, 1_100_000_000)),
            "book envelope event_ts_ns must use venue source_timestamp_ns, received_ts_ns must use receive time"
        );

        // Trade message has venue timestamp = 11 ms (= 11_000_000 ns) and receive time = 1_200_000_000 ns.
        recording.on_message(trade("0"), 1_200_000_000).unwrap();
        assert_eq!(
            recording.markets["BTC"].live.pending_timestamps(),
            Some((11_000_000, 1_200_000_000)),
            "trade envelope event_ts_ns must use venue source_timestamp_ns, received_ts_ns must use receive time"
        );

        // Instrument message has source_timestamp_ns == 0 and falls back to receive time.
        let instrument_msg: Value = serde_json::from_str(
            include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl")
                .lines()
                .find(|l| l.contains("activityStatus") && l.contains("\"symbol\":\"BTC\""))
                .unwrap(),
        )
        .unwrap();
        recording
            .on_message(instrument_msg["message"].clone(), 1_300_000_000)
            .unwrap();
        assert_eq!(
            recording.markets["BTC"].live.pending_timestamps(),
            Some((1_300_000_000, 1_300_000_000)),
            "instrument message with zero source_timestamp_ns falls back to receive time"
        );

        recording.close().unwrap();
        std::fs::remove_dir_all(root).unwrap();
    });
}
