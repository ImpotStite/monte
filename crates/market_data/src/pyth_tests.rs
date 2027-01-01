use super::backfill::{parse_retry_after, retry_wait, windows};
use super::config::ApiKey;
use super::events::{HistoryRow, StreamFeed, scaled, usable_quote};
use super::*;
use crate::recorder_common::now_timestamp_ns;
use crate::test_env::{
    capturing_nats, run_until_done, segment_definition, segment_files, segment_rows, serve_json,
    with_recorder_env,
};
use futures_util::StreamExt;
use monte_engine::{MarketDataPacket, MarketDataUpdate, SourceExchange};
use monte_venues::pyth::MarketDefinition;
use serde_json::{Value as JsonValue, json};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};

const KEY: &str = "test-key-not-real";
const XAU: u32 = 346;
const SPY: u32 = 1398;

fn catalogue_json() -> JsonValue {
    serde_json::from_str(include_str!("../../venues/src/testdata/pyth_symbols.json")).unwrap()
}

fn tick(
    ts_update_ns: i64,
    ts_feed_ns: Option<i64>,
    bid: Option<i64>,
    ask: Option<i64>,
) -> PythTick {
    PythTick {
        ts_update_ns,
        ts_feed_ns,
        ts_local_recv_ns: None,
        price_feed_id: XAU,
        exponent: -3,
        price: Some(2_650_000),
        best_bid_price: bid,
        best_ask_price: ask,
        confidence: Some(250),
        publisher_count: Some(9),
        market_session: Some("regular".to_owned()),
        update_market_session: Some("regular".to_owned()),
    }
}

fn instrument() -> InstrumentId {
    InstrumentId::from("PYTH.METAL.XAUUSD")
}

/// The best bid and ask of the one snapshot `updates` holds, or `None` for
/// each side it has no level on.
fn top(updates: &[MarketDataUpdate]) -> (Option<f64>, Option<f64>) {
    assert_eq!(updates.len(), 1, "{updates:?}");
    let snapshot = updates[0].as_book_snapshot().expect("a book snapshot");
    let bid = snapshot.bids.first().map(|level| level.price);
    let ask = snapshot.asks.first().map(|level| level.price);
    (bid, ask)
}

// ---- Normalizer ---------------------------------------------------------

#[test]
fn a_fresh_quote_replaces_the_book_and_a_carried_one_adds_nothing() {
    let mut normalizer = PythQuoteNormalizer::default();
    let t0 = 1_700_000_000_000_000_000;
    let first = normalizer
        .apply(
            &tick(t0, Some(t0), Some(2_649_900), Some(2_650_100)),
            &instrument(),
        )
        .unwrap();
    assert_eq!(top(&first), (Some(2649.9), Some(2650.1)));
    assert_eq!(first[0].header.timestamp_ns, t0 as u64);
    assert_eq!(first[0].header.instrument, instrument());
    // Fresh at its own tick: no venue time apart from the tick.
    assert_eq!(first[0].header.venue_timestamp_ns, None);

    // The next tick carries the same price forward: nothing.
    let carried = tick(t0 + 200_000_000, Some(t0), Some(2_649_900), Some(2_650_100));
    assert!(
        normalizer
            .apply(&carried, &instrument())
            .unwrap()
            .is_empty()
    );

    // A new aggregate made between ticks is fresh, with its own venue time.
    let generated = t0 + 350_000_000;
    let fresh = normalizer
        .apply(
            &tick(
                t0 + 400_000_000,
                Some(generated),
                Some(2_650_000),
                Some(2_650_200),
            ),
            &instrument(),
        )
        .unwrap();
    assert_eq!(top(&fresh), (Some(2650.0), Some(2650.2)));
    assert_eq!(fresh[0].header.venue_timestamp_ns, Some(generated as u64));

    // Even a changed quote is not applied when its generation time is not
    // newer: only the feed's own clock says what is new.
    let stale = tick(t0 + 600_000_000, Some(generated), Some(1), Some(2));
    assert!(normalizer.apply(&stale, &instrument()).unwrap().is_empty());
}

#[test]
fn without_a_feed_time_a_quote_is_fresh_when_it_changes() {
    let mut normalizer = PythQuoteNormalizer::default();
    let t0 = 1_600_000_000_000_000_000;
    let a = tick(t0, None, Some(2_649_900), Some(2_650_100));
    assert_eq!(normalizer.apply(&a, &instrument()).unwrap().len(), 1);
    let same = PythTick {
        ts_update_ns: t0 + 200_000_000,
        ..a.clone()
    };
    assert!(normalizer.apply(&same, &instrument()).unwrap().is_empty());
    let moved = PythTick {
        ts_update_ns: t0 + 400_000_000,
        price: Some(2_650_001),
        ..a
    };
    assert_eq!(normalizer.apply(&moved, &instrument()).unwrap().len(), 1);
}

/// A quote that cannot be a book leaves the feed with none, so signals go
/// invalid rather than hold a plausible stale value.
#[test]
fn an_unusable_quote_empties_the_book() {
    let t0 = 1_700_000_000_000_000_000;
    let seed = tick(t0, Some(t0), Some(2_649_900), Some(2_650_100));
    let t1 = t0 + 200_000_000;
    let t2 = t0 + 400_000_000;
    for (bid, ask, exponent) in [
        (None, Some(2_650_100), -3),
        (Some(2_649_900), None, -3),
        (Some(0), Some(2_650_100), -3),
        (Some(-5), Some(2_650_100), -3),
        (Some(2_650_100), Some(2_650_100), -3),
        (Some(2_650_200), Some(2_650_100), -3),
        (Some(2_649_900), Some(2_650_100), i32::MIN),
        (Some(2_649_900), Some(2_650_100), -400),
        (Some(2_649_900), Some(2_650_100), 400),
        // Mantissas above 2^53 differing by 1 collapse to equal f64 prices.
        (Some(1_i64 << 53), Some((1_i64 << 53) + 1), -3),
    ] {
        let mut normalizer = PythQuoteNormalizer::default();
        assert_eq!(
            top(&normalizer.apply(&seed, &instrument()).unwrap()),
            (Some(2649.9), Some(2650.1))
        );
        let bad = PythTick {
            exponent,
            ..tick(t1, Some(t1), bid, ask)
        };
        let cleared = normalizer.apply(&bad, &instrument()).unwrap();
        assert_eq!(top(&cleared), (None, None), "{bid:?} {ask:?} {exponent}");
        assert!(usable_quote(&bad).is_none(), "{bid:?} {ask:?} {exponent}");
        // Once unseeded, another unusable quote does not emit a redundant empty snapshot.
        let again = PythTick {
            exponent,
            ..tick(t2, Some(t2), bid, ask)
        };
        assert!(
            normalizer.apply(&again, &instrument()).unwrap().is_empty(),
            "{bid:?} {ask:?} {exponent}"
        );
    }
}

/// A closed market's last price, or a quote older than the runtime's stale
/// limit, clears the book once, so a strategy holds rather than act on it,
/// and the next fresh quote in session seeds it again.
#[test]
fn a_closed_or_stale_quote_clears_the_book_once() {
    let t0 = 1_700_000_000_000_000_000;
    let (bid, ask) = (Some(2_649_900), Some(2_650_100));
    let closed = |ts: i64, feed: i64| PythTick {
        market_session: Some("closed".to_owned()),
        ..tick(ts, Some(feed), bid, ask)
    };

    let mut normalizer = PythQuoteNormalizer::default();
    normalizer
        .apply(&tick(t0, Some(t0), bid, ask), &instrument())
        .unwrap();
    // The market closes: its first carried-forward tick clears the book,
    // and the ticks after it add nothing.
    let cleared = normalizer
        .apply(&closed(t0 + 200_000_000, t0), &instrument())
        .unwrap();
    assert_eq!(top(&cleared), (None, None));
    assert!(
        normalizer
            .apply(&closed(t0 + 400_000_000, t0), &instrument())
            .unwrap()
            .is_empty()
    );
    // A fresh quote while closed is not acted on either, and does not emit
    // another empty snapshot while already unseeded.
    let generated = t0 + 500_000_000;
    let fresh_closed = normalizer
        .apply(&closed(t0 + 600_000_000, generated), &instrument())
        .unwrap();
    assert!(fresh_closed.is_empty());
    // The market reopens: the first fresh quote seeds the book.
    let reopened = t0 + 3_600_000_000_000;
    let seeded = normalizer
        .apply(&tick(reopened, Some(reopened), bid, ask), &instrument())
        .unwrap();
    assert_eq!(top(&seeded), (Some(2649.9), Some(2650.1)));

    // In session, a quote carried forward up to the limit keeps the book;
    // one tick past it clears the book, once.
    let limit = super::events::STALE_QUOTE_AGE_NS;
    let carried = |age: i64| tick(reopened + age, Some(reopened), bid, ask);
    assert!(
        normalizer
            .apply(&carried(limit), &instrument())
            .unwrap()
            .is_empty()
    );
    let stale = normalizer
        .apply(&carried(limit + 200_000_000), &instrument())
        .unwrap();
    assert_eq!(top(&stale), (None, None));
    assert!(
        normalizer
            .apply(&carried(limit + 400_000_000), &instrument())
            .unwrap()
            .is_empty()
    );

    // A market that is closed from the first tick never seeds, and does not
    // clear a book it never had.
    let mut joined_closed = PythQuoteNormalizer::default();
    let first = joined_closed
        .apply(&closed(t0, t0 - 3_600_000_000_000), &instrument())
        .unwrap();
    assert!(first.is_empty());
    assert!(
        joined_closed
            .apply(
                &closed(t0 + 200_000_000, t0 - 3_600_000_000_000),
                &instrument()
            )
            .unwrap()
            .is_empty()
    );

    // Without feedUpdateTimestamp (older history), closing and reopening at
    // the exact same quote re-seeds the book.
    let mut no_feed_time = PythQuoteNormalizer::default();
    assert_eq!(
        top(&no_feed_time
            .apply(&tick(t0, None, bid, ask), &instrument())
            .unwrap()),
        (Some(2649.9), Some(2650.1))
    );
    let closed_no_feed = PythTick {
        market_session: Some("closed".to_owned()),
        ..tick(t0 + 200_000_000, None, bid, ask)
    };
    assert_eq!(
        top(&no_feed_time.apply(&closed_no_feed, &instrument()).unwrap()),
        (None, None)
    );
    assert!(
        no_feed_time
            .apply(&tick(t0 + 400_000_000, None, bid, ask), &instrument())
            .map(|u| top(&u))
            .unwrap()
            == (Some(2649.9), Some(2650.1))
    );
}

#[test]
fn both_sides_carry_the_nominal_quantity() {
    let t0 = 1_700_000_000_000_000_000;
    let updates = PythQuoteNormalizer::default()
        .apply(
            &tick(t0, Some(t0), Some(2_649_900), Some(2_650_100)),
            &instrument(),
        )
        .unwrap();
    let snapshot = updates[0].as_book_snapshot().unwrap();
    for level in snapshot.bids.iter().chain(&snapshot.asks) {
        assert_eq!(level.quantity(), monte_venues::pyth::NOMINAL_QUANTITY);
        assert!(level.orders().iter().all(|order| order.order_id.is_none()));
    }
}

#[test]
fn mantissas_scale_by_their_exponent() {
    assert_eq!(scaled(11_223_872_331_053, -8), 112_238.723_310_53);
    assert_eq!(scaled(2_650_123, -3), 2650.123);
    assert_eq!(scaled(68_512_345, -5), 685.12345);
    assert_eq!(scaled(7, 2), 700.0);
}

// ---- Wire formats -------------------------------------------------------

fn stream_update(timestamp_us: i64, feeds: Vec<JsonValue>) -> JsonValue {
    json!({
        "type": "streamUpdated",
        "subscriptionId": 1,
        "parsed": {"timestampUs": timestamp_us.to_string(), "priceFeeds": feeds}
    })
}

fn stream_feed(
    id: u32,
    mantissas: (i64, i64, i64),
    exponent: i32,
    feed_us: Option<i64>,
) -> JsonValue {
    let (bid, price, ask) = mantissas;
    let mut feed = json!({
        "priceFeedId": id,
        "price": price.to_string(),
        "bestBidPrice": bid.to_string(),
        "bestAskPrice": ask.to_string(),
        "exponent": exponent,
        "confidence": 1373,
        "publisherCount": 9,
        "marketSession": "regular",
        "updateMarketSession": "regular",
    });
    if let Some(feed_us) = feed_us {
        feed["feedUpdateTimestamp"] = json!(feed_us);
    }
    feed
}

#[test]
fn a_stream_update_reads_as_ticks() {
    let text = stream_update(
        1_758_690_761_750_000,
        vec![stream_feed(
            1,
            (11_222_498_842_767, 11_223_872_331_053, 11_224_513_591_935),
            -8,
            Some(1_758_690_761_700_000),
        )],
    )
    .to_string();
    let ServerMessage::Update {
        timestamp_us,
        feeds,
    } = stream::parse_server_message(&text).unwrap()
    else {
        panic!("an update");
    };
    assert_eq!(timestamp_us, 1_758_690_761_750_000);
    let tick = PythTick::from_stream(&feeds[0], timestamp_us, 42).unwrap();
    assert_eq!(tick.ts_update_ns, 1_758_690_761_750_000_000);
    assert_eq!(tick.ts_feed_ns, Some(1_758_690_761_700_000_000));
    assert_eq!(tick.ts_local_recv_ns, Some(42));
    assert_eq!(tick.best_bid_price, Some(11_222_498_842_767));
    assert_eq!(tick.price, Some(11_223_872_331_053));
    assert_eq!(tick.exponent, -8);
    assert_eq!(tick.publisher_count, Some(9));

    // A feed with no properties beyond its ID (none available yet) has no
    // quote, but still needs an exponent to be archived.
    let bare: StreamFeed =
        serde_json::from_value(json!({"priceFeedId": 1, "exponent": -8})).unwrap();
    let tick = PythTick::from_stream(&bare, 1, 0).unwrap();
    assert_eq!(
        (tick.best_bid_price, tick.best_ask_price, tick.ts_feed_ns),
        (None, None, None)
    );
    let no_exponent: StreamFeed = serde_json::from_value(json!({"priceFeedId": 1})).unwrap();
    assert!(PythTick::from_stream(&no_exponent, 1, 0).is_err());
}

#[test]
fn server_errors_end_the_recorder_with_their_words() {
    assert!(matches!(
        stream::parse_server_message(r#"{"type":"subscribed","subscriptionId":1}"#).unwrap(),
        ServerMessage::Subscribed { ignored: None }
    ));
    for message in [
        json!({"type": "subscriptionError", "subscriptionId": 1, "error": "feed 999 not found"}),
        json!({"type": "error", "error": "client too slow"}),
        json!({"type": "subscribedWithInvalidFeedIdsIgnored", "subscriptionId": 1,
               "subscribedFeedIds": [],
               "ignoredInvalidFeedIds": {"unknownIds": [], "notEntitled": [346]}}),
    ] {
        let error = stream::parse_server_message(&message.to_string()).unwrap_err();
        let text = format!("{error:#}");
        let quoted = message
            .get("error")
            .and_then(JsonValue::as_str)
            .unwrap_or("346");
        assert!(text.contains(quoted), "{text}");
    }
    let other = stream_update(1, vec![])
        .to_string()
        .replace("\"subscriptionId\":1", "\"subscriptionId\":7");
    assert!(stream::parse_server_message(&other).is_err());
}

/// Pyth's reply when it drops some feeds (as sent on 11 Dec 2026 for an
/// unknown id): the subscription stands, and the dropped feeds are named by
/// reason, empty reasons left out.
#[test]
fn a_subscription_that_drops_some_feeds_names_them_and_stands() {
    let reply = json!({"type": "subscribedWithInvalidFeedIdsIgnored", "subscriptionId": 1,
        "subscribedFeedIds": [1, 2],
        "ignoredInvalidFeedIds": {"unknownIds": [99999999], "unknownSymbols": [],
            "unsupportedChannels": [], "unstable": [], "notEntitled": [346]}});
    let ServerMessage::Subscribed { ignored } =
        stream::parse_server_message(&reply.to_string()).unwrap()
    else {
        panic!("not a subscription");
    };
    assert_eq!(
        ignored.as_deref(),
        Some("notEntitled [346]; unknownIds [99999999]")
    );
}

#[test]
fn the_subscription_names_feeds_by_id_and_drops_an_invalid_one() {
    let request =
        stream::subscribe_request(&[XAU, 172], monte_venues::pyth::Channel::FixedRate200Ms);
    assert_eq!(request["priceFeedIds"], json!([346, 172]));
    assert!(request.get("symbols").is_none());
    assert_eq!(request["channel"], "fixed_rate@200ms");
    assert_eq!(request["formats"], json!([]));
    assert_eq!(request["ignoreInvalidFeeds"], true);
    assert_eq!(request["parsed"], true);
    let properties: Vec<&str> = request["properties"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap())
        .collect();
    let unique: std::collections::BTreeSet<_> = properties.iter().collect();
    assert_eq!(unique.len(), properties.len(), "properties must be unique");
}

#[test]
fn a_tick_is_taken_once_from_the_first_connection() {
    let mut dedupe = stream::Dedupe::default();
    assert!(dedupe.take(XAU, 100));
    assert!(
        !dedupe.take(XAU, 100),
        "the same tick from another connection"
    );
    assert!(dedupe.take(SPY, 100), "another feed's tick");
    assert!(dedupe.take(XAU, 300));
    assert!(!dedupe.take(XAU, 200), "a lagging connection's older tick");
    assert_eq!(dedupe.duplicates, 2);
}

#[test]
fn history_rows_read_as_ticks_with_nulls_absent() {
    let row: HistoryRow = serde_json::from_value(json!({
        "channel": "fixed_rate@200ms", "channel_name": "fixed_rate@200ms",
        "price_feed_id": 1398, "price": "68512345", "publish_time": 1_733_000_000_000_000_i64,
        "best_bid_price": "68510000", "best_ask_price": 68514000, "publisher_count": 4,
        "exponent": -5, "confidence": null, "funding_rate": null, "funding_timestamp": null,
        "funding_rate_interval": null, "market_session": "closed", "ema_price": null,
        "ema_confidence": null, "feed_update_timestamp": null, "update_market_session": null
    }))
    .unwrap();
    let tick = PythTick::from_history(&row).unwrap();
    assert_eq!(tick.ts_update_ns, 1_733_000_000_000_000_000);
    assert_eq!(tick.ts_feed_ns, None);
    assert_eq!(tick.ts_local_recv_ns, None);
    assert_eq!(tick.best_bid_price, Some(68_510_000));
    assert_eq!(tick.best_ask_price, Some(68_514_000));
    assert_eq!(tick.confidence, None);
    assert_eq!(tick.update_market_session, None);
    assert_eq!(tick.market_session.as_deref(), Some("closed"));
}

// ---- Archive format ------------------------------------------------------

#[test]
fn a_tick_round_trips_through_its_avro_row() {
    let schema = parse_event_schema().unwrap();
    let full = PythTick {
        ts_local_recv_ns: Some(1_700_000_000_000_100_000),
        ..tick(
            1_700_000_000_000_000_000,
            Some(1_699_999_999_950_000_000),
            Some(1),
            Some(2),
        )
    };
    let empty = PythTick {
        price: None,
        confidence: None,
        publisher_count: None,
        market_session: None,
        update_market_session: None,
        ..tick(1_700_000_000_200_000_000, None, None, None)
    };
    let mut writer = apache_avro::Writer::new(schema, Vec::new());
    for (sequence, tick) in [&full, &empty].into_iter().enumerate() {
        writer
            .append(tick.to_avro(sequence as i64, "Metal.XAU/USD", "fixed_rate@200ms"))
            .unwrap();
    }
    let bytes = writer.into_inner().unwrap();
    let rows: Vec<ArchivedTick> = apache_avro::Reader::new(&bytes[..])
        .unwrap()
        .map(|value| apache_avro::from_value(&value.unwrap()).unwrap())
        .collect();
    assert_eq!(rows[0].sequence_number, 0);
    assert_eq!(rows[1].sequence_number, 1);
    let read: Vec<PythTick> = rows.into_iter().map(PythTick::from_archived).collect();
    assert_eq!(read, vec![full, empty]);
}

/// Every archive field is documented on the venue page, so a reader of the
/// page sees the whole row.
#[test]
fn the_venue_page_documents_every_archive_field() {
    let schema: JsonValue =
        serde_json::from_str(include_str!("../schemas/pyth_market_event.avsc")).unwrap();
    let page = include_str!("../../../docs/venues/market-data/pyth.md");
    for field in schema["fields"].as_array().unwrap() {
        let name = field["name"].as_str().unwrap();
        assert!(
            page.contains(&format!("`{name}`")),
            "{name} is not on the venue page"
        );
        assert!(
            field["doc"].as_str().is_some_and(|doc| !doc.is_empty()),
            "{name}"
        );
    }
}

/// A crashed run's open segment is named for its last row's tick time.
#[test]
fn a_crashed_segment_is_finalized_on_its_tick_time() {
    let dir = std::env::temp_dir().join(format!("pyth_recover_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("1700000000000000000.avro");
    let mut writer = apache_avro::Writer::new(
        parse_event_schema().unwrap(),
        std::fs::File::create(&path).unwrap(),
    );
    for (i, ts) in [1_700_000_000_000_000_000_i64, 1_700_000_000_200_000_000]
        .iter()
        .enumerate()
    {
        // A backfilled row has no local receive time.
        writer
            .append(tick(*ts, Some(*ts), Some(1), Some(2)).to_avro(
                i as i64,
                "Metal.XAU/USD",
                "fixed_rate@200ms",
            ))
            .unwrap();
    }
    writer.flush().unwrap();
    drop(writer);
    let finalized = crate::avro_files::recover_unfinalized_avro_file(
        &path,
        1_700_000_000_000_000_000,
        Codec::Null,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        finalized.file_name().unwrap().to_str().unwrap(),
        "1700000000000000000_1700000000200000000.avro"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---- Engine and simulator ------------------------------------------------

/// Pyth is classified as `Other`, as Databento's top of book is: no queue
/// model (so not simulatable), no trades, not order by order, not capped, no
/// venue time for a simulator, base units: every engine and simulator
/// classification, as `every_databento_dataset_matches_engine_source_exchange`
/// checks Databento's. The level queue, sampling trace, and cancel identifier arms need no check
/// here: the simulation spec refuses Pyth instruments before reaching them
/// (`rejects_a_simulator_on_a_venue_it_cannot_queue_on`).
#[test]
fn every_pyth_instrument_takes_the_other_venue_defaults() {
    for name in [
        "PYTH.METAL.XAUUSD",
        "PYTH.EQUITY.US.SPYUSD",
        "PYTH.CRYPTO.XAUTUSD",
    ] {
        let instrument = InstrumentId::from(name);
        let exchange = SourceExchange::from_instrument(&instrument);
        assert_eq!(exchange, SourceExchange::Other("PYTH".to_owned()), "{name}");
        assert!(!exchange.is_onchain());
        assert!(!exchange.is_order_by_order());
        assert!(!SourceExchange::instrument_is_order_by_order(&instrument));
        assert!(!exchange.caps_book_depth());
        assert!(!exchange.feed_waits_for_a_snapshot());
        assert!(!exchange.trades_lead_the_book());
        assert!(!monte_simulator::supports_venue_time(&instrument), "{name}");
        assert_eq!(
            crate::instrument_metadata::quantity_units(name).unwrap(),
            crate::instrument_metadata::QuantityUnits::Base
        );
        assert!(monte_venues::fees::default_fee_bps(name).is_none());
    }
}

// ---- Config --------------------------------------------------------------

fn with_pyth_env(
    name: &str,
    entries: &[JsonValue],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let mut all = vec![
        ("PYTH_PRO_API_KEY", Some(KEY)),
        ("PYTH_PRO_CHANNEL", None),
        ("PYTH_PRO_WS_URLS", None),
        ("PYTH_PRO_REST_URL", None),
        ("WRITE_START_NS", None),
        ("WRITE_END_NS", None),
        ("PYTH_PRO_ARCHIVE_ROOT", None),
    ];
    all.extend_from_slice(vars);
    with_recorder_env(name, entries, &all, body);
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// A catalogue server, with `range` answering `price/range` requests by
/// their query.
fn fake_rest(
    runtime: &tokio::runtime::Runtime,
    range: impl Fn(&str) -> (u16, JsonValue) + Send + Sync + 'static,
) -> String {
    let catalogue = catalogue_json();
    runtime.block_on(serve_json(move |target, _| {
        assert!(
            !target.contains(KEY),
            "the key must never be in a URL: {target}"
        );
        if target == "/v1/symbols" {
            (200, catalogue.clone())
        } else if target.starts_with("/v1/fixed_rate@200ms/price/range?") {
            range(target)
        } else {
            (404, json!({"error": target}))
        }
    })) + "/v1"
}

#[test]
fn the_config_resolves_listed_feeds_from_the_catalogue() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    let refused =
        |name: &str, entries: &[JsonValue], vars: &[(&str, Option<&str>)], expected: &str| {
            let mut all = vec![("PYTH_PRO_REST_URL", Some(rest.as_str()))];
            all.extend_from_slice(vars);
            with_pyth_env(name, entries, &all, |_| {
                let error = runtime.block_on(Config::from_env()).expect_err("refused");
                let text = format!("{error:#}");
                assert!(text.contains(expected), "{text}");
                assert!(!text.contains(KEY), "{text}");
            });
        };
    let xau = json!({"pyth_lazer_id": XAU});
    refused(
        "pyth_twice",
        &[xau.clone(), xau.clone()],
        &[],
        "listed twice",
    );
    refused(
        "pyth_symbol",
        &[json!({"symbol": "Metal.XAU/USD"})],
        &[],
        "unknown field",
    );
    refused(
        "pyth_unknown",
        &[json!({"pyth_lazer_id": 424242})],
        &[],
        "lists no feed 424242",
    );
    refused(
        "pyth_inactive",
        &[json!({"pyth_lazer_id": 1521})],
        &[],
        "not stable",
    );
    refused(
        "pyth_too_fast",
        std::slice::from_ref(&xau),
        &[("PYTH_PRO_CHANNEL", Some("fixed_rate@50ms"))],
        "cannot be recorded on fixed_rate@50ms",
    );
    refused(
        "pyth_bad_channel",
        std::slice::from_ref(&xau),
        &[("PYTH_PRO_CHANNEL", Some("fast"))],
        "unknown PYTH_PRO_CHANNEL",
    );
    refused(
        "pyth_no_key",
        std::slice::from_ref(&xau),
        &[("PYTH_PRO_API_KEY", None)],
        "PYTH_PRO_API_KEY is required",
    );
    refused(
        "pyth_key_in_url",
        std::slice::from_ref(&xau),
        &[(
            "PYTH_PRO_WS_URLS",
            Some("wss://example.invalid/v1/stream?ACCESS_TOKEN=x"),
        )],
        "must not carry the key",
    );
    refused(
        "pyth_no_spool",
        std::slice::from_ref(&xau),
        &[("MARKET_DATA_SEGMENT_SPOOL", None)],
        "MARKET_DATA_SEGMENT_SPOOL",
    );
    with_pyth_env(
        "pyth_config_ok",
        &[
            xau,
            json!({"pyth_lazer_id": SPY, "comment": "PYTH.EQUITY.US.SPYUSD"}),
        ],
        &[("PYTH_PRO_REST_URL", Some(rest.as_str()))],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            assert_eq!(config.channel, monte_venues::pyth::Channel::FixedRate200Ms);
            assert_eq!(config.ws_urls.len(), 3);
            assert!(config.data_dir.ends_with("pyth"));
            let names: Vec<&str> = config
                .markets
                .iter()
                .map(|m| m.definition.instrument.as_str())
                .collect();
            assert_eq!(names, ["PYTH.METAL.XAUUSD", "PYTH.EQUITY.US.SPYUSD"]);
            assert!(!format!("{config:?}").contains(KEY), "the key is redacted");
        },
    );
}

#[test]
fn the_key_is_redacted_and_sent_only_as_a_bearer_header() {
    let key = ApiKey::for_test("abc");
    assert_eq!(format!("{key:?}"), "ApiKey(<redacted>)");
    assert_eq!(key.bearer(), "Bearer abc");
}

// ---- Backfill ------------------------------------------------------------

/// A `Retry-After` is waited out in full, not cut to the backoff's cap, and
/// one longer than ten minutes fails the run.
#[test]
fn a_retry_waits_as_long_as_the_server_asks() {
    use std::time::Duration;
    let backoff = Duration::from_millis(500);
    assert_eq!(retry_wait(None, backoff).unwrap(), backoff);
    let asked = Duration::from_secs(120);
    assert_eq!(retry_wait(Some(asked), backoff).unwrap(), asked);
    let error = retry_wait(Some(Duration::from_secs(3600)), backoff).unwrap_err();
    assert!(error.to_string().contains("asked to wait 3600s"), "{error}");
}

/// The recorder refuses a feed inactive today; a backfill takes it, since
/// it may have been live over the range asked for.
#[test]
fn a_backfill_takes_a_feed_that_is_inactive_today() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (200, json!({"data": []})));
    with_pyth_env(
        "pyth_backfill_inactive",
        &[json!({"pyth_lazer_id": 1521})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("WRITE_START_NS", Some("1733011800000000000")),
            ("WRITE_END_NS", Some("1733011860000000000")),
        ],
        |_| {
            let config = runtime
                .block_on(super::config::BackfillConfig::from_env())
                .unwrap();
            assert_eq!(config.base.markets[0].id(), 1521);
            let error = runtime.block_on(Config::from_env()).unwrap_err();
            assert!(format!("{error:#}").contains("not stable"), "{error:#}");
        },
    );
}

/// `Retry-After` comes as seconds or as an HTTP date; a date is waited out
/// to the second, not taken as no answer and retried at once.
#[test]
fn a_retry_after_reads_as_seconds_or_a_date() {
    use std::time::Duration;
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-10T12:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let wait = |value| parse_retry_after(value, now);
    assert_eq!(wait("120"), Some(Duration::from_secs(120)));
    assert_eq!(
        wait("Thu, 10 Dec 2026 12:02:30 GMT"),
        Some(Duration::from_secs(150))
    );
    assert_eq!(wait("Thu, 10 Dec 2026 11:59:00 GMT"), Some(Duration::ZERO));
    assert_eq!(wait("soon"), None);
}

#[test]
fn backfill_windows_tile_the_range_without_overlap() {
    let minute_us = 60_000_000;
    let start_ns = 1_733_000_000_000_000_000;
    let end_ns = start_ns + 150 * 1_000_000_000;
    let windows = windows(start_ns, end_ns);
    let first = start_ns / 1000;
    assert_eq!(
        windows,
        vec![
            (first, first + minute_us - 1),
            (first + minute_us, first + 2 * minute_us - 1),
            (first + 2 * minute_us, first + 150_000_000 - 1),
        ]
    );
    // Sub-microsecond bounds round inward: only ticks in [start, end).
    assert_eq!(windows_of(1_500, 4_001), vec![(2, 4)]);
    assert_eq!(windows_of(1_000, 4_000), vec![(1, 3)]);
}

fn windows_of(start_ns: i64, end_ns: i64) -> Vec<(i64, i64)> {
    windows(start_ns, end_ns)
}

fn query_value<'a>(target: &'a str, key: &str) -> Option<&'a str> {
    target
        .split_once('?')?
        .1
        .split('&')
        .find_map(|pair| pair.strip_prefix(&format!("{key}=")))
}

/// History for one feed, one tick a second: every row is a tick, a new price
/// every other tick (the rest carried forward), no feed time on the first
/// five minutes' rows (older history), and nothing at all in minute 7.
fn history(id: u32, from_us: i64, to_us: i64, base_us: i64) -> Vec<JsonValue> {
    let first = (from_us - base_us + 999_999).div_euclid(1_000_000).max(0);
    let mut rows = Vec::new();
    let mut second = first;
    while base_us + second * 1_000_000 <= to_us {
        let us = base_us + second * 1_000_000;
        if second / 60 != 7 {
            let generated = us - (second % 2) * 1_000_000;
            let step = second - second % 2;
            rows.push(json!({
                "price_feed_id": id, "channel": "fixed_rate@200ms", "publish_time": us,
                "price": (2_650_000 + step).to_string(),
                "best_bid_price": (2_649_900 + step).to_string(),
                "best_ask_price": (2_650_100 + step).to_string(),
                "exponent": -3, "confidence": 250, "publisher_count": 7,
                "market_session": "regular",
                "feed_update_timestamp": (second >= 300).then_some(generated),
                "update_market_session": (second >= 300).then_some("regular"),
            }));
        }
        second += 1;
    }
    rows
}

#[test]
fn a_backfill_writes_one_segment_per_window_and_replays_by_its_definition() {
    let runtime = runtime();
    // 00:10 to 00:30 UTC, across the 00:15 boundary.
    let base_ns: i64 = 1_733_011_800_000_000_000; // 2024-12-01T00:10:00Z
    let base_us = base_ns / 1000;
    let end_ns = base_ns + 20 * 60 * 1_000_000_000;
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = requests.clone();
    let throttled = Arc::new(Mutex::new(false));
    let rest = fake_rest(&runtime, move |target| {
        seen.lock().unwrap().push(target.to_owned());
        let mut throttled = throttled.lock().unwrap();
        if !*throttled {
            // The first request is throttled, and retried.
            *throttled = true;
            return (429, json!({"error": "rate limited"}));
        }
        let from: i64 = query_value(target, "start_timestamp")
            .unwrap()
            .parse()
            .unwrap();
        let to: i64 = query_value(target, "end_timestamp")
            .unwrap()
            .parse()
            .unwrap();
        assert!(to - from < 60_000_000, "a window is at most 60 s inclusive");
        assert_eq!(query_value(target, "split_adjusted"), Some("false"));
        let rows = history(XAU, from, to, base_us);
        // Two pages a window, joined by a cursor.
        match query_value(target, "after") {
            None if rows.len() > 30 => (200, json!({"data": rows[..30], "next": "page2"})),
            Some("page2") => (200, json!({"data": rows[30..]})),
            _ => (200, json!({"data": rows})),
        }
    });
    let start = base_ns.to_string();
    let end = end_ns.to_string();
    with_pyth_env(
        "pyth_backfill",
        &[json!({"pyth_lazer_id": XAU})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
            ("SEGMENT_SECONDS", Some("900")),
        ],
        |root| {
            runtime.block_on(run_backfill_from_env()).unwrap();
            let market_dir = root.join("market_data/pyth/events/346");
            let files = segment_files(&market_dir);
            let names: Vec<String> = files
                .iter()
                .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
                .collect();
            let boundary_ns = base_ns + 5 * 60 * 1_000_000_000;
            assert_eq!(
                names,
                vec![
                    format!("{base_ns}_{boundary_ns}.avro"),
                    format!("{boundary_ns}_{end_ns}.avro"),
                ]
            );
            // 20 minutes, a tick a second, minute 7 missing.
            assert_eq!(segment_rows(&files[0]) + segment_rows(&files[1]), 19 * 60);
            assert_eq!(segment_rows(&files[0]), 5 * 60);
            let definition: MarketDefinition = segment_definition(&files[1]);
            assert_eq!(definition.instrument, "PYTH.METAL.XAUUSD");
            assert_eq!(definition.channel, "fixed_rate@200ms");

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(&instrument(), base_ns as u64, end_ns as u64)
                .unwrap();
            // Before minute 5 there is no feed time, so every other tick
            // (where the quote moved) is fresh; after it, the feed time says
            // the same. Minute 7's gap adds nothing.
            assert_eq!(packets.len(), 19 * 30);
            assert!(packets.iter().all(|packet| packet.updates().len() == 1));
            let mut last = 0;
            for packet in &packets {
                let (bid, ask) = top(packet.updates());
                let (bid, ask) = (bid.unwrap(), ask.unwrap());
                assert!(bid < ask);
                assert!((ask - bid - 0.2).abs() < 1e-9, "{bid} {ask}");
                assert!(packet.timestamp() > last);
                last = packet.timestamp();
            }
        },
    );
    let requests = requests.lock().unwrap();
    // 20 windows plus pages and the one retry, and none in the key's sight.
    assert!(requests.len() > 20, "{}", requests.len());
}

#[test]
fn a_backfill_refuses_a_channel_the_market_was_not_recorded_on() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (200, json!({"data": []})));
    let base_ns: i64 = 1_733_011_800_000_000_000;
    let start = base_ns.to_string();
    let end = (base_ns + 60_000_000_000).to_string();
    with_pyth_env(
        "pyth_backfill_channel",
        &[json!({"pyth_lazer_id": SPY})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
        ],
        |root| {
            // A segment recorded on 50 ms.
            let mut definition = monte_venues::pyth::resolve(
                &[SPY],
                &serde_json::from_value::<Vec<monte_venues::pyth::CatalogueFeed>>(catalogue_json())
                    .unwrap(),
                monte_venues::pyth::Channel::FixedRate50Ms,
            )
            .unwrap()
            .remove(0);
            definition.channel = "fixed_rate@50ms".to_owned();
            crate::replay::recorded_markets::write_segment(
                &root.join("market_data/pyth/events/1398/2024/12/01/1_2.avro"),
                &serde_json::to_value(&definition).unwrap(),
            );
            let error = runtime.block_on(run_backfill_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("recorded on fixed_rate@50ms"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_staged_backfill_refuses_a_channel_its_archive_was_recorded_on() {
    // backfill.py writes into an empty staging root and names the archive
    // it will promote into; the recorded channel is read from there.
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (200, json!({"data": []})));
    let base_ns: i64 = 1_733_011_800_000_000_000;
    let start = base_ns.to_string();
    let end = (base_ns + 60_000_000_000).to_string();
    let name = "pyth_backfill_archive_channel";
    let archive = std::env::temp_dir()
        .join(format!("{name}_{}", std::process::id()))
        .join("archive");
    let archive_root = archive.to_string_lossy().into_owned();
    with_pyth_env(
        name,
        &[json!({"pyth_lazer_id": SPY})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("PYTH_PRO_ARCHIVE_ROOT", Some(archive_root.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
        ],
        |_| {
            let mut definition = monte_venues::pyth::resolve(
                &[SPY],
                &serde_json::from_value::<Vec<monte_venues::pyth::CatalogueFeed>>(catalogue_json())
                    .unwrap(),
                monte_venues::pyth::Channel::FixedRate50Ms,
            )
            .unwrap()
            .remove(0);
            definition.channel = "fixed_rate@50ms".to_owned();
            crate::replay::recorded_markets::write_segment(
                &archive.join("pyth/events/1398/2024/12/01/1_2.avro"),
                &serde_json::to_value(&definition).unwrap(),
            );
            let error = runtime.block_on(run_backfill_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("recorded on fixed_rate@50ms"),
                "{error:#}"
            );
        },
    );
}

/// Two feeds the naming rule gives one name never share an archive: the
/// second is refused, by the recorder and by a backfill into it.
#[test]
fn a_feed_whose_name_another_archived_feed_holds_is_refused() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (200, json!({"data": []})));
    let base_ns: i64 = 1_733_011_800_000_000_000;
    let start = base_ns.to_string();
    let end = (base_ns + 60_000_000_000).to_string();
    with_pyth_env(
        "pyth_name_collision",
        &[json!({"pyth_lazer_id": XAU})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
        ],
        |root| {
            // Feed 9999, archived under the name XAU's feed resolves to.
            let mut other = monte_venues::pyth::resolve(
                &[XAU],
                &serde_json::from_value::<Vec<monte_venues::pyth::CatalogueFeed>>(catalogue_json())
                    .unwrap(),
                monte_venues::pyth::Channel::FixedRate200Ms,
            )
            .unwrap()
            .remove(0);
            other.pyth_lazer_id = 9999;
            crate::replay::recorded_markets::write_segment(
                &root.join("market_data/pyth/events/9999/2024/12/01/1_2.avro"),
                &serde_json::to_value(&other).unwrap(),
            );
            let config = runtime.block_on(Config::from_env()).unwrap();
            let error = App::new(config, parse_event_schema().unwrap())
                .err()
                .expect("the recorder must refuse the name");
            assert!(
                format!("{error:#}").contains("feed 9999 is already archived"),
                "{error:#}"
            );
            let error = runtime.block_on(run_backfill_from_env()).unwrap_err();
            assert!(
                format!("{error:#}").contains("feed 9999 is already archived"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_backfill_fails_loudly_on_a_refused_key() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (403, json!({"error": "not entitled"})));
    let base_ns: i64 = 1_733_011_800_000_000_000;
    let start = base_ns.to_string();
    let end = (base_ns + 60_000_000_000).to_string();
    with_pyth_env(
        "pyth_backfill_403",
        &[json!({"pyth_lazer_id": XAU})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
        ],
        |_| {
            let error = format!(
                "{:#}",
                runtime.block_on(run_backfill_from_env()).unwrap_err()
            );
            assert!(error.contains("feed 346"), "{error}");
            assert!(error.contains("not entitled"), "{error}");
            assert!(!error.contains(KEY), "{error}");
        },
    );
}

// ---- Live recorder -------------------------------------------------------

/// What one fake endpoint does once a client has subscribed.
#[derive(Clone)]
enum Script {
    /// Confirm, send each batch in one write 20 ms apart, then close, as
    /// Pyth does after 24 hours.
    SendThenClose(Vec<Vec<JsonValue>>),
    /// Confirm, then hold the connection open and silent.
    Hold,
    /// Refuse the subscription.
    Refuse,
    /// Never confirm.
    Ignore,
}

struct FakeEndpoint {
    url: String,
    subscriptions: Arc<Mutex<Vec<JsonValue>>>,
}

/// A Pyth Pro websocket endpoint: refuses an upgrade without the bearer key,
/// records each subscription, then follows `script` on every connection.
fn fake_endpoint(runtime: &tokio::runtime::Runtime, script: Script) -> FakeEndpoint {
    let subscriptions = Arc::new(Mutex::new(Vec::new()));
    let kept = subscriptions.clone();
    let url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/stream", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let script = script.clone();
                let kept = kept.clone();
                tokio::spawn(async move {
                    let check = |request: &Request, response: Response| {
                        let authorized = request
                            .headers()
                            .get("Authorization")
                            .is_some_and(|value| value == format!("Bearer {KEY}").as_str());
                        assert!(!request.uri().to_string().contains(KEY));
                        if authorized {
                            Ok(response)
                        } else {
                            let mut refused = ErrorResponse::new(None);
                            *refused.status_mut() =
                                tokio_tungstenite::tungstenite::http::StatusCode::UNAUTHORIZED;
                            Err(refused)
                        }
                    };
                    let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(stream, check).await
                    else {
                        return;
                    };
                    use futures_util::SinkExt;
                    let Some(Ok(Message::Text(subscribe))) = socket.next().await else {
                        return;
                    };
                    kept.lock()
                        .unwrap()
                        .push(serde_json::from_str(&subscribe).unwrap());
                    let confirm = json!({"type": "subscribed", "subscriptionId": 1}).to_string();
                    match script {
                        Script::SendThenClose(batches) => {
                            socket.send(Message::Text(confirm.into())).await.unwrap();
                            for batch in batches {
                                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                                for message in batch {
                                    socket
                                        .feed(Message::Text(message.to_string().into()))
                                        .await
                                        .unwrap();
                                }
                                socket.flush().await.unwrap();
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            let _ = socket.send(Message::Close(None)).await;
                        }
                        Script::Hold => {
                            socket.send(Message::Text(confirm.into())).await.unwrap();
                        }
                        Script::Refuse => {
                            let refusal = json!({"type": "subscriptionError", "subscriptionId": 1,
                                                 "error": "price feed 346 not entitled"});
                            socket
                                .send(Message::Text(refusal.to_string().into()))
                                .await
                                .unwrap();
                        }
                        Script::Ignore => {}
                    }
                    while socket.next().await.is_some() {}
                });
            }
        });
        url
    });
    FakeEndpoint { url, subscriptions }
}

/// Ticks of XAU/USD and SPY 200 ms apart ending a minute ago, as batches of
/// messages: XAU's price moves every other tick and is carried forward
/// between; SPY's market is closed from the sixth tick, its price carried
/// forward from then on; and one tick's quote is crossed.
fn live_batches(count: i64) -> Vec<Vec<JsonValue>> {
    let now_us = now_timestamp_ns().unwrap() / 1000;
    let window_start_us = (now_us / 900_000_000) * 900_000_000;
    let start_us = (now_us - 60_000_000 - count * 200_000).max(window_start_us);
    let start_us = start_us - start_us % 200_000;
    (0..count)
        .map(|i| {
            let us = start_us + i * 200_000;
            let xau_step = i - i % 2;
            let xau_feed_us = start_us + xau_step * 200_000;
            let mut xau = stream_feed(
                XAU,
                (
                    2_649_900 + xau_step,
                    2_650_000 + xau_step,
                    2_650_100 + xau_step,
                ),
                -3,
                Some(xau_feed_us),
            );
            if i == 10 {
                // A fresh but crossed quote: the book empties until the next
                // fresh quote.
                xau["bestBidPrice"] = json!("2660000");
            }
            let spy_i = i.min(5);
            let mut spy = stream_feed(
                SPY,
                (68_510_000 + spy_i, 68_512_000 + spy_i, 68_514_000 + spy_i),
                -5,
                Some(start_us + spy_i * 200_000),
            );
            if i > 5 {
                spy["marketSession"] = json!("closed");
                spy["updateMarketSession"] = json!("regular");
            }
            // Two ticks in one read: one message each.
            vec![stream_update(us, vec![xau, spy])]
        })
        .collect()
}

fn live_vars<'a>(
    urls: &'a str,
    rest: &'a str,
    nats: Option<&'a str>,
) -> Vec<(&'a str, Option<&'a str>)> {
    vec![
        ("PYTH_PRO_WS_URLS", Some(urls)),
        ("PYTH_PRO_REST_URL", Some(rest)),
        ("MARKET_DATA_NATS_URL", nats),
    ]
}

/// Three endpoints that each send every tick, the second and third a little
/// after the first. The recorder archives each tick once, publishes each as
/// one envelope with no gap in its sequence even when it normalizes to
/// nothing, ends with an error when the first endpoint closes, and what it
/// published is what replay builds from its segments, venue time included.
#[test]
fn a_live_recording_matches_replay_over_the_same_ticks() {
    let runtime = runtime();
    let batches = live_batches(20);
    let first = fake_endpoint(&runtime, Script::SendThenClose(batches.clone()));
    let mut late = batches.clone();
    late.insert(0, Vec::new());
    let second = fake_endpoint(&runtime, Script::SendThenClose(late.clone()));
    late.insert(0, Vec::new());
    let third = fake_endpoint(&runtime, Script::SendThenClose(late));
    let urls = format!("{},{},{}", first.url, second.url, third.url);
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    let (nats_url, payloads) = capturing_nats();
    with_pyth_env(
        "pyth_live",
        &[json!({"pyth_lazer_id": XAU}), json!({"pyth_lazer_id": SPY})],
        &live_vars(&urls, &rest, Some(&nats_url)),
        |root| {
            let error =
                run_until_done(&runtime, run_from_env).expect_err("a closed endpoint ends it");
            assert!(format!("{error:#}").contains("closed"), "{error:#}");
            // The recorder flushed before it returned; wait for the fake NATS
            // server to read every envelope (20 per market) off its socket.
            let envelopes = || crate::test_env::decoded_envelopes(&payloads).len();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while envelopes() < 40 && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            assert_eq!(envelopes(), 40, "every tick's envelope reached NATS");

            for endpoint in [&first, &second, &third] {
                let subscriptions = endpoint.subscriptions.lock().unwrap();
                assert_eq!(subscriptions.len(), 1);
                assert_eq!(subscriptions[0]["priceFeedIds"], json!([XAU, SPY]));
            }

            for (id, name, fresh) in [
                // XAU: ticks 0, 2, 4, ... are fresh (tick 10's crossed quote
                // empties the book); the odd ones carry a price forward.
                (XAU, "PYTH.METAL.XAUUSD", 10),
                // SPY: ticks 0 to 5, then the close clears the book once,
                // and the ticks carried forward after it add nothing.
                (SPY, "PYTH.EQUITY.US.SPYUSD", 7),
            ] {
                let market_dir = root.join(format!("market_data/pyth/events/{id}"));
                let files = segment_files(&market_dir);
                assert!(!files.is_empty(), "{id}");
                assert_eq!(
                    files.iter().map(|f| segment_rows(f)).sum::<usize>(),
                    20,
                    "every tick once"
                );
                let definition: MarketDefinition = segment_definition(files.last().unwrap());
                assert_eq!(definition.instrument, name);

                let envelopes = crate::test_env::captured_envelopes(&payloads, name, 20);
                let sequences: Vec<_> = envelopes
                    .iter()
                    .map(|e| e.meta.publisher_sequence)
                    .collect();
                assert_eq!(
                    sequences,
                    (0..20u64).map(Some).collect::<Vec<_>>(),
                    "{name}: every tick's sequence is published, carried-forward ones too"
                );
                let live: Vec<MarketDataPacket> =
                    envelopes.into_iter().filter_map(|e| e.packet).collect();
                assert_eq!(live.len(), fresh, "{name}");
                if id == SPY {
                    let last = live.last().unwrap().updates()[0]
                        .as_book_snapshot()
                        .unwrap();
                    assert!(
                        last.bids.is_empty() && last.asks.is_empty(),
                        "closed: cleared"
                    );
                }

                let replayed =
                    crate::test_env::replay_recent(&root.join("market_data"), name).unwrap();
                assert_eq!(live, replayed, "{name}: live equals replay");
            }
        },
    );
}

/// The recorder as `run_from_env` runs it, minus the archive lock, which a
/// process takes once: a test that restarts the recorder runs it twice.
async fn run_without_the_archive_lock() -> Result<()> {
    let config = Config::from_env().await?;
    App::new(config, parse_event_schema()?)?.run().await
}

/// A restart within one window splits it where data is missing, as a
/// live-only source must: the first run's segment ends where it stopped, the
/// second's starts where the restart began, and no tick is in both.
#[test]
fn a_restart_within_a_window_ends_one_segment_and_starts_another() {
    let runtime = runtime();
    let mut batches = live_batches(20);
    let later = batches.split_off(10);
    let first = fake_endpoint(&runtime, Script::SendThenClose(batches));
    let second = fake_endpoint(&runtime, Script::SendThenClose(later));
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_restart",
        &[json!({"pyth_lazer_id": XAU}), json!({"pyth_lazer_id": SPY})],
        &live_vars(&first.url, &rest, None),
        |root| {
            let market_dir = root.join(format!("market_data/pyth/events/{XAU}"));
            run_until_done(&runtime, run_without_the_archive_lock).unwrap_err();
            let before = segment_files(&market_dir);
            // SAFETY: `with_pyth_env` holds the environment lock.
            unsafe { std::env::set_var("PYTH_PRO_WS_URLS", &second.url) };
            run_until_done(&runtime, run_without_the_archive_lock).unwrap_err();
            let after = segment_files(&market_dir);

            let added: Vec<_> = after.iter().filter(|f| !before.contains(f)).collect();
            assert!(!before.is_empty() && !added.is_empty(), "{after:?}");
            let rows = |files: &[&std::path::PathBuf]| -> usize {
                files.iter().map(|f| segment_rows(f)).sum()
            };
            assert_eq!(rows(&before.iter().collect::<Vec<_>>()), 10);
            assert_eq!(rows(&added), 10);
            // Names are `<start>_<stop>`: the first run's last segment stops
            // no later than the restart's first one starts.
            let bounds = |file: &std::path::PathBuf| -> (i64, i64) {
                let stem = file.file_stem().unwrap().to_str().unwrap();
                let (start, stop) = stem.split_once('_').unwrap();
                (start.parse().unwrap(), stop.parse().unwrap())
            };
            let stopped = before.iter().map(|f| bounds(f).1).max().unwrap();
            let restarted = added.iter().map(|f| bounds(f).0).min().unwrap();
            assert!(stopped <= restarted, "{before:?} then {added:?}");
        },
    );
}

/// Windows close by the local clock but ticks are filed by Pyth's time. A
/// tick stamped before a boundary that arrives within the grace goes in its
/// window; one that arrives after the window closed is dropped and counted,
/// not reopened into a second file of a finalized window.
#[test]
fn a_tick_late_for_its_window_is_kept_within_the_grace_and_dropped_after() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_late_tick",
        &[json!({"pyth_lazer_id": XAU})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("SEGMENT_SECONDS", Some("60")),
        ],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let mut app = App::new(config, parse_event_schema().unwrap()).unwrap();
            let minute: i64 = 60_000_000_000;
            let boundary = (app.recording_start_ns / minute + 1) * minute;
            let grace = LATE_TICK_GRACE.as_nanos() as i64;
            let at = |ts| tick(ts, Some(ts), Some(2_649_900), Some(2_650_100));

            app.take(at(boundary - 3_000_000)).unwrap();
            // Within the grace the first window stays open.
            app.close_expired_writers(boundary + grace / 2).unwrap();
            app.take(at(boundary - 2_000_000)).unwrap();
            // Past it, the first window is closed and its ticks refused:
            // reopening it would make a second file of the window, which
            // fails to finalize when the next window's tick closes it.
            app.close_expired_writers(boundary + grace + 1).unwrap();
            app.take(at(boundary - 1_000_000)).unwrap();
            app.take(at(boundary + 1_000_000)).unwrap();
            assert_eq!(app.late_ticks, 1);
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let files = segment_files(&root.join(format!("market_data/pyth/events/{XAU}")));
            let rows: Vec<usize> = files.iter().map(|f| segment_rows(f)).collect();
            assert_eq!(rows, vec![2, 1], "{files:?}");
        },
    );
}

#[test]
fn a_refused_subscription_ends_the_recorder_with_the_feed() {
    let runtime = runtime();
    let refusing = fake_endpoint(&runtime, Script::Refuse);
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_refused",
        &[json!({"pyth_lazer_id": XAU})],
        &live_vars(&refusing.url, &rest, None),
        |_| {
            let error = format!("{:#}", run_until_done(&runtime, run_from_env).unwrap_err());
            assert!(error.contains("price feed 346 not entitled"), "{error}");
        },
    );
}

#[test]
fn a_connection_may_be_silent_for_ten_intervals_and_at_least_ten_seconds() {
    use monte_venues::pyth::Channel;
    let floor = std::time::Duration::from_secs(10);
    let limit = |channel| super::silence_limit(channel, floor).as_millis();
    assert_eq!(limit(Channel::FixedRate50Ms), 10_000);
    assert_eq!(limit(Channel::FixedRate200Ms), 10_000);
    assert_eq!(limit(Channel::FixedRate1000Ms), 10_000);
    assert_eq!(limit(Channel::RealTime), 10_000);
    let short = std::time::Duration::from_millis(100);
    assert_eq!(
        super::silence_limit(Channel::FixedRate200Ms, short).as_millis(),
        2_000
    );
    assert_eq!(
        super::silence_limit(Channel::FixedRate50Ms, short).as_millis(),
        500
    );
}

/// A connection that confirms the subscription and then delivers nothing
/// ends the recorder, rather than leaving it hung or short of a connection.
#[test]
fn a_connection_that_goes_silent_ends_the_recorder() {
    let runtime = runtime();
    let silent = fake_endpoint(&runtime, Script::Hold);
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_silent",
        &[json!({"pyth_lazer_id": XAU})],
        &live_vars(&silent.url, &rest, None),
        |_| {
            let error = format!("{:#}", run_until_done(&runtime, run_from_env).unwrap_err());
            assert!(error.contains("delivered nothing"), "{error}");
        },
    );
}

/// An endpoint that accepts the connection but never answers the websocket
/// handshake ends the recorder instead of hanging its start.
#[test]
fn an_endpoint_that_never_opens_ends_the_recorder() {
    let runtime = runtime();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}/v1/stream", listener.local_addr().unwrap());
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_never_opens",
        &[json!({"pyth_lazer_id": XAU})],
        &live_vars(&url, &rest, None),
        |_| {
            let error = format!("{:#}", run_until_done(&runtime, run_from_env).unwrap_err());
            assert!(error.contains("did not open"), "{error}");
        },
    );
    drop(listener);
}

/// With one endpoint down the recorder starts on the others, and records
/// every tick they send.
#[test]
fn the_recorder_starts_when_one_endpoint_is_down() {
    let runtime = runtime();
    let open = fake_endpoint(&runtime, Script::SendThenClose(live_batches(10)));
    let down = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let urls = format!("ws://{}/v1/stream,{}", down.local_addr().unwrap(), open.url);
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_one_down",
        &[json!({"pyth_lazer_id": XAU}), json!({"pyth_lazer_id": SPY})],
        &live_vars(&urls, &rest, None),
        |root| {
            // It ends when the endpoint it recorded from closes.
            let error = format!("{:#}", run_until_done(&runtime, run_from_env).unwrap_err());
            assert!(!error.contains("did not open"), "{error}");
            let files = segment_files(&root.join(format!("market_data/pyth/events/{XAU}")));
            let rows: usize = files.iter().map(|f| segment_rows(f)).sum();
            assert_eq!(rows, 10, "{files:?}");
        },
    );
    drop(down);
}

/// A restart on another channel would mix two tick rates in one market's
/// directory; the recorder refuses it, as a backfill does.
#[test]
fn the_recorder_refuses_a_channel_its_archive_was_recorded_on() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_record_channel",
        &[json!({"pyth_lazer_id": SPY})],
        &[("PYTH_PRO_REST_URL", Some(rest.as_str()))],
        |root| {
            let mut definition = monte_venues::pyth::resolve(
                &[SPY],
                &serde_json::from_value::<Vec<monte_venues::pyth::CatalogueFeed>>(catalogue_json())
                    .unwrap(),
                monte_venues::pyth::Channel::FixedRate50Ms,
            )
            .unwrap()
            .remove(0);
            definition.channel = "fixed_rate@50ms".to_owned();
            crate::replay::recorded_markets::write_segment(
                &root.join("market_data/pyth/events/1398/2024/12/01/1_2.avro"),
                &serde_json::to_value(&definition).unwrap(),
            );
            let config = runtime.block_on(Config::from_env()).unwrap();
            let error = App::new(config, parse_event_schema().unwrap())
                .err()
                .expect("a channel other than the recorded one");
            assert!(
                format!("{error:#}").contains("refusing to record it on"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn an_unconfirmed_subscription_ends_the_recorder() {
    let runtime = runtime();
    let ignoring = fake_endpoint(&runtime, Script::Ignore);
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_unconfirmed",
        &[json!({"pyth_lazer_id": XAU})],
        &live_vars(&ignoring.url, &rest, None),
        |_| {
            let error = format!("{:#}", run_until_done(&runtime, run_from_env).unwrap_err());
            assert!(
                error.contains("did not confirm the subscription"),
                "{error}"
            );
        },
    );
}

#[test]
fn a_refused_key_ends_the_recorder_without_printing_it() {
    let runtime = runtime();
    let endpoint = fake_endpoint(&runtime, Script::Hold);
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    let mut vars = live_vars(&endpoint.url, &rest, None);
    vars.push(("PYTH_PRO_API_KEY", Some("wrong-key")));
    with_pyth_env(
        "pyth_bad_key",
        &[json!({"pyth_lazer_id": XAU})],
        &vars,
        |_| {
            let error = format!("{:#}", run_until_done(&runtime, run_from_env).unwrap_err());
            assert!(error.contains("HTTP 401"), "{error}");
            assert!(!error.contains("wrong-key"), "{error}");
        },
    );
}

#[test]
fn a_tick_from_before_the_startup_window_is_dropped() {
    let runtime = runtime();
    let rest = fake_rest(&runtime, |_| (500, json!(null)));
    with_pyth_env(
        "pyth_prior_window",
        &[json!({"pyth_lazer_id": XAU})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest.as_str())),
            ("SEGMENT_SECONDS", Some("60")),
        ],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let mut app = App::new(config, parse_event_schema().unwrap()).unwrap();
            let minute: i64 = 60_000_000_000;
            let window_start = app.recording_start_ns.div_euclid(minute) * minute;
            let at = |ts| tick(ts, Some(ts), Some(2_649_900), Some(2_650_100));

            // A tick from the previous UTC window must not enter the startup segment.
            app.take(at(window_start - 200_000_000)).unwrap();
            assert_eq!(app.late_ticks, 1);
            // A tick inside the current UTC window is archived normally.
            app.take(at(window_start + 200_000_000)).unwrap();
            assert_eq!(app.late_ticks, 1);
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let files = segment_files(&root.join(format!("market_data/pyth/events/{XAU}")));
            assert_eq!(files.len(), 1, "{files:?}");
            assert_eq!(segment_rows(&files[0]), 1);
        },
    );
}

#[test]
fn a_backfill_filters_out_of_range_rows_and_refuses_repeated_cursor() {
    let runtime = runtime();
    let base_ns: i64 = 1_733_011_800_000_000_000;
    let end_ns = base_ns + 60_000_000_000;
    let base_us = base_ns / 1000;
    let end_us = end_ns / 1000;
    let start = base_ns.to_string();
    let end = end_ns.to_string();

    // 1. Out-of-range rows (< write_start_ns or >= write_end_ns) are ignored.
    let rest_oob = fake_rest(&runtime, move |_| {
        (
            200,
            json!({
                "data": [
                    {
                        "price_feed_id": XAU,
                        "publish_time": base_us - 200_000,
                        "price": "2650000",
                        "best_bid_price": "2649900",
                        "best_ask_price": "2650100",
                        "exponent": -3,
                        "confidence": "100",
                        "publisher_count": 10,
                        "market_session": "regular",
                        "feed_update_timestamp": base_us - 200_000,
                        "update_market_session": "regular"
                    },
                    {
                        "price_feed_id": XAU,
                        "publish_time": base_us + 200_000,
                        "price": "2650000",
                        "best_bid_price": "2649900",
                        "best_ask_price": "2650100",
                        "exponent": -3,
                        "confidence": "100",
                        "publisher_count": 10,
                        "market_session": "regular",
                        "feed_update_timestamp": base_us + 200_000,
                        "update_market_session": "regular"
                    },
                    {
                        "price_feed_id": XAU,
                        "publish_time": end_us,
                        "price": "2650000",
                        "best_bid_price": "2649900",
                        "best_ask_price": "2650100",
                        "exponent": -3,
                        "confidence": "100",
                        "publisher_count": 10,
                        "market_session": "regular",
                        "feed_update_timestamp": end_us,
                        "update_market_session": "regular"
                    }
                ]
            }),
        )
    });
    with_pyth_env(
        "pyth_backfill_oob",
        &[json!({"pyth_lazer_id": XAU})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest_oob.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
        ],
        |root| {
            runtime.block_on(run_backfill_from_env()).unwrap();
            let files = segment_files(&root.join(format!("market_data/pyth/events/{XAU}")));
            assert_eq!(files.len(), 1, "{files:?}");
            assert_eq!(segment_rows(&files[0]), 1);
        },
    );

    // 2. A repeated pagination cursor fails loudly instead of looping forever.
    let rest_loop = fake_rest(&runtime, move |_| {
        (200, json!({"data": [], "next": "stuck"}))
    });
    with_pyth_env(
        "pyth_backfill_cursor_loop",
        &[json!({"pyth_lazer_id": XAU})],
        &[
            ("PYTH_PRO_REST_URL", Some(rest_loop.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
        ],
        |_| {
            let error = format!(
                "{:#}",
                runtime.block_on(run_backfill_from_env()).unwrap_err()
            );
            assert!(error.contains("repeated cursor"), "{error}");
        },
    );
}
