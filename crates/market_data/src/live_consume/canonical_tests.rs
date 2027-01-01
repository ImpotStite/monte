//! The hand-read envelope parse gives exactly what serde's parse gives, and
//! takes what the exchange recorders publish.
use super::{
    canonical, parse_venue_envelope, parse_venue_envelope_in_two_passes, unix_time_ms,
    venue_envelope,
};
use crate::live_publish::{
    LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate, LiveSide, encode_envelope,
};
use rand::{Rng, SeedableRng, rngs::StdRng};

/// Whether the hand-read parse takes `payload`, after checking that what it
/// gives is what serde's parse gives.
///
/// An envelope with no timestamp is stamped with the wall clock's millisecond,
/// so a mismatch while the clock ticked over is retried rather than failed.
fn hand_read_matches_serde(payload: &[u8]) -> bool {
    let text = String::from_utf8_lossy(payload);
    loop {
        let start_ms = unix_time_ms();
        let serde = format!("{:?}", parse_venue_envelope_in_two_passes(payload));
        let one_pass = format!("{:?}", parse_venue_envelope(payload));
        let hand_read = canonical::parse_envelope(payload)
            .map(|hand_read| format!("{:?}", venue_envelope(hand_read, None)));
        let matches = one_pass == serde && hand_read.as_ref().is_none_or(|h| *h == serde);
        if !matches && unix_time_ms() != start_ms {
            continue;
        }
        assert_eq!(one_pass, serde, "{text}");
        let Some(hand_read) = hand_read else {
            return false;
        };
        assert_eq!(hand_read, serde, "{text}");
        return true;
    }
}

fn envelope(updates: &str) -> Vec<u8> {
    format!(
        r#"{{"schema_version":1,"feed_id":"BINANCE.BTCUSDTP.default","exchange":"BINANCE","instrument":"BTCUSDTP","market_type":"usdm","channel":"default","publisher_sequence":7,"publisher_session_id":"s","packet_type":"Data","event_ts_ns":10,"received_ts_ns":11,"normalized_ts_ns":10,"source":{{"source_sequence":12}},"updates":[{updates}],"published_ts_ns":13}}"#
    )
    .into_bytes()
}

#[test]
fn envelope_keeps_source_sequence_separate_from_publisher_and_trade_ids() {
    let payload =
        envelope(r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":17,"type":"Trade"}"#);
    for parsed in [
        parse_venue_envelope(&payload),
        parse_venue_envelope_in_two_passes(&payload),
    ] {
        let meta = parsed.unwrap().unwrap().meta;
        assert_eq!(meta.publisher_sequence, Some(7));
        assert_eq!(meta.source_sequence, Some(12));
    }
}

/// Every shape the exchange recorders write is read by hand, alone and
/// together; every other spelling, including ones serde reads the same, goes
/// to serde.
#[test]
fn only_the_recorders_exact_shapes_are_read_by_hand() {
    let hand_read = [
        r#"{"price":60338.51,"qty_after":0.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1000,"qty_after":16.827,"side":"sell","type":"BookDelta"}"#,
        r#"{"price":0.5,"qty_after":0,"side":"sell","type":"BookDelta"}"#,
        r#"{"price":2250.89,"qty_after":9.5e-6,"side":"sell","type":"BookDelta"}"#,
        r#"{"price":1e2,"qty_after":1.0E+2,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":61184.0,"quantity":0.001,"side":"sell","trade_id":"8329014380","type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":"968276e7-8659-50bb-8be5-aff517886704","type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":17,"type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","type":"Trade"}"#,
        r#"{"asks":[{"price":61175.0,"quantity":1.236},{"price":61175.1,"quantity":0.001}],"bids":[{"price":61174.9,"quantity":4.366}],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"order_count":3,"price":2.0,"quantity":1}],"bids":[{"order_count":4294967295,"price":1,"quantity":3.5}],"type":"BookSnapshot"}"#,
        r#"{"asks":[],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"message":"event","type":"Status"}"#,
        r#"{"message":"bbo","type":"Status"}"#,
        r#"{"message":"","type":"Status"}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":1.75}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":-0.5}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":0}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":-0.0}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":-9.5e-6}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":null}"#,
        r#"{"key":"alpha_bps","type":"Scalar"}"#,
        r#"{"key":"","type":"Scalar","value":0.0}"#,
        r#"{"type":"RowBoundary"}"#,
    ];
    let to_serde = [
        // Spellings serde reads the same.
        r#"{"price":1.0, "qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"qty_after":2.0,"price":1.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"Buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"bid","type":"BookDelta"}"#,
        r#"{"price":1e23,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":5e-324,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":-1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":-0.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"qty_before":1.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"level":1,"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"bookdelta"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":"a\"b","type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":"é","type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":null,"type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":-1,"type":"Trade"}"#,
        r#"{"asks":[{"price":1.0,"quantity":2.0,"order_count":1}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"bids":[],"asks":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[ ],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"price":2.0,"quantity":1.0}],"bids":[],"recorder":true,"type":"BookSnapshot"}"#,
        r#"{"type":"MarketDataUpdate","update":{}}"#,
        // Spellings serde reads differently or rejects.
        r#"{"price":"1.0","qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":01.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":.5,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"middle","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta","venue":"x"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","trade_id":"a\qb","type":"Trade"}"#,
        r#"{"asks":[{"order_count":4294967296,"price":1.0,"quantity":2.0}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"order_count":1.0,"price":1.0,"quantity":2.0}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[],"bids":[],"recorder":"yes","type":"BookSnapshot"}"#,
        r#"{"asks":[],"type":"BookSnapshot"}"#,
        r#"{"type":"Status","message":"hi"}"#,
        r#"{"message":"a\"b","type":"Status"}"#,
        r#"{"message":"é","type":"Status"}"#,
        r#"{"message":1,"type":"Status"}"#,
        r#"{"type":"Scalar","key":"alpha_bps","value":1.75}"#,
        r#"{"key":"a\"b","type":"Scalar","value":1.0}"#,
        r#"{"key":"é","type":"Scalar","value":1.0}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":"1.5"}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":-1e23}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":+1.0}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":--1.0}"#,
        r#"{"key":"alpha_bps","type":"Scalar","value":1.0,"extra":0}"#,
        r#"{"type":"rowboundary"}"#,
        r#"{"type":"RowBoundary","message":"x"}"#,
        r#"{"message":"x","type":"RowBoundary"}"#,
        r#"{}"#,
        r#"7"#,
    ];
    let flat = hand_read[0];
    for update in hand_read {
        assert!(hand_read_matches_serde(&envelope(update)), "{update}");
        assert!(
            hand_read_matches_serde(&envelope(&format!("{update},{flat}"))),
            "{update}"
        );
    }
    for update in to_serde {
        assert!(!hand_read_matches_serde(&envelope(update)), "{update}");
        assert!(
            !hand_read_matches_serde(&envelope(&format!("{flat},{update}"))),
            "{update}"
        );
    }
    assert!(hand_read_matches_serde(&envelope(&hand_read.join(","))));
    assert!(hand_read_matches_serde(&envelope("")));
}

/// The header is serde's whatever it holds, and anything about the envelope
/// around the updates that is not plain sends the whole envelope to serde.
#[test]
fn the_header_is_serdes_and_anything_unusual_goes_to_serde() {
    let delta = r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#;
    for payload in [
        format!(r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":[{delta}]}}"#),
        format!(
            r#"{{"updates":[{delta}],"exchange":"BINANCE","instrument":"BTCUSDTP","publisher_sequence":"8","note":{{"a":[1,"]",{{"updates":[]}}],"b":"\"updates\":["}}}}"#
        ),
        format!(r#"{{"packet_type":"Heartbeat","updates":[{delta}]}}"#),
        format!(r#"{{"exchange":"BINANCE","updates":[{delta}]}}"#),
        format!(
            r#"{{"exchange":"BINANCE","note":"x,\"updates\":[]}}","instrument":"BTCUSDTP","flags":[true,false,null,-1.5e3],"updates":[{delta}]}}"#
        ),
    ] {
        assert!(hand_read_matches_serde(payload.as_bytes()), "{payload}");
    }
    // `updates` with its `a` escaped, which serde reads as `updates`.
    let backslash = char::from(92u8);
    let escaped_key = format!("upd{backslash}u0061tes");
    for payload in [
        format!(r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":[{delta}]}} "#),
        format!(r#" {{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":[{delta}]}}"#),
        format!(
            r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":[{delta}],"updates":[]}}"#
        ),
        format!(
            r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":[],"updates":[{delta}]}}"#
        ),
        format!(
            r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","{escaped_key}":[],"updates":[{delta}]}}"#
        ),
        format!(r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","{escaped_key}":[{delta}]}}"#),
        format!(r#"{{"exchange": "BINANCE","note": "x,","updates":[{delta}]}}"#),
        format!(r#"{{"exchange":"BINANCE","flags":[1, 2],"updates":[{delta}]}}"#),
        format!(r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":[{delta}]"#),
        format!(r#"{{"exchange":"BINANCE","instrument":BTCUSDTP,"updates":[{delta}]}}"#),
        format!(
            r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","publisher_sequence":null,"updates":[{delta}]}}"#
        ),
        format!(r#"{{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":{delta}}}"#),
        r#"{"exchange":"BINANCE","instrument":"BTCUSDTP"}"#.to_owned(),
        r#"{"exchange":"BINANCE","instrument":"BTCUSDTP","updates":null}"#.to_owned(),
        "{}".to_owned(),
        "not json".to_owned(),
    ] {
        assert!(!hand_read_matches_serde(payload.as_bytes()), "{payload}");
    }
}

/// A number read by hand is exactly, to the bit, the one serde reads, or is
/// left to serde.
#[test]
fn numbers_read_by_hand_are_serdes_to_the_bit() {
    let mut rng = StdRng::seed_from_u64(7);
    let digits = |rng: &mut StdRng, count: usize| -> String {
        (0..count)
            .map(|_| char::from(b'0' + rng.random_range(0..10u8)))
            .collect()
    };
    let mut numbers: Vec<String> = [
        "0",
        "0.0",
        "1",
        "0.1",
        "0.3",
        "61174.9",
        "1705.59",
        "9007199254740993",
        "9007199254740993.0",
        "27884.653331999998",
        "18446744073709551615",
        "18446744073709551616",
        "1844674407370955161.5",
        "0.0000000000000000000001",
        "0.00000000000000000000001",
        "123456789012345678.9",
        "4.35",
        "9.5e-6",
        "1e22",
        "1e23",
        "1.5e-30",
        "123.456e-19",
        "123.456e-20",
        "0e5",
        "1E+0",
        "18446744073709551615e-22",
        "0.001",
    ]
    .iter()
    .map(|number| number.to_string())
    .collect();
    let literal_count = numbers.len();
    for _ in 0..2_500 {
        let integer_digits = rng.random_range(1..=20);
        let mut number = digits(&mut rng, integer_digits);
        if number.len() > 1 && rng.random_bool(0.9) {
            number = number.trim_start_matches('0').to_owned();
            if number.is_empty() {
                number.push('0');
            }
        }
        if rng.random_bool(0.8) {
            let fraction_digits = rng.random_range(1..=24);
            number = format!("{number}.{}", digits(&mut rng, fraction_digits));
        }
        if rng.random_bool(0.3) {
            let sign = ["", "+", "-"][rng.random_range(0..3)];
            let e = ["e", "E"][rng.random_range(0..2)];
            number = format!("{number}{e}{sign}{}", rng.random_range(0..30));
        }
        numbers.push(number);
    }
    // What the recorders write: the shortest text that reads back as the
    // same float.
    for _ in 0..20_000 {
        let value: f64 = rng.random_range(0.0..100_000.0);
        let rounded = (value * 10f64.powi(rng.random_range(0..9))).round()
            / 10f64.powi(rng.random_range(0..9));
        let tiny = rounded / 10f64.powi(rng.random_range(5..12));
        numbers.push(serde_json::to_string(&value).unwrap());
        numbers.push(serde_json::to_string(&rounded).unwrap());
        numbers.push(serde_json::to_string(&tiny).unwrap());
    }
    let mut taken = 0;
    for (idx, number) in numbers.iter().enumerate() {
        let hand = canonical::parse_number(number.as_bytes());
        if let Some(hand_value) = hand {
            let serde_value: f64 = serde_json::from_str(number)
                .unwrap_or_else(|err| panic!("serde rejected {number:?} accepted by hand: {err}"));
            assert_eq!(hand_value.to_bits(), serde_value.to_bits(), "{number}");
            taken += 1;
        }
        // Also verify full envelope framing on all edge-case literals and a
        // representative stride of random numbers.
        if idx < literal_count || idx % 250 == 0 {
            let update = format!(
                r#"{{"asks":[{{"price":{number},"quantity":{number}}}],"bids":[],"type":"BookSnapshot"}},{{"price":{number},"qty_after":{number},"side":"buy","type":"BookDelta"}}"#
            );
            assert_eq!(
                hand_read_matches_serde(&envelope(&update)),
                hand.is_some(),
                "{number}"
            );
        }
    }
    // Nearly every number a recorder writes, and most of the rest.
    assert!(
        taken * 10 > numbers.len() * 7,
        "{taken} of {}",
        numbers.len()
    );
}

/// Every envelope of a recorded live stream, one JSON envelope a line, named
/// by `CAPTURE`. Run with `CAPTURE=<file> cargo test -p monte-market-data
/// --release hand_read_parse_matches_on_a_capture -- --ignored --nocapture`.
#[test]
#[ignore]
fn hand_read_parse_matches_on_a_capture() {
    let path = std::env::var("CAPTURE").expect("CAPTURE names a capture file");
    let text = std::fs::read_to_string(path).unwrap();
    let (mut envelopes, mut hand_read) = (0, 0);
    for line in text.lines() {
        envelopes += 1;
        hand_read += usize::from(hand_read_matches_serde(line.as_bytes()));
    }
    eprintln!("{envelopes} envelopes parse the same; {hand_read} were read by hand");
}

/// What the recorders publish is read by hand, whatever its values.
#[test]
fn what_the_recorders_publish_is_read_by_hand() {
    let mut rng = StdRng::seed_from_u64(11);
    let level = |rng: &mut StdRng| LiveBookLevel {
        price: (rng.random_range(1.0..100_000.0f64) * 100.0).round() / 100.0,
        quantity: (rng.random_range(0.0..50.0f64) * 1000.0).round() / 1000.0,
        order_count: rng.random_bool(0.3).then(|| rng.random_range(0..1000)),
    };
    for round in 0..200 {
        let side = |rng: &mut StdRng| match rng.random_bool(0.5) {
            true => LiveSide::Buy,
            false => LiveSide::Sell,
        };
        let updates = match round % 2 {
            0 => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: (0..rng.random_range(0..200))
                    .map(|_| level(&mut rng))
                    .collect(),
                asks: (0..rng.random_range(0..200))
                    .map(|_| level(&mut rng))
                    .collect(),
            }],
            _ => (0..rng.random_range(1..50))
                .map(|n| match n % 4 {
                    0 => LiveMarketDataUpdate::Trade {
                        side: side(&mut rng),
                        price: level(&mut rng).price,
                        quantity: level(&mut rng).quantity,
                        trade_id: rng.random_bool(0.8).then(|| format!("{n}-{round}")),
                    },
                    3 => LiveMarketDataUpdate::RowBoundary,
                    _ => LiveMarketDataUpdate::BookDelta {
                        side: side(&mut rng),
                        price: level(&mut rng).price,
                        qty_before: None,
                        qty_after: level(&mut rng).quantity,
                        level: None,
                    },
                })
                .collect(),
        };
        let payload = encode_envelope(
            LiveEnvelopeMeta::new("binance", "BTCUSDTP", round, "session-1", 11, 12),
            updates,
        );
        assert!(
            hand_read_matches_serde(&payload),
            "{}",
            String::from_utf8_lossy(&payload)
        );
    }
}

/// Serde parsing a flat recorder shape is reported, and anything the hand
/// reader is not meant to take is not.
#[test]
fn only_flat_shapes_left_to_serde_count_as_unexpected_fallbacks() {
    let unexpected = |updates: &str| {
        let payload = envelope(updates);
        let envelope = serde_json::from_slice(&payload).unwrap();
        canonical::is_unexpected_fallback(&envelope)
    };
    // A delta with an optional field the recorders do not write today.
    assert!(unexpected(
        r#"{"price":1.0,"qty_after":2.0,"qty_before":1.0,"side":"buy","type":"BookDelta"}"#
    ));
    assert!(unexpected(
        r#"{"price":1.0, "qty_after":2.0,"side":"buy","type":"BookDelta"}"#
    ));
    assert!(!unexpected(r#"{"type":"Status","message":"bbo"}"#));
    assert!(!unexpected(
        r#"{"type":"Status","message":"bbo"},{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#
    ));
    assert!(!unexpected(""));
}

/// A feed's first fallback is reported, later ones at most once an interval
/// with the count in between, and each feed on its own.
#[test]
fn fallbacks_are_reported_once_per_interval_per_feed() {
    let mut reports = canonical::FallbackReports {
        last: Default::default(),
    };
    let start = std::time::Instant::now();
    let interval = canonical::FALLBACK_REPORT_INTERVAL;
    assert_eq!(reports.due("a", start), Some(0));
    assert_eq!(reports.due("b", start), Some(0));
    assert_eq!(reports.due("a", start + interval / 2), None);
    assert_eq!(reports.due("a", start + interval / 2), None);
    assert_eq!(reports.due("a", start + interval), Some(2));
    assert_eq!(reports.due("a", start + interval), None);
    assert_eq!(reports.due("b", start + interval), Some(0));
}

/// An envelope of two rows' deltas with `LiveBatcher`'s `RowBoundary`
/// between them stays on the canonical fast path and splits the deltas into
/// level batches as serde does.
#[test]
fn two_rows_deltas_stay_two_level_batches_on_the_fast_path() {
    let delta = |price: f64, qty_after: f64| LiveMarketDataUpdate::BookDelta {
        side: LiveSide::Buy,
        price,
        qty_before: None,
        qty_after,
        level: None,
    };
    let updates = vec![
        delta(100.0, 1.5),
        delta(100.5, 2.5),
        LiveMarketDataUpdate::RowBoundary,
        delta(101.0, 3.5),
    ];
    let payload = encode_envelope(
        LiveEnvelopeMeta::new("binance", "BTCUSDTP", 42, "session-1", 100, 101),
        updates,
    );

    assert!(
        hand_read_matches_serde(&payload),
        "batched multi-delta envelope fell back to serde: {}",
        String::from_utf8_lossy(&payload)
    );

    let fast_parsed = venue_envelope(canonical::parse_envelope(&payload).unwrap(), None)
        .unwrap()
        .unwrap();
    let serde_parsed = parse_venue_envelope_in_two_passes(&payload)
        .unwrap()
        .unwrap();
    assert_eq!(fast_parsed.packet, serde_parsed.packet);
    let packet = fast_parsed.packet.expect("packet");
    // The row boundary keeps the two rows' deltas two level batches.
    assert_eq!(packet.updates().len(), 2);

    // An envelope of only a row boundary stays on the fast path and gives
    // no packet.
    let boundary_only = encode_envelope(
        LiveEnvelopeMeta::new("binance", "BTCUSDTP", 43, "session-1", 102, 103),
        vec![LiveMarketDataUpdate::RowBoundary],
    );
    assert!(hand_read_matches_serde(&boundary_only));
    let parsed_boundary = venue_envelope(canonical::parse_envelope(&boundary_only).unwrap(), None)
        .unwrap()
        .unwrap();
    assert!(parsed_boundary.packet.is_none());
}

/// Canonical `Scalar` envelopes emitted by `live_publish` (positive, negative,
/// zero, scientific notation, `null`, and omitted `value`) stay on the
/// hand-read fast path and match serde's output bit-for-bit.
#[test]
fn canonical_scalar_envelopes_parse_on_fast_path_and_match_serde() {
    let signed_literals = [
        "0",
        "-0",
        "0.0",
        "-0.0",
        "-0e5",
        "1",
        "-1",
        "1.75",
        "-0.5",
        "-9.5e-6",
        "-1.25E+12",
        "-9007199254740993",
        "-9223372036854775808",
        "-9223372036854775807",
        "-18446744073709551615",
        "18446744073709551615",
        "-18446744073709551615e-22",
        "-1e22",
    ];
    for literal in signed_literals {
        let hand = canonical::parse_signed_number(literal.as_bytes())
            .unwrap_or_else(|| panic!("expected fast path to accept {literal}"));
        let serde_val: f64 = serde_json::from_str(literal).unwrap();
        assert_eq!(hand.to_bits(), serde_val.to_bits(), "{literal}");
        let update = format!(r#"{{"key":"sig","type":"Scalar","value":{literal}}}"#);
        assert!(hand_read_matches_serde(&envelope(&update)), "{literal}");
    }
    for rejected in [
        "-1e23",
        "-18446744073709551616",
        "+1.0",
        "--1.0",
        "-01",
        "-.5",
    ] {
        assert!(
            canonical::parse_signed_number(rejected.as_bytes()).is_none(),
            "expected {rejected} to fall back to serde"
        );
    }

    // Encoded via `live_publish::encode_envelope` (finite, negative, zero, None, NaN -> null).
    let payload = encode_envelope(
        LiveEnvelopeMeta::new("ext_model", "BTCUSDT", 5, "session-1", 100, 101),
        vec![
            LiveMarketDataUpdate::Scalar {
                key: "positive".to_owned(),
                value: Some(1.75),
            },
            LiveMarketDataUpdate::Scalar {
                key: "negative".to_owned(),
                value: Some(-0.5),
            },
            LiveMarketDataUpdate::Scalar {
                key: "zero".to_owned(),
                value: Some(0.0),
            },
            LiveMarketDataUpdate::Scalar {
                key: "invalid_omitted".to_owned(),
                value: None,
            },
            LiveMarketDataUpdate::Scalar {
                key: "invalid_nan".to_owned(),
                value: Some(f64::NAN),
            },
        ],
    );
    assert!(
        hand_read_matches_serde(&payload),
        "live_publish scalar envelope fell back to serde: {}",
        String::from_utf8_lossy(&payload)
    );
    // Standalone `parse_updates` also parses canonical wire arrays directly.
    let wire_json = crate::live_publish::encode_live_updates(&[
        LiveMarketDataUpdate::Scalar {
            key: "alpha".to_owned(),
            value: Some(-1.25e-4),
        },
        LiveMarketDataUpdate::Scalar {
            key: "beta".to_owned(),
            value: None,
        },
    ])
    .unwrap();
    assert!(
        canonical::parse_updates(wire_json.as_bytes(), false).is_some(),
        "expected canonical::parse_updates to accept {wire_json}"
    );
    // Non-canonical key-order Scalar falls back to serde without flagging an unexpected fallback.
    let non_canonical = envelope(r#"{"type":"Scalar","key":"alpha","value":1.75}"#);
    let parsed_env = serde_json::from_slice(&non_canonical).unwrap();
    assert!(!canonical::is_unexpected_fallback(&parsed_env));
}
#[test]
fn atlas_source_sequence_trade_id_and_venue_time_match_across_canonical_and_serde() {
    let atlas_env = |source: &str, event_ts: u64, recv_ts: u64, updates: &str| {
        format!(
            r#"{{"schema_version":1,"feed_id":"ATLAS.BTCUSDTP.default","exchange":"ATLAS","instrument":"BTCUSDTP","market_type":"perp","channel":"default","publisher_sequence":7,"publisher_session_id":"s","packet_type":"Data","event_ts_ns":{event_ts},"received_ts_ns":{recv_ts},"normalized_ts_ns":{event_ts},{source}"updates":[{updates}],"published_ts_ns":99}}"#
        )
        .into_bytes()
    };

    // 1. Canonical fast path: BookSnapshot + source_sequence, BookDelta + source_sequence,
    //    Trade with core:<seq>:<idx> trade_id, Trade with non-core trade_id.
    let cases = [
        (
            atlas_env(
                r#""source":{"source_sequence":120},"#,
                1000,
                1080,
                r#"{"asks":[{"price":70300.0,"quantity":1.0}],"bids":[{"price":70200.0,"quantity":2.0}],"type":"BookSnapshot"}"#,
            ),
            Some(120),
            Some(1000),
            true,
        ),
        (
            atlas_env(
                r#""source":{"source_sequence":125},"#,
                1050,
                1130,
                r#"{"price":70300.0,"qty_after":0.5,"side":"sell","type":"BookDelta"}"#,
            ),
            Some(125),
            Some(1050),
            true,
        ),
        (
            atlas_env(
                r#""source":{"source_sequence":null},"#,
                1060,
                1140,
                r#"{"price":70300.0,"quantity":0.2,"side":"buy","trade_id":"core:128:0","type":"Trade"}"#,
            ),
            Some(128),
            Some(1060),
            true,
        ),
        // event_ts_ns == received_ts_ns -> venue_timestamp_ns must be None (matching replay::venue_time).
        (
            atlas_env(
                r#""source":{},"#,
                1200,
                1200,
                r#"{"asks":[],"bids":[],"type":"BookSnapshot"}"#,
            ),
            None,
            None,
            true,
        ),
        // Negative source_sequence falls back to serde and gracefully maps to None.
        (
            atlas_env(
                r#""source":{"source_sequence":-5},"#,
                1070,
                1150,
                r#"{"price":70300.0,"qty_after":0.4,"side":"sell","type":"BookDelta"}"#,
            ),
            None,
            Some(1070),
            false,
        ),
    ];

    for (payload, expected_seq, expected_vts, expect_canonical) in cases {
        assert_eq!(
            canonical::parse_envelope(&payload).is_some(),
            expect_canonical,
            "canonical path mismatch for {}",
            String::from_utf8_lossy(&payload)
        );
        let parsed = parse_venue_envelope(&payload).unwrap().unwrap();
        let two_pass = parse_venue_envelope_in_two_passes(&payload)
            .unwrap()
            .unwrap();
        assert_eq!(parsed.packet, two_pass.packet);
        let updates = parsed.packet.unwrap().into_updates();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].header.source_sequence, expected_seq);
        assert_eq!(updates[0].header.venue_timestamp_ns, expected_vts);
    }

    // Duplicate `source_sequence` key inside `source` must NOT succeed on canonical path
    // (must fall back to serde, which rejects duplicate fields).
    let dup = atlas_env(
        r#""source":{"source_sequence":1,"source_sequence":2},"#,
        1000,
        1080,
        r#"{"price":70300.0,"qty_after":0.5,"side":"sell","type":"BookDelta"}"#,
    );
    assert!(canonical::parse_envelope(&dup).is_none());
    assert!(parse_venue_envelope(&dup).is_err());
    assert!(parse_venue_envelope_in_two_passes(&dup).is_err());
}

/// A trade with a venue time beside deltas stays on the hand-read path, for
/// venues with a trade type of their own too, and any spelling of a whole
/// update gives what serde gives.
#[test]
fn whole_trades_and_the_deltas_beside_them_are_read_by_hand() {
    use monte_feed::{BybitTradeUpdate, MarketDataUpdate, PublicTradeUpdate, TradeUpdate};
    let delta = r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#;
    let entry = |update: &MarketDataUpdate| {
        format!(
            r#"{{"type":"MarketDataUpdate","update":{}}}"#,
            serde_json::to_string(update).unwrap()
        )
    };
    let reads = |entry: &str| {
        let alone = hand_read_matches_serde(&envelope(entry));
        for updates in [
            format!("{entry},{delta}"),
            format!("{delta},{entry}"),
            format!("{delta},{entry},{entry},{delta},{delta}"),
        ] {
            assert_eq!(
                hand_read_matches_serde(&envelope(&updates)),
                alone,
                "{updates}"
            );
        }
        alone
    };
    let trade = |side| TradeUpdate::new(11, side, 61174.9, 0.001);
    let mut plain = Vec::new();
    for instrument in [
        "GATE.BTCUSDTP",
        "DATABENTO.X",
        "XNAS.DBMBO.AAPL",
        "NOWHERE.X",
    ] {
        for side in [monte_core::Side::Buy, monte_core::Side::Sell] {
            let mut update = MarketDataUpdate::trade_update(instrument, trade(side));
            assert!(reads(&entry(&update)));
            update.header.venue_timestamp_ns = Some(10);
            assert!(reads(&entry(&update)));
            plain.push(entry(&update));
            update.header.source_sequence = Some(5);
            assert!(reads(&entry(&update)));
        }
    }
    let mut bybit = MarketDataUpdate::public_trade_update(
        "BYBIT.BTCUSDTP",
        PublicTradeUpdate::Bybit(BybitTradeUpdate {
            trade_update: trade(monte_core::Side::Buy),
            block_trade: None,
            rpi: Some(true),
        }),
    );
    bybit.header.venue_timestamp_ns = Some(10);
    assert!(reads(&entry(&bybit)));

    let plain = &plain[0];
    let edit = |from: &str, to: &str| {
        let edited = plain.replacen(from, to, 1);
        assert_ne!(&edited, plain);
        edited
    };
    // Serde reads these in place.
    for entry in [
        edit(r#""price":61174.9"#, r#""price":-1.0"#),
        edit(r#""price":61174.9"#, r#""price":1e23"#),
        edit(r#""timestamp":11"#, r#""timestamp":12"#),
        edit(r#""source_exchange":"Gate""#, r#""source_exchange":"Okx""#),
        edit(r#""venue_timestamp_ns":10"#, r#""venue_timestamp_ns":null"#),
        edit(
            r#""venue_timestamp_ns":10"#,
            r#""venue_timestamp_ns":10,"later":[1]"#,
        ),
        edit(r#""price":61174.9"#, r#""price": 61174.9"#),
    ] {
        assert!(reads(&entry), "{entry}");
    }
    // These leave the envelope to serde, which rejects some.
    for entry in [
        edit(r#""timestamp_ns":11"#, r#""timestamp_ns":-11"#),
        edit(r#""timestamp_ns":11"#, r#""timestamp_ns":011"#),
        edit(r#""source_exchange":"Gate""#, r#""source_exchange":"Gone""#),
        edit(r#""side":"buy""#, r#""side":"middle""#),
        edit("}}}}}", "}}}}"),
        edit("}}}}}", "}}}}}}"),
        edit("}}}}}", r#"}}}},"extra":1}"#),
        edit("}}}}}", "}}}} }"),
    ] {
        assert!(!reads(&entry), "{entry}");
    }
}

#[test]
fn trade_batches_are_ordered_independently_and_legacy_streams_are_untouched() {
    use monte_engine::{MarketDataUpdatePayload, PublicTradeUpdate};
    let boundary = r#"{"type":"RowBoundary"}"#;
    let trade = |id| {
        format!(
            r#"{{"price":{id}.0,"quantity":1.0,"side":"buy","trade_id":"{id}","trade_ts_ns":10,"type":"Trade"}}"#
        )
    };
    for venue in ["BITGET", "CDC", "EXTENDED"] {
        for (wire, expected) in [
            (
                format!(
                    "{boundary},{},{},{boundary},{},{}",
                    trade(12),
                    trade(9),
                    trade(5),
                    trade(4)
                ),
                vec![9, 12, 4, 5],
            ),
            (format!("{},{}", trade(9), trade(4)), vec![9, 4]),
            (
                format!("{boundary},{},{}", trade(9), trade(4)).replace(r#","trade_ts_ns":10"#, ""),
                vec![9, 4],
            ),
        ] {
            let bytes = String::from_utf8(envelope(&wire))
                .unwrap()
                .replace("BINANCE", venue);
            assert!(hand_read_matches_serde(bytes.as_bytes()));
            let packet = parse_venue_envelope(bytes.as_bytes())
                .unwrap()
                .unwrap()
                .packet
                .unwrap();
            let prices: Vec<_> = packet
                .updates()
                .iter()
                .map(|update| match &update.payload {
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                        t.price as u64
                    }
                    _ => panic!("expected trade"),
                })
                .collect();
            assert_eq!(prices, expected, "{venue}");
        }
    }
}

#[test]
fn crypto_com_batches_correct_both_envelope_times() {
    let trade = |id: &str, ts: i64, price| LiveMarketDataUpdate::TimedTrade {
        side: LiveSide::Buy,
        price,
        quantity: 1.0,
        trade_id: id.into(),
        trade_ts_ns: ts,
    };
    for (a, b, expected) in [
        (trade("9", 8, 1.0), trade("42", 7, 2.0), [2.0, 1.0]),
        (trade("42", 7, 1.0), trade("9", 8, 2.0), [1.0, 2.0]),
        (trade("10", 8, 1.0), trade("9", 8, 2.0), [2.0, 1.0]),
        (trade("b", 8, 1.0), trade("a", 8, 2.0), [2.0, 1.0]),
    ] {
        let wire =
            crate::live_publish::encode_live_updates(&[LiveMarketDataUpdate::RowBoundary, a, b])
                .unwrap();
        let bytes = String::from_utf8(envelope(&wire[1..wire.len() - 1]))
            .unwrap()
            .replace("BINANCE", "CDC");
        assert!(hand_read_matches_serde(bytes.as_bytes()));
        let parsed = parse_venue_envelope(bytes.as_bytes()).unwrap().unwrap();
        assert_eq!(parsed.meta.event_ts_ns, Some(8));
        assert_eq!(parsed.meta.normalized_ts_ns, Some(8));
        let packet = parsed.packet.unwrap();
        let prices: Vec<_> = packet
            .updates()
            .iter()
            .map(|u| u.as_trade_update().unwrap().price)
            .collect();
        assert_eq!(prices, expected);
    }
}
