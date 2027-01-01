//! Cost of parsing a live envelope, the consumer's work per message. Run with
//! `cargo test -p monte-market-data --release envelope_parse_cost -- --ignored --nocapture`.
use super::parse_market_data_envelope;
use crate::live_publish::{
    LiveEnvelopeMeta, encode_envelope, live_updates_from_market_data_updates,
};
use monte_core::Side;
use monte_engine::MarketDataUpdate;
use monte_feed::{BookUpdate, MultiLevelBookUpdate};
use serde_json::Value as JsonValue;
use std::hint::black_box;
use std::time::Instant;

const ITERATIONS: u32 = 200_000;

fn book_delta(levels: usize) -> Vec<u8> {
    let updates = (0..levels)
        .map(|n| {
            let side = if n % 2 == 0 { Side::Buy } else { Side::Sell };
            BookUpdate::new(11, side, 100.0 + n as f64, 1.0, 2.0).with_level(n / 2)
        })
        .collect();
    let update = MarketDataUpdate::multi_level_book_update(
        "HYPERLIQUID.BTC",
        MultiLevelBookUpdate::new(11, updates),
    );
    encode_envelope(
        LiveEnvelopeMeta::new("hyperliquid", "BTC", 7, "session-1", 11, 12),
        live_updates_from_market_data_updates(vec![update]),
    )
}

/// A Binance diff-depth recorder's minute image: a whole book of tens of
/// thousands of levels, in the flat shape exchange recorders publish.
fn book_snapshot(levels_per_side: usize) -> Vec<u8> {
    let side = |sign: f64| {
        (0..levels_per_side)
            .map(|n| {
                format!(
                    r#"{{"price":{:.1},"quantity":{:.3}}}"#,
                    60_000.0 + sign * (0.1 + n as f64 * 0.1),
                    0.001 + (n % 97) as f64 * 0.037
                )
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    format!(
        r#"{{"schema_version":1,"exchange":"BINANCE","instrument":"BTCUSDTP","channel":"default","publisher_sequence":7,"publisher_session_id":"session-1","packet_type":"Data","received_ts_ns":11,"published_ts_ns":12,"updates":[{{"asks":[{}],"bids":[{}],"type":"BookSnapshot"}}]}}"#,
        side(1.0),
        side(-1.0)
    )
    .into_bytes()
}

/// Trades and one row's deltas from one socket read. A trade is flat, or
/// whole when it has a venue time: plain, or with the venue's own trade type.
fn trades_with_deltas(form: &str, trades: usize, deltas: usize) -> Vec<u8> {
    use crate::live_publish::{LiveMarketDataUpdate, LiveSide};
    use monte_feed::{BybitTradeUpdate, PublicTradeUpdate, TradeUpdate};
    let (venue_ns, received_ns) = (1_797_999_999_990_000_000, 1_798_000_000_000_000_000);
    let trade_update = TradeUpdate::new(received_ns as u64, Side::Buy, 60_000.1, 0.25);
    let whole = |trade| {
        let mut update = MarketDataUpdate::public_trade_update("BYBIT.BTCUSDTP", trade);
        update.header.venue_timestamp_ns = Some(venue_ns as u64);
        LiveMarketDataUpdate::Update(Box::new(update))
    };
    let trade = || match form {
        "flat" => LiveMarketDataUpdate::Trade {
            side: LiveSide::Buy,
            price: 60_000.1,
            quantity: 0.25,
            trade_id: Some("123456789".to_owned()),
        },
        "plain" => whole(PublicTradeUpdate::TradeUpdate(trade_update)),
        "venue" => whole(PublicTradeUpdate::Bybit(BybitTradeUpdate {
            trade_update,
            block_trade: Some(false),
            rpi: Some(false),
        })),
        other => panic!("unknown trade form {other}"),
    };
    let delta = |n: usize| LiveMarketDataUpdate::BookDelta {
        side: LiveSide::Buy,
        price: 60_000.0 - n as f64 * 0.1,
        qty_before: None,
        qty_after: 1.5,
        level: None,
    };
    encode_envelope(
        LiveEnvelopeMeta::new("bybit", "BTCUSDTP", 7, "session-1", venue_ns, received_ns),
        (0..trades)
            .map(|_| trade())
            .chain((0..deltas).map(delta))
            .collect(),
    )
}

/// What a trade costs in each form, alone and beside deltas. Run with
/// `cargo test -p monte-market-data --release trade_form_parse_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn trade_form_parse_cost() {
    for (trades, deltas) in [(1, 0), (10, 0), (1, 50), (1, 400)] {
        for form in ["flat", "plain", "venue"] {
            let payload = trades_with_deltas(form, trades, deltas);
            let parse = nanos_per(ITERATIONS / 5, || {
                black_box(parse_market_data_envelope(black_box(&payload)).unwrap());
            });
            eprintln!("{trades} {form} trades, {deltas} deltas: {parse:.0} ns");
        }
    }
}

fn nanos_per(iterations: u32, mut run: impl FnMut()) -> f64 {
    for _ in 0..(iterations / 100).max(1) {
        run();
    }
    let start = Instant::now();
    for _ in 0..iterations {
        run();
    }
    start.elapsed().as_nanos() as f64 / f64::from(iterations)
}

/// Reports the parse against building a bare `serde_json::Value` tree of the
/// same bytes, the floor the earlier parser paid before reading any field.
#[test]
#[ignore]
fn envelope_parse_cost() {
    for (name, payload, iterations) in [
        ("1-level book delta", book_delta(1), ITERATIONS),
        ("10-level book delta", book_delta(10), ITERATIONS),
        ("25,000-level book snapshot", book_snapshot(12_500), 200),
    ] {
        let parse = nanos_per(iterations, || {
            black_box(parse_market_data_envelope(black_box(&payload)).unwrap());
        });
        let value_tree = nanos_per(iterations, || {
            black_box(serde_json::from_slice::<JsonValue>(black_box(&payload)).unwrap());
        });
        eprintln!(
            "{name} ({} bytes): parse {parse:.0} ns, Value tree alone {value_tree:.0} ns",
            payload.len()
        );
    }
}

/// The parse of captured envelopes, one file each, named by
/// `LIVE_ENVELOPE_FILES` (comma-separated). Run with
/// `LIVE_ENVELOPE_FILES=<a.json,b.json> cargo test -p monte-market-data --release captured_envelope_parse_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn captured_envelope_parse_cost() {
    let Ok(files) = std::env::var("LIVE_ENVELOPE_FILES") else {
        eprintln!("LIVE_ENVELOPE_FILES is not set");
        return;
    };
    for path in files.split(',') {
        let payload = std::fs::read(path).unwrap();
        let iterations = (50_000_000 / payload.len()).clamp(20, 200_000) as u32;
        let parse = fastest_nanos(iterations, || {
            black_box(parse_market_data_envelope(black_box(&payload)).unwrap());
        });
        let skip = fastest_nanos(iterations, || {
            black_box(
                serde_json::from_slice::<serde::de::IgnoredAny>(black_box(&payload)).unwrap(),
            );
        });
        eprintln!(
            "{path} ({} bytes), fastest of {iterations}: parse {:.1} us, IgnoredAny scan {:.1} us",
            payload.len(),
            parse / 1e3,
            skip / 1e3
        );
    }
}

/// The fastest of `iterations` runs, which leaves out what the host's other
/// work cost: a captured envelope is long enough to time one run at a time.
fn fastest_nanos(iterations: u32, mut run: impl FnMut()) -> f64 {
    (0..iterations)
        .map(|_| {
            let start = Instant::now();
            run();
            start.elapsed().as_nanos() as f64
        })
        .fold(f64::INFINITY, f64::min)
}

fn recorder_image(n: usize) -> Vec<u8> {
    use crate::live_publish::{LiveMarketDataUpdate, encode_envelope_payload};
    use monte_feed::{BookSnapshot, FeedBookLevel};
    let side = |sign: f64| {
        (0..n).map(move |i| {
            FeedBookLevel::aggregate(
                60000.0 + sign * ((i + 1) as f64 / 10.0),
                (i % 97 + 1) as f64 / 1000.0,
            )
        })
    };
    let image = BookSnapshot::new(11, "BINANCE.BTCUSDTP", side(-1.0), side(1.0));
    encode_envelope_payload(
        &LiveEnvelopeMeta::new("binance", "BTCUSDTP", 7, "session-1", 11, 12),
        &[LiveMarketDataUpdate::Update(Box::new(
            MarketDataUpdate::recorder_book_snapshot(image),
        ))],
        13,
    )
    .unwrap()
}

#[test]
fn recorder_preview_checks_all_levels_and_preserves_health_fields() {
    use super::recorder_image_preview;
    let bytes = recorder_image(500);
    let full = parse_market_data_envelope(&bytes).unwrap().unwrap();
    let preview = recorder_image_preview(&bytes).unwrap_or_else(|| {
        panic!(
            "{} ... {}",
            String::from_utf8_lossy(&bytes[..800]),
            String::from_utf8_lossy(&bytes[bytes.len() - 100..])
        )
    });
    assert_eq!(format!("{:?}", preview.meta), format!("{:?}", full.meta));
    let packet = full.packet.unwrap();
    let small = preview.packet.unwrap();
    assert_eq!(small.updates()[0].header, packet.updates()[0].header);
    let book = packet.updates()[0].as_book_snapshot().unwrap();
    let first = small.updates()[0].as_book_snapshot().unwrap();
    assert_eq!(first.bids, book.bids[..1]);
    assert_eq!(first.asks, book.asks[..1]);
    let text = String::from_utf8(bytes).unwrap();
    for other in [
        text.replace("RecorderBookSnapshot", "BookSnapshot"),
        text.replace("BINANCE.BTCUSDTP", "BINANCE.ETHUSDTP"),
        text.replace("}}}}}]", "}}}}},{\"type\":\"RowBoundary\"}]"),
        text.replace("\"price\":60050.0", "\"price\":1e999"),
        text.replace("\"price\":60050.0", "\"price\":01"),
        text.replace("\"quantity\":", "\"queue_sequence\":42,\"quantity\":"),
    ] {
        assert_ne!(other, text);
        assert!(recorder_image_preview(other.as_bytes()).is_none());
    }
}

#[test]
#[ignore]
fn tagged_image_cost() {
    for n in [5000, 25000, 50000] {
        let image = recorder_image(n);
        let delta = book_delta(2);
        let mut times = [vec![], vec![]];
        for i in 0..104 {
            for j in [i % 2, 1 - i % 2] {
                let start = Instant::now();
                if j == 0 {
                    black_box(parse_market_data_envelope(&image).unwrap().unwrap());
                } else {
                    black_box(super::recorder_image_preview(&image).unwrap());
                }
                black_box(parse_market_data_envelope(&delta).unwrap().unwrap());
                if i >= 4 {
                    times[j].push(start.elapsed().as_nanos() / 1000);
                }
            }
        }
        for (j, t) in times.iter_mut().enumerate() {
            t.sort_unstable();
            println!(
                "levels_per_side={n} bytes={} preview={j} us p50={} p90={} p99={}",
                image.len(),
                t[49],
                t[89],
                t[98]
            );
        }
    }
}
