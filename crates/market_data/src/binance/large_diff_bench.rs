//! The Binance recorder on USD-M diffs as large as BTCUSDT's, against a book
//! as deep: hundreds to thousands of level changes a diff, where the
//! receive-to-publish time grows with the diff. Run with
//! `cargo test -p monte-market-data --release binance_large_diff -- --ignored --nocapture`.
//!
//! - `binance_large_diff_stage_cost` times each stage of a diff's path
//!   alone, and the minute image's.
//! - `binance_large_diff_latency` runs the real recorder, as
//!   `latency_bench` does, and reports what the live stream reports.
use super::diff_book::level_changes;
use super::recorder_tests::with_binance_vars;
use super::*;
use crate::latency_bench::{bench_vars, fake_nats, paced_socket};
use crate::live_publish::LiveEnvelopeFields;
use crate::local_book::LocalBook;
use crate::test_env::run_until_done;
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::{hint::black_box, time::Instant};

/// Levels on each side of the book.
const BOOK_LEVELS: i64 = 12_500;
const MID_TICKS: i64 = 865_430;
const DIFF_SIZES: [usize; 2] = [20, 500];
/// Envelopes left out of the end-to-end figures: those of the diffs held for
/// the snapshot, published with it.
const WARM_UP: usize = 100;

fn price(tick: i64) -> String {
    format!("{:.2}", tick as f64 * 0.1)
}

fn size(rng: &mut StdRng) -> String {
    format!("{:.3}", rng.random_range(0.001..20.0))
}

/// The REST snapshot: the whole book, at update id 5.
fn snapshot(rng: &mut StdRng) -> JsonValue {
    let side = |sign: i64, rng: &mut StdRng| {
        (1..=BOOK_LEVELS)
            .map(|distance| [price(MID_TICKS + sign * distance), size(rng)])
            .collect::<Vec<_>>()
    };
    json!({"lastUpdateId": 5, "bids": side(-1, rng), "asks": side(1, rng)})
}

/// The `step`th diff, of `levels` changes: most near the touch, a fifth of
/// them removals. Each spans ten update ids and links to the one before, so
/// the first bridges the snapshot.
fn diff(rng: &mut StdRng, levels: usize, step: i64) -> JsonValue {
    let (mut bids, mut asks) = (Vec::new(), Vec::new());
    for _ in 0..levels {
        let distance = if rng.random_bool(0.6) {
            rng.random_range(1..200)
        } else {
            rng.random_range(1..BOOK_LEVELS)
        };
        let size = if rng.random_bool(0.2) {
            "0.000".to_string()
        } else {
            size(rng)
        };
        if rng.random_bool(0.5) {
            bids.push([price(MID_TICKS - distance), size]);
        } else {
            asks.push([price(MID_TICKS + distance), size]);
        }
    }
    let now_ms = chrono::Utc::now().timestamp_millis();
    json!({
        "stream": "btcusdt@depth@100ms",
        "data": {
            "e": "depthUpdate", "E": now_ms, "T": now_ms, "s": "BTCUSDT",
            "U": step * 10, "u": step * 10 + 9, "pu": step * 10 - 1, "b": bids, "a": asks,
        }
    })
}

fn median(mut values: Vec<u128>) -> f64 {
    values.sort_unstable();
    values[values.len() / 2] as f64 / 1e3
}

#[test]
#[ignore = "benchmark"]
fn binance_large_diff_stage_cost() {
    let mut rng = StdRng::seed_from_u64(11);
    let snapshot = snapshot(&mut rng);
    let side = |name: &str| {
        let levels: Vec<[String; 2]> = serde_json::from_value(snapshot[name].clone()).unwrap();
        levels_from_ws(levels, name).unwrap()
    };
    let mut book = LocalBook::default();
    book.reset(&side("bids"), &side("asks"));
    let mut book_state = BinanceBookState::default();
    let (init_bids, init_asks) = book.image();
    let _ = book_state.apply_snapshot_live(Some(0), &init_bids, &init_asks);
    let mut seq = 1i64;
    let header = LiveEnvelopeHeader::for_market(binance::VENUE, "BTCUSDTP", Some("usdm"), "s");
    let fields = LiveEnvelopeFields::new(1, 1, 1).with_source_sequence(Some(1));
    const NAMES: [&str; 8] = [
        "envelope", "WsDepth", "levels", "live_upd", "encode", "book", "fields", "to_avro",
    ];
    eprintln!("median us per diff; publishing waits on the first five");
    for levels in DIFF_SIZES {
        let texts: Vec<String> = (0..200)
            .map(|step| diff(&mut rng, levels, step).to_string())
            .collect();
        let mut stages: Vec<Vec<u128>> = vec![Vec::new(); NAMES.len() + 1];
        for text in texts.iter().cycle().take(texts.len() * 10) {
            let start = Instant::now();
            let mut at = start;
            let mut lap = |stage: usize| {
                let now = Instant::now();
                stages[stage].push((now - at).as_nanos());
                at = now;
            };
            let envelope: WsCombinedEnvelope = serde_json::from_str(text).unwrap();
            black_box(envelope.stream.to_ascii_lowercase());
            lap(0);
            let data: WsDepth = serde_json::from_str(envelope.data.get()).unwrap();
            lap(1);
            let changes = level_changes(
                levels_from_ws(data.bids, "bid").unwrap(),
                levels_from_ws(data.asks, "ask").unwrap(),
            );
            let payload = BinancePayload::L2Update { changes };
            lap(2);
            let BinancePayload::L2Update { changes } = &payload else {
                unreachable!()
            };
            seq += 1;
            let updates = book_state.apply_l2_update_live(Some(seq), changes);
            lap(3);
            black_box(crate::live_publish::encode_body(&header, fields, &updates));
            lap(4);
            black_box(book_state.raw_book_image().0.len());
            lap(5);
            black_box(unknown_fields(envelope.data, DEPTH_FIELDS));
            lap(6);
            black_box(payload.to_avro());
            lap(7);
            stages[NAMES.len()].push((at - start).as_nanos());
        }
        let bytes = texts.iter().map(String::len).sum::<usize>() / texts.len();
        let medians: Vec<f64> = stages.into_iter().map(median).collect();
        let published: f64 = medians[..5].iter().sum();
        eprint!("{levels:>5} levels ({bytes:>6} B): to publish {published:>6.1} |");
        for (name, us) in NAMES.iter().zip(&medians) {
            eprint!(" {name} {us:.1}");
        }
        eprintln!();
    }
    let mut stages: Vec<Vec<u128>> = vec![Vec::new(); 3];
    for _ in 0..50 {
        let mut at = Instant::now();
        let mut lap = |stage: usize| {
            let now = Instant::now();
            stages[stage].push((now - at).as_nanos());
            at = now;
        };
        let updates =
            book_state.minute_image_live(1, monte_core::InstrumentId::from("BINANCE.BTCUSDTP"));
        lap(0);
        lap(1);
        black_box(crate::live_publish::encode_body(&header, fields, &updates));
        lap(2);
    }
    let medians: Vec<f64> = stages.into_iter().map(median).collect();
    eprintln!(
        "minute image of {} levels: book.image {:.0} us, live_upd {:.0} us, encode {:.0} us",
        2 * BOOK_LEVELS,
        medians[0],
        medians[1],
        medians[2]
    );
}

#[test]
#[ignore = "benchmark"]
fn binance_large_diff_latency() {
    for levels in DIFF_SIZES {
        let mut rng = StdRng::seed_from_u64(7);
        let snapshot = snapshot(&mut rng);
        // A diff every 5 ms, twenty times Binance's pace, which the fake
        // NATS server keeps up with.
        let steps: Vec<Vec<JsonValue>> = (0..1_000)
            .flat_map(|step| {
                let diff = vec![diff(&mut rng, levels, step)];
                std::iter::once(diff).chain(std::iter::repeat_n(Vec::new(), 4))
            })
            .collect();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (nats_url, latencies) = fake_nats();
        let (usdm, _) = runtime.block_on(paced_socket(0, steps));
        with_binance_vars(
            &runtime,
            "binance_large_diff_latency",
            &[("perp", "BTCUSDT")],
            ("ws://127.0.0.1:1", &usdm),
            Some("perp"),
            Some(snapshot),
            &[("BINANCE_BOOK_STREAM", Some("diff"))]
                .into_iter()
                .chain(bench_vars(&nats_url))
                .collect::<Vec<_>>(),
            |_| {
                if let Err(error) = run_until_done(&runtime, run_from_env) {
                    eprintln!("recorder ended: {error:#}");
                }
            },
        );
        // The first diffs wait for the snapshot, so go out with it.
        std::thread::sleep(std::time::Duration::from_millis(500));
        let mut published: Vec<i64> = latencies.lock().unwrap()[WARM_UP..]
            .iter()
            .map(|[received, published, _]| published - received)
            .collect();
        published.sort_unstable();
        let us = |q: f64| {
            published[((published.len() as f64 * q) as usize).min(published.len() - 1)] as f64 / 1e3
        };
        eprintln!(
            "{levels:>5} levels a diff: {} envelopes after the first {WARM_UP}, published p50 \
             {:.1} us, p90 {:.1} us, p99 {:.1} us, max {:.1} us",
            published.len(),
            us(0.5),
            us(0.9),
            us(0.99),
            us(1.0)
        );
    }
}
