//! What the live loop spends on each envelope of a captured stretch of the
//! live stream: the parse, the feed apply alone, and the whole strategy cycle,
//! and the wait each envelope would have spent queued behind the ones before
//! it. Run with
//! `LIVE_CAPTURE=<capture> LIVE_STRATEGY=<strategy.json> cargo test -p monte-market-data --release --test live_envelope_cost -- --ignored --nocapture`.
//!
//! A capture is a sequence of records, each the receive time in nanoseconds
//! (`u64` LE), the subject's length (`u32` LE) and bytes, and the payload's
//! length (`u32` LE) and bytes.
use monte_config::StrategyConfig;
use monte_core::InstrumentId;
use monte_engine::MarketDataEngine;
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_signals::{SignalGraph, SignalRegistry};
use monte_strategy::{RuntimeBuildOptions, StrategyEngine};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

struct Captured {
    received_ns: u64,
    subject: String,
    payload: Vec<u8>,
}

fn read_capture(path: &str) -> Vec<Captured> {
    let bytes = std::fs::read(path).expect("read capture");
    let mut records = Vec::new();
    let mut at = 0;
    let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    while at < bytes.len() {
        let received_ns = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let subject_len = u32_at(at + 8);
        let subject = String::from_utf8(bytes[at + 12..at + 12 + subject_len].to_vec()).unwrap();
        at += 12 + subject_len;
        let payload_len = u32_at(at);
        let payload = bytes[at + 4..at + 4 + payload_len].to_vec();
        at += 4 + payload_len;
        records.push(Captured {
            received_ns,
            subject,
            payload,
        });
    }
    records
}

#[derive(Default)]
struct Costs {
    parse: Vec<Duration>,
    apply: Vec<Duration>,
    cycle: Vec<Duration>,
}

fn quantiles(label: &str, values: &[Duration]) -> String {
    let mut micros: Vec<f64> = values.iter().map(|d| d.as_secs_f64() * 1e6).collect();
    micros.sort_by(f64::total_cmp);
    if micros.is_empty() {
        return format!("{label} -");
    }
    let at = |q: f64| micros[((micros.len() - 1) as f64 * q).round() as usize];
    format!(
        "{label} p50 {:.0} p99 {:.0} max {:.0} sum {:.0}",
        at(0.5),
        at(0.99),
        at(1.0),
        micros.iter().sum::<f64>()
    )
}

/// The parse, a bare feed apply, and the whole strategy cycle for each
/// envelope, by subject and by size, and the queueing their sum implies.
#[test]
#[ignore]
fn live_envelope_cost() {
    let capture = read_capture(&std::env::var("LIVE_CAPTURE").expect("LIVE_CAPTURE"));
    let config = StrategyConfig::from_json(
        &std::fs::read_to_string(std::env::var("LIVE_STRATEGY").expect("LIVE_STRATEGY")).unwrap(),
    )
    .expect("strategy config");
    let instruments: Vec<InstrumentId> = config
        .feeds
        .iter()
        .filter_map(|feed| {
            feed.params
                .get("instrument")?
                .as_str()
                .map(InstrumentId::from)
        })
        .collect();
    let registry = SignalRegistry::with_builtins();
    let options = RuntimeBuildOptions::new(0.1);
    let rounds: usize = std::env::var("LIVE_ROUNDS")
        .ok()
        .map_or(3, |rounds| rounds.parse().unwrap());

    // Each envelope's fastest round, which leaves out what the host's other
    // work cost it.
    let mut fastest: Vec<(usize, [Duration; 3])> = Vec::new();
    for round in 0..rounds {
        let mut strategy = StrategyEngine::from_config(&config, &options, &registry).unwrap();
        let mut bare = MarketDataEngine::new(
            SignalGraph::from_configs(&[], &registry).unwrap(),
            instruments.iter().cloned(),
        );
        bare.apply_feed_settings(&config.feed_settings);
        let mut timed = 0;
        for (index, record) in capture.iter().enumerate() {
            let start = Instant::now();
            let envelope = parse_market_data_envelope(&record.payload).unwrap();
            let parse = start.elapsed();
            let Some(envelope) = envelope else { continue };
            if !instruments.contains(&envelope.meta.instrument) {
                continue;
            }
            let Some(packet) = envelope.packet else {
                continue;
            };
            let bare_packet = packet.clone();
            let start = Instant::now();
            bare.set_live_now_ns(record.received_ns);
            drop(bare.on_packet(bare_packet));
            bare.on_before_end_of_packet();
            bare.on_after_packet();
            let apply = start.elapsed();
            let start = Instant::now();
            strategy.market_data.set_live_now_ns(record.received_ns);
            drop(
                strategy
                    .on_market_data_packet_with_start_time(packet, 0)
                    .unwrap(),
            );
            let cycle = start.elapsed();
            let costs = [parse, apply, cycle];
            if round == 0 {
                fastest.push((index, costs));
            } else {
                let (_, best) = &mut fastest[timed];
                for (best, cost) in best.iter_mut().zip(costs) {
                    *best = (*best).min(cost);
                }
            }
            timed += 1;
        }
    }
    let mut by_subject: BTreeMap<String, Costs> = BTreeMap::new();
    let mut big = Costs::default();
    for (index, [parse, apply, cycle]) in &fastest {
        let record = &capture[*index];
        let costs = by_subject.entry(record.subject.clone()).or_default();
        for costs in [
            Some(costs),
            (record.payload.len() > 200_000).then_some(&mut big),
        ]
        .into_iter()
        .flatten()
        {
            costs.parse.push(*parse);
            costs.apply.push(*apply);
            costs.cycle.push(*cycle);
        }
    }
    for (subject, costs) in &by_subject {
        eprintln!("{subject} n={}", costs.parse.len());
        eprintln!("  {}", quantiles("parse", &costs.parse));
        eprintln!("  {}", quantiles("apply", &costs.apply));
        eprintln!("  {}", quantiles("cycle", &costs.cycle));
    }
    eprintln!("envelopes over 200 KB n={}", big.parse.len());
    eprintln!("  {}", quantiles("parse", &big.parse));
    eprintln!("  {}", quantiles("apply", &big.apply));
    eprintln!("  {}", quantiles("cycle", &big.cycle));

    // A single server: each envelope starts once it has arrived and the one
    // before it is done.
    let arrivals: Vec<u64> = fastest
        .iter()
        .map(|(index, _)| capture[*index].received_ns)
        .collect();
    let service_ns: Vec<u64> = fastest
        .iter()
        .map(|(_, [parse, _, cycle])| (*parse + *cycle).as_nanos() as u64)
        .collect();
    let mut free_at = 0u64;
    let mut waits = Vec::new();
    for (arrival, service) in arrivals.iter().zip(&service_ns) {
        let start = free_at.max(*arrival);
        waits.push(Duration::from_nanos(start - arrival));
        free_at = start + service;
    }
    eprintln!("{}", quantiles("queue wait", &waits));
    let mut sorted = waits.clone();
    sorted.sort();
    let at = |q: f64| sorted[((sorted.len() - 1) as f64 * q).round() as usize];
    eprintln!(
        "queue wait p99.9 {:?} over 1ms {}",
        at(0.999),
        waits
            .iter()
            .filter(|w| **w > Duration::from_millis(1))
            .count()
    );
}
