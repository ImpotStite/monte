use super::*;
use monte_config::{SignalConfig, SignalRunnerConfig};
use monte_core::clock::SimulatedClock;
use monte_core::{InstrumentId, Side, SignalId};
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, TradeUpdate};
use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};
use monte_signals::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Default)]
struct RecordingSink {
    envelopes: Vec<SignalEnvelope>,
}

impl SignalSink for RecordingSink {
    fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
        self.envelopes.push(envelope.clone());
        true
    }
}

fn parse_config(value: Value) -> SignalRunnerConfig {
    SignalRunnerConfig::from_json(&value.to_string()).expect("valid signal runner config")
}

fn make_envelope_meta(instrument: &str, ts_ns: u64, seq: u64, session: &str) -> EnvelopeMeta {
    let exchange = instrument
        .split_once('.')
        .map_or("UNKNOWN", |(venue, _)| venue);
    let raw = json!({
        "exchange": exchange,
        "instrument": instrument,
        "channel": "default",
        "publisher_sequence": seq,
        "publisher_session_id": session,
        "event_ts_ns": ts_ns,
        "received_ts_ns": ts_ns,
        "normalized_ts_ns": ts_ns,
        "published_ts_ns": ts_ns,
        "updates": []
    })
    .to_string();
    parse_market_data_envelope(raw.as_bytes())
        .expect("parse test envelope meta")
        .expect("non-heartbeat test envelope")
        .meta
}

fn snapshot_envelope_in_session(
    instrument: &str,
    ts_ns: u64,
    seq: u64,
    session: &str,
    bid: f64,
    ask: f64,
) -> ParsedEnvelope {
    let packet = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
        ts_ns,
        InstrumentId::from(instrument),
        vec![FeedBookLevel::aggregate(bid, 10.0)],
        vec![FeedBookLevel::aggregate(ask, 10.0)],
    ))]);
    ParsedEnvelope {
        meta: make_envelope_meta(instrument, ts_ns, seq, session),
        packet: Some(packet),
    }
}

fn snapshot_envelope(instrument: &str, ts_ns: u64, seq: u64, bid: f64, ask: f64) -> ParsedEnvelope {
    snapshot_envelope_in_session(instrument, ts_ns, seq, "sess-1", bid, ask)
}

fn empty_envelope(instrument: &str, ts_ns: u64, seq: u64) -> ParsedEnvelope {
    ParsedEnvelope {
        meta: make_envelope_meta(instrument, ts_ns, seq, "sess-1"),
        packet: None,
    }
}

fn trade_envelope(
    instrument: &str,
    ts_ns: u64,
    seq: u64,
    side: Side,
    price: f64,
    qty: f64,
) -> ParsedEnvelope {
    let packet = MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
        InstrumentId::from(instrument),
        TradeUpdate::new(ts_ns, side, price, qty),
    )]);
    ParsedEnvelope {
        meta: make_envelope_meta(instrument, ts_ns, seq, "sess-1"),
        packet: Some(packet),
    }
}

fn level_update_envelope(
    instrument: &str,
    ts_ns: u64,
    seq: u64,
    side: Side,
    price: f64,
    qty: f64,
) -> ParsedEnvelope {
    let packet = MarketDataPacket::new(vec![MarketDataUpdate::book_update(
        InstrumentId::from(instrument),
        BookUpdate::new(ts_ns, side, price, 0.0, qty),
    )]);
    ParsedEnvelope {
        meta: make_envelope_meta(instrument, ts_ns, seq, "sess-1"),
        packet: Some(packet),
    }
}

#[test]
fn cli_args_parse_and_enforce_nats_auth() {
    let parsed = CliArgs::parse(
        [
            "--config",
            "runner.json",
            "--nats-url",
            "nats://user:s3cret@127.0.0.1:4222",
            "--max-packets",
            "25",
            "--status-every-messages",
            "10",
            "--subject",
            "md.binance.btcusdt.default",
        ]
        .map(str::to_owned),
    )
    .expect("valid cli args");
    assert_eq!(parsed.config_path, PathBuf::from("runner.json"));
    assert_eq!(parsed.max_packets, Some(25));
    assert_eq!(parsed.status_every_messages, 10);
    assert_eq!(parsed.subjects, vec!["md.binance.btcusdt.default"]);

    let endpoint = parsed.resolve_nats().expect("authenticated url");
    assert_eq!(endpoint.nats_label, "nats://user:***@127.0.0.1:4222");
    assert!(!format!("{endpoint:?}").contains("s3cret"));

    let unauth = CliArgs::parse(
        [
            "--config",
            "runner.json",
            "--nats-url",
            "nats://127.0.0.1:4222",
        ]
        .map(str::to_owned),
    )
    .expect("parses args");
    let err = unauth
        .resolve_nats()
        .expect_err("unauthenticated NATS rejected by default");
    assert!(
        err.to_string().contains("--allow-unauthenticated-nats"),
        "{err}"
    );

    let allowed = CliArgs::parse(
        [
            "--config",
            "runner.json",
            "--nats-url",
            "nats://127.0.0.1:4222",
            "--allow-unauthenticated-nats",
        ]
        .map(str::to_owned),
    )
    .expect("parses args")
    .resolve_nats()
    .expect("explicit unauthenticated override allowed");
    assert_eq!(allowed.nats_addr, "127.0.0.1:4222");
}

#[test]
fn validate_only_validates_config_and_signal_graph_without_nats() {
    let dir = std::env::temp_dir().join(format!(
        "monte-signal-runner-validate-{}-{}",
        std::process::id(),
        now_timestamp_ns()
    ));
    fs::create_dir_all(&dir).unwrap();
    let valid_path = dir.join("valid.json");
    fs::write(
        &valid_path,
        json!({
            "group": "fair_values",
            "signals": [
                {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
            ],
            "outputs": [
                {"name": "btc_mid", "signal_id": "Midpoint:btc"}
            ],
            "sink": {"type": "stdout"}
        })
        .to_string(),
    )
    .unwrap();

    let registry = SignalRegistry::with_builtins();
    let outcome = run_with_registry(
        [
            "--config".to_owned(),
            valid_path.to_string_lossy().into_owned(),
            "--validate-only".to_owned(),
        ],
        &registry,
        None,
    )
    .expect("--validate-only succeeds");
    match outcome {
        CliOutcome::Stdout(line) => {
            assert!(line.contains("valid signal runner config"), "{line}");
            assert!(line.contains("md.binance.btcusdt.default"), "{line}");
        }
        CliOutcome::Stderr(line) => panic!("expected stdout confirmation, got stderr: {line}"),
    }

    // Invalid signal parameter (negative target_qty) is caught by --validate-only.
    let bad_path = dir.join("bad_signal.json");
    fs::write(
        &bad_path,
        json!({
            "group": "fair_values",
            "signals": [
                {
                    "id": "PriceForSize:bad",
                    "type": "PriceForSize",
                    "instrument": "BINANCE.BTCUSDT",
                    "target_qty": -1.0
                }
            ],
            "outputs": [
                {"name": "bad", "signal_id": "PriceForSize:bad"}
            ],
            "sink": {"type": "stdout"}
        })
        .to_string(),
    )
    .unwrap();
    let err = run_with_registry(
        [
            "--config".to_owned(),
            bad_path.to_string_lossy().into_owned(),
            "--validate-only".to_owned(),
        ],
        &registry,
        None,
    )
    .err()
    .expect("invalid signal params rejected");
    assert!(err.to_string().contains("target_qty"), "{err}");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn min_delta_and_min_publish_interval_suppress_while_validity_flips_bypass() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);

    // Output is Cond(mid >= 100.0, mid, Invalid()) with both min_delta=1.0 and
    // min_publish_interval_ms=100.
    let config = parse_config(json!({
        "group": "fv",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "Constant:floor", "type": "Constant", "value": 100.0},
            {"id": "Invalid:none", "type": "Invalid"},
            {
                "id": "Expression:above",
                "type": "Expression",
                "expression": "s0>=s1",
                "signals": ["Midpoint:btc", "Constant:floor"]
            },
            {
                "id": "Cond:gated",
                "type": "Cond",
                "condition": "Expression:above",
                "signal_if_true": "Midpoint:btc",
                "signal_if_false": "Invalid:none"
            }
        ],
        "outputs": [
            {
                "name": "btc_gated",
                "signal_id": "Cond:gated",
                "min_delta": 1.0,
                "min_publish_interval_ms": 100
            }
        ],
        "sink": {"type": "stdout"}
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    // t = 0 ms: seed book -> mid = 100.5 -> first valid emits immediately.
    let t0 = base_ns;
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t0, 0, 100.0, 101.0),
        t0,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert!(sink.envelopes[0].valid);
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(100.5))
    );

    // Verify exact JSON envelope wire schema.
    let serialized: Value = serde_json::to_value(&sink.envelopes[0]).unwrap();
    assert_eq!(serialized["schema_version"], 1);
    assert_eq!(serialized["session_id"], runner.session_id());
    assert!(!runner.session_id().is_empty());
    assert_eq!(serialized["sequence"], 1);
    assert_eq!(serialized["group"], "fv");
    assert_eq!(serialized["name"], "btc_gated");
    assert_eq!(serialized["signal_id"], "Cond:gated");
    assert_eq!(serialized["value"], 100.5);
    assert_eq!(serialized["valid"], true);
    assert_eq!(serialized["event_ts_ns"], t0);
    assert_eq!(serialized["received_ts_ns"], t0);
    assert_eq!(serialized["published_ts_ns"], t0);

    // t = 200 ms (interval satisfied): move mid to 101.0 (delta=0.5 < 1.0) -> suppressed by min_delta!
    let t1 = base_ns + 200_000_000;
    clock.advance_to(t1);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t1, 1, 100.5, 101.5),
        t1,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1, "suppressed by min_delta");

    // t = 250 ms (interval still satisfied since t0=0): cumulative drift to 101.6
    // (delta=1.1 >= 1.0 from last published 100.5) -> emits!
    let t2 = base_ns + 250_000_000;
    clock.advance_to(t2);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t2, 2, 101.1, 102.1),
        t2,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 2);
    assert_eq!(
        sink.envelopes[1].value,
        Some(SignalOutputValue::Number(101.6))
    );

    // t = 280 ms (30ms < 100ms): large move to 105.0 -> suppressed by min_publish_interval_ms!
    let t3 = base_ns + 280_000_000;
    clock.advance_to(t3);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t3, 3, 104.5, 105.5),
        t3,
        &mut sink,
    );
    assert_eq!(
        sink.envelopes.len(),
        2,
        "suppressed by min_publish_interval_ms"
    );

    // t = 290 ms (only 40ms after t2): Cond flips to Invalid() (mid=99.5 < 100.0) ->
    // validity flip MUST bypass BOTH min_publish_interval_ms and min_delta immediately!
    let t4 = base_ns + 290_000_000;
    clock.advance_to(t4);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t4, 4, 99.0, 100.0),
        t4,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 3);
    assert!(!sink.envelopes[2].valid);
    assert_eq!(sink.envelopes[2].value, None);
    let invalid_json: Value = serde_json::to_value(&sink.envelopes[2]).unwrap();
    assert_eq!(invalid_json["value"], Value::Null);
    assert_eq!(invalid_json["valid"], false);

    // t = 295 ms: remains invalid -> must NOT re-emit.
    let t5 = base_ns + 295_000_000;
    clock.advance_to(t5);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t5, 5, 98.0, 99.0),
        t5,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 3, "no duplicate invalid emissions");

    // t = 300 ms (only 10ms after t4): recovers to valid (mid=100.2) ->
    // validity flip false->true MUST emit immediately bypassing throttle/deadband!
    let t6 = base_ns + 300_000_000;
    clock.advance_to(t6);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t6, 6, 99.7, 100.7),
        t6,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 4);
    assert!(sink.envelopes[3].valid);
    assert_eq!(
        sink.envelopes[3].value,
        Some(SignalOutputValue::Number(100.2))
    );
}

#[test]
fn only_outputs_are_notified_and_their_inputs_still_update_them() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "fv",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "Microprice:unread", "type": "Microprice", "instrument": "BINANCE.BTCUSDT"},
            {
                "id": "Expression:double",
                "type": "Expression",
                "expression": "s0*2",
                "signals": ["Midpoint:btc"]
            }
        ],
        "outputs": [{"name": "double", "signal_id": "Expression:double"}],
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();
    for (seq, bid) in [(0, 100.0), (1, 110.0)] {
        let now = base_ns + seq * 1_000_000;
        clock.advance_to(now);
        runner.on_envelope(
            snapshot_envelope("BINANCE.BTCUSDT", now, seq, bid, bid + 1.0),
            now,
            &mut sink,
        );
    }
    let published: Vec<_> = sink.envelopes.iter().map(|e| e.value.clone()).collect();
    assert_eq!(
        published,
        [201.0, 221.0].map(|value| Some(SignalOutputValue::Number(value)))
    );

    let now = base_ns + 2_000_000;
    let packet = snapshot_envelope("BINANCE.BTCUSDT", now, 2, 120.0, 121.0)
        .packet
        .unwrap();
    let notified: Vec<_> = runner
        .market_data_mut()
        .on_packet_signal_notifications(packet)
        .into_iter()
        .map(|notification| notification.id)
        .collect();
    assert_eq!(notified, [SignalId::from("Expression:double")]);
}

#[test]
fn feed_gap_staleness_silence_and_recovery_emit_validity_transitions_per_output() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);

    let config = parse_config(json!({
        "group": "multi",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "Midpoint:eth", "type": "Midpoint", "instrument": "OKX.ETHUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc", "min_publish_interval_ms": 60000},
            {"name": "eth", "signal_id": "Midpoint:eth", "min_publish_interval_ms": 60000}
        ],
        "sink": {"type": "stdout"},
        "stale_feed_age_seconds": 5.0,
        "max_feed_silence_seconds": {
            "BINANCE.BTCUSDT": 4.0,
            "OKX.ETHUSDT": 30.0
        }
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    runner.set_gap_hold_ns(2_000_000_000); // 2s gap hold for deterministic test
    let mut sink = RecordingSink::default();

    // Seed both feeds at t0.
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    runner.on_envelope(
        snapshot_envelope("OKX.ETHUSDT", base_ns, 0, 3000.0, 3002.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 2);
    assert_eq!(sink.envelopes[0].name, "btc");
    assert!(sink.envelopes[0].valid);
    assert_eq!(sink.envelopes[1].name, "eth");
    assert!(sink.envelopes[1].valid);

    // 1. Sequence gap on BTC (seq jumps 0 -> 3) with empty envelope (no packet!) ->
    //    ONLY btc flips invalid immediately (bypassing 60s throttle); eth is unaffected!
    let t_gap = base_ns + 500_000_000;
    clock.advance_to(t_gap);
    runner.on_envelope(
        empty_envelope("BINANCE.BTCUSDT", t_gap, 3),
        t_gap,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 3);
    assert_eq!(sink.envelopes[2].name, "btc");
    assert!(!sink.envelopes[2].valid);
    assert_eq!(sink.envelopes[2].value, None);

    // 2. Gap hold expires at t_gap + 2s: without a book update after the empty
    //    gap envelope, btc stays invalid. Once a fresh snapshot arrives, the
    //    hold releases and btc emits immediately!
    let t_release = t_gap + 2_000_000_000;
    clock.advance_to(t_release);
    runner.on_timed_event(t_release, &mut sink);
    assert_eq!(sink.envelopes.len(), 3);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t_release, 4, 100.0, 102.0),
        t_release,
        &mut sink,
    );
    runner.on_timed_event(t_release, &mut sink);
    assert_eq!(sink.envelopes.len(), 4);
    assert_eq!(sink.envelopes[3].name, "btc");
    assert!(sink.envelopes[3].valid);
    assert_eq!(
        sink.envelopes[3].value,
        Some(SignalOutputValue::Number(101.0))
    );

    // 3. Silence timeout on BTC (limit 4s since last heard at t_release):
    //    at t_release + 4.5s, timed event marks BTC stale and immediately emits valid=false!
    let t_silent = t_release + 4_500_000_000;
    clock.advance_to(t_silent);
    runner.on_timed_event(t_silent, &mut sink);
    assert_eq!(sink.envelopes.len(), 5);
    assert_eq!(sink.envelopes[4].name, "btc");
    assert!(!sink.envelopes[4].valid);
    assert_eq!(sink.envelopes[4].value, None);

    // 4. Stale data arrives (6s old > 5s limit) -> stays invalid, no duplicate emit.
    let t_still_stale = t_silent + 500_000_000;
    clock.advance_to(t_still_stale);
    runner.on_envelope(
        snapshot_envelope(
            "BINANCE.BTCUSDT",
            t_still_stale - 6_000_000_000,
            5,
            103.0,
            105.0,
        ),
        t_still_stale,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 5);

    // 5. Fresh data arrives (age = 0 < 2s) -> recovers and emits immediately!
    let t_fresh = t_still_stale + 100_000_000;
    clock.advance_to(t_fresh);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t_fresh, 6, 104.0, 106.0),
        t_fresh,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 6);
    assert_eq!(sink.envelopes[5].name, "btc");
    assert!(sink.envelopes[5].valid);
    assert_eq!(
        sink.envelopes[5].value,
        Some(SignalOutputValue::Number(105.0))
    );

    // Verify ETH never spuriously emitted invalid throughout BTC's gap/silence/staleness!
    let eth_events: Vec<&SignalEnvelope> =
        sink.envelopes.iter().filter(|e| e.name == "eth").collect();
    assert_eq!(eth_events.len(), 1);
}

#[test]
fn immediate_seeding_override_emits_midpoint_before_snapshot() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let _clock = SimulatedClock::install(base_ns);

    let config = parse_config(json!({
        "group": "seed",
        "feed_settings": {"BINANCE.BTCUSDT": {"seeding_mode": "immediate"}},
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc_mid", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"}
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    runner.on_envelope(
        level_update_envelope("BINANCE.BTCUSDT", base_ns, 0, Side::Buy, 100.0, 1.0),
        base_ns,
        &mut sink,
    );
    runner.on_envelope(
        level_update_envelope("BINANCE.BTCUSDT", base_ns + 1000, 1, Side::Sell, 102.0, 1.0),
        base_ns + 1000,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert!(sink.envelopes[0].valid);
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(101.0))
    );
}

#[test]
fn unseeded_feed_holds_output_invalid_until_snapshot_seeds_book() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let _clock = SimulatedClock::install(base_ns);

    // Binance feeds wait for a book snapshot before seeding (`feed_waits_for_a_snapshot`).
    let config = parse_config(json!({
        "group": "seed",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc_mid", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"}
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    // Incremental level updates before snapshot leave feed unseeded -> no emission!
    runner.on_envelope(
        level_update_envelope("BINANCE.BTCUSDT", base_ns, 0, Side::Buy, 100.0, 1.0),
        base_ns,
        &mut sink,
    );
    runner.on_envelope(
        level_update_envelope("BINANCE.BTCUSDT", base_ns + 1000, 1, Side::Sell, 102.0, 1.0),
        base_ns + 1000,
        &mut sink,
    );
    assert!(
        sink.envelopes.is_empty(),
        "unseeded feed must not emit valid output"
    );

    // Snapshot seeds the book -> immediately emits valid midpoint!
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns + 2000, 2, 100.0, 102.0),
        base_ns + 2000,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert!(sink.envelopes[0].valid);
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(101.0))
    );
}

#[test]
fn time_clock_and_impulse_signals_emit_at_eop_and_clock_boundaries() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);

    let config = parse_config(json!({
        "group": "clock_and_impulse",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "TimeClock:c100", "type": "TimeClock", "interval_seconds": 0.1},
            {"id": "Constant:one", "type": "Constant", "value": 1.0},
            {
                "id": "Accumulator:ticks",
                "type": "Accumulator",
                "input_signal": "Constant:one",
                "snap_signal": "TimeClock:c100"
            },
            {
                "id": "TradeAttrImpulse:px",
                "type": "TradeAttrImpulse",
                "instrument": "BINANCE.BTCUSDT",
                "attr": "price"
            }
        ],
        "outputs": [
            {"name": "clock_count", "signal_id": "Accumulator:ticks"},
            {"name": "trade_px", "signal_id": "TradeAttrImpulse:px"}
        ],
        "sink": {"type": "stdout"}
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    // Seed the book to start the live clock grid. Both Accumulator (0.0) and
    // TradeAttrImpulse (starts valid at 0.0) emit their initial valid values on
    // first EOP once the feed seeds.
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 2);
    assert_eq!(sink.envelopes[0].name, "clock_count");
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(0.0))
    );
    assert_eq!(sink.envelopes[1].name, "trade_px");
    assert_eq!(
        sink.envelopes[1].value,
        Some(SignalOutputValue::Number(0.0))
    );

    // Trade packet arrives -> TradeAttrImpulse emits 101.5 at EOP before
    // after_packet cleanup resets it back to 0.0!
    let t_trade = base_ns + 50_000_000;
    clock.advance_to(t_trade);
    runner.on_envelope(
        trade_envelope("BINANCE.BTCUSDT", t_trade, 1, Side::Buy, 101.5, 2.0),
        t_trade,
        &mut sink,
    );
    let trade_outputs: Vec<&SignalEnvelope> = sink
        .envelopes
        .iter()
        .filter(|e| e.name == "trade_px")
        .collect();
    assert_eq!(trade_outputs.len(), 2);
    assert!(trade_outputs[1].valid);
    assert_eq!(
        trade_outputs[1].value,
        Some(SignalOutputValue::Number(101.5))
    );

    // Advance wall clock by 100ms (past first TimeClock boundary): TimeClock fires!
    let next_clock = runner.next_timed_event_ns().expect("time clock scheduled");
    assert_eq!(next_clock, base_ns + 100_000_000);
    clock.advance_to(next_clock);
    runner.on_timed_event(next_clock, &mut sink);

    let clock_outputs: Vec<&SignalEnvelope> = sink
        .envelopes
        .iter()
        .filter(|e| e.name == "clock_count")
        .collect();
    assert_eq!(clock_outputs.len(), 2);
    assert_eq!(clock_outputs[1].value, Some(SignalOutputValue::Number(1.0)));
    assert_eq!(clock_outputs[1].event_ts_ns, next_clock);

    // Advance another 100ms -> second TimeClock firing!
    let second_clock = next_clock + 100_000_000;
    clock.advance_to(second_clock);
    runner.on_timed_event(second_clock, &mut sink);
    let clock_outputs: Vec<&SignalEnvelope> = sink
        .envelopes
        .iter()
        .filter(|e| e.name == "clock_count")
        .collect();
    assert_eq!(clock_outputs.len(), 3);
    assert_eq!(clock_outputs[2].value, Some(SignalOutputValue::Number(2.0)));
}

#[test]
fn custom_signal_with_integer_and_text_values_serializes_cleanly() {
    struct LabelSignal {
        id: SignalId,
        deps: Vec<SignalId>,
        books: Vec<InstrumentId>,
        value: SignalValue,
        is_valid: bool,
    }

    impl Signal for LabelSignal {
        fn id(&self) -> &SignalId {
            &self.id
        }
        fn dependencies(&self) -> &[SignalId] {
            &self.deps
        }
        fn book_update_subscriptions(&self) -> &[InstrumentId] {
            &self.books
        }
        fn on_book_update(
            &mut self,
            _ctx: &SignalContext,
            event: &monte_feed::FeedBookUpdate,
        ) -> SignalUpdate {
            let label = match event.feed.best_bid() {
                Some(bid) if bid.price >= 100.0 => Some(SignalValue::Text("high".to_owned())),
                Some(_) => Some(SignalValue::Text("low".to_owned())),
                None => None,
            };
            self.set_value_and_validity(label)
        }
        fn value(&self) -> SignalValue {
            self.value.clone()
        }
        fn is_valid(&self) -> bool {
            self.is_valid
        }
    }

    impl MutableSignalState for LabelSignal {
        fn value_mut(&mut self) -> &mut SignalValue {
            &mut self.value
        }
        fn valid_mut(&mut self) -> &mut bool {
            &mut self.is_valid
        }
    }

    fn build_label(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        Ok(Box::new(LabelSignal {
            id: monte_signals::required_id(config)?,
            deps: Vec::new(),
            books: vec![monte_signals::required_string_param(config, "instrument")?.into()],
            value: SignalValue::Text(String::new()),
            is_valid: false,
        }))
    }

    let mut registry = SignalRegistry::with_builtins();
    registry.register("CustomLabel", build_label);
    let validation = registry.validation_registry();

    let raw = json!({
        "group": "ext",
        "signals": [
            {"id": "CustomLabel:regime", "type": "CustomLabel", "instrument": "BINANCE.BTCUSDT"},
            {
                "id": "MarketDataCounter:n",
                "type": "MarketDataCounter",
                "instrument": "BINANCE.BTCUSDT",
                "mode": "packets"
            }
        ],
        "outputs": [
            {"name": "regime", "signal_id": "CustomLabel:regime"},
            {"name": "count", "signal_id": "MarketDataCounter:n"}
        ],
        "sink": {"type": "stdout"}
    })
    .to_string();
    let config = SignalRunnerConfig::from_json_with_registry(&raw, &validation).unwrap();
    let mut runner = SignalRunner::new(&config, &registry).unwrap();
    let mut sink = RecordingSink::default();

    let now = 1_700_000_000_000_000_000;
    let _clock = SimulatedClock::install(now);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", now, 0, 105.0, 106.0),
        now,
        &mut sink,
    );

    assert_eq!(sink.envelopes.len(), 2);
    let regime_json: Value = serde_json::to_value(&sink.envelopes[0]).unwrap();
    assert_eq!(regime_json["value"], "high");
    assert_eq!(regime_json["valid"], true);

    let count_json: Value = serde_json::to_value(&sink.envelopes[1]).unwrap();
    assert_eq!(count_json["value"], 1);
    assert_eq!(count_json["valid"], true);
}

/// Minimal in-process NATS server for integration tests: accepts both the
/// market-data consumer connection (sending scripted `MSG` envelopes after
/// `SUB`) and the NATS sink publisher connection (recording every `PUB`).
struct FakeNatsServer {
    addr: String,
    published: Arc<Mutex<Vec<(String, Value)>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl FakeNatsServer {
    fn start(expected_connections: usize, scripted_messages: Vec<(String, String)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake nats");
        let addr = listener.local_addr().unwrap().to_string();
        let published = Arc::new(Mutex::new(Vec::new()));
        let published_bg = Arc::clone(&published);

        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..expected_connections {
                let (stream, _) = listener.accept().expect("accept nats client");
                let scripted = scripted_messages.clone();
                let published = Arc::clone(&published_bg);
                workers.push(thread::spawn(move || {
                    handle_fake_nats_client(stream, scripted, published);
                }));
            }
            for worker in workers {
                let _ = worker.join();
            }
        });

        Self {
            addr,
            published,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> Vec<(String, Value)> {
        if let Some(handle) = self.handle.take() {
            handle.join().expect("fake nats server thread");
        }
        self.published.lock().unwrap().clone()
    }
}

fn handle_fake_nats_client(
    stream: TcpStream,
    scripted_messages: Vec<(String, String)>,
    published: Arc<Mutex<Vec<(String, Value)>>>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    let _ = writer.write_all(b"INFO {\"server_id\":\"fake\"}\r\n");
    let _ = writer.flush();

    let mut is_subscriber = false;
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.starts_with("CONNECT ") {
            continue;
        }
        if trimmed.starts_with("SUB ") {
            is_subscriber = true;
            continue;
        }
        if trimmed == "PING" {
            let _ = writer.write_all(b"PONG\r\n");
            let _ = writer.flush();
            if is_subscriber {
                for (subject, payload) in &scripted_messages {
                    let header = format!("MSG {subject} 1 {}\r\n", payload.len());
                    if writer.write_all(header.as_bytes()).is_err()
                        || writer.write_all(payload.as_bytes()).is_err()
                        || writer.write_all(b"\r\n").is_err()
                    {
                        return;
                    }
                }
                let _ = writer.flush();
            }
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("PUB ") {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            let Some(subject) = parts.first() else {
                continue;
            };
            let Some(size) = parts.last().and_then(|s| s.parse::<usize>().ok()) else {
                continue;
            };
            let mut payload = vec![0_u8; size];
            if reader.read_exact(&mut payload).is_err() {
                break;
            }
            let mut crlf = [0_u8; 2];
            if reader.read_exact(&mut crlf).is_err() {
                break;
            }
            let parsed: Value = serde_json::from_slice(&payload).expect("valid json payload");
            published
                .lock()
                .unwrap()
                .push(((*subject).to_owned(), parsed));
        }
    }
}

fn wire_book_snapshot(instrument: &str, ts_ns: u64, seq: u64, bid: f64, ask: f64) -> String {
    let exchange = instrument.split_once('.').unwrap().0;
    json!({
        "exchange": exchange,
        "instrument": instrument,
        "channel": "default",
        "publisher_sequence": seq,
        "publisher_session_id": "fake-session",
        "event_ts_ns": ts_ns,
        "received_ts_ns": ts_ns,
        "published_ts_ns": ts_ns,
        "updates": [
            {
                "type": "BookSnapshot",
                "bids": [{"price": bid, "quantity": 5.0}],
                "asks": [{"price": ask, "quantity": 5.0}]
            }
        ]
    })
    .to_string()
}

#[test]
fn integration_live_loop_with_fake_nats_and_nats_sink() {
    let now = now_timestamp_ns();
    let messages = vec![
        (
            "md.binance.btcusdt.default".to_owned(),
            wire_book_snapshot("BINANCE.BTCUSDT", now, 0, 100.0, 102.0),
        ),
        (
            "md.binance.btcusdt.default".to_owned(),
            wire_book_snapshot("BINANCE.BTCUSDT", now + 10_000_000, 1, 102.0, 104.0),
        ),
    ];
    // 2 connections: 1 consumer + 1 NATS publisher sink.
    let server = FakeNatsServer::start(2, messages);

    let dir = std::env::temp_dir().join(format!(
        "monte-signal-runner-nats-int-{}-{}",
        std::process::id(),
        now
    ));
    fs::create_dir_all(&dir).unwrap();
    let cfg_path = dir.join("runner.json");
    fs::write(
        &cfg_path,
        json!({
            "group": "fair_values",
            "signals": [
                {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
            ],
            "outputs": [
                {"name": "btc_mid", "signal_id": "Midpoint:btc"}
            ],
            "sink": {"type": "nats", "subject_prefix": "signal"}
        })
        .to_string(),
    )
    .unwrap();

    let result = run_with_registry(
        [
            "--config".to_owned(),
            cfg_path.to_string_lossy().into_owned(),
            "--nats-url".to_owned(),
            format!("nats://{}", server.addr),
            "--allow-unauthenticated-nats".to_owned(),
            "--max-packets".to_owned(),
            "2".to_owned(),
            "--status-every-messages".to_owned(),
            "0".to_owned(),
        ],
        &SignalRegistry::with_builtins(),
        None,
    )
    .expect("live nats sink run completes");
    assert!(matches!(result, CliOutcome::Stderr(ref msg) if msg.contains("max_packets")));

    let published = server.finish();
    assert_eq!(published.len(), 2);
    assert_eq!(published[0].0, "signal.fair_values.btc_mid");
    assert_eq!(published[0].1["schema_version"], 1);
    assert_eq!(published[0].1["group"], "fair_values");
    assert_eq!(published[0].1["name"], "btc_mid");
    assert_eq!(published[0].1["value"], 101.0);
    assert_eq!(published[0].1["valid"], true);
    assert_eq!(published[1].0, "signal.fair_values.btc_mid");
    assert_eq!(published[1].1["value"], 103.0);
    assert_eq!(published[1].1["valid"], true);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn integration_live_loop_with_fake_nats_and_tcp_sink() {
    let now = now_timestamp_ns();
    let messages = vec![
        (
            "md.binance.btcusdt.default".to_owned(),
            wire_book_snapshot("BINANCE.BTCUSDT", now, 0, 200.0, 202.0),
        ),
        (
            "md.binance.btcusdt.default".to_owned(),
            wire_book_snapshot("BINANCE.BTCUSDT", now + 10_000_000, 1, 200.2, 202.2),
        ),
        (
            "md.binance.btcusdt.default".to_owned(),
            wire_book_snapshot("BINANCE.BTCUSDT", now + 20_000_000, 2, 205.0, 207.0),
        ),
    ];
    let nats_server = FakeNatsServer::start(1, messages);

    // TCP consumer accepting NDJSON lines from TcpSignalSink.
    let tcp_listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp sink listener");
    let tcp_addr = tcp_listener.local_addr().unwrap().to_string();
    let tcp_reader = thread::spawn(move || {
        let (stream, _) = tcp_listener.accept().expect("accept tcp sink");
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let reader = BufReader::new(stream);
        reader
            .lines()
            .map(|line| serde_json::from_str::<Value>(&line.expect("read line")).expect("json"))
            .collect::<Vec<_>>()
    });

    let dir = std::env::temp_dir().join(format!(
        "monte-signal-runner-tcp-int-{}-{}",
        std::process::id(),
        now
    ));
    fs::create_dir_all(&dir).unwrap();
    let cfg_path = dir.join("runner.json");
    fs::write(
        &cfg_path,
        json!({
            "group": "tcp_group",
            "signals": [
                {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
            ],
            "outputs": [
                {
                    "name": "btc_mid",
                    "signal_id": "Midpoint:btc",
                    "min_delta": 1.0
                }
            ],
            "sink": {"type": "tcp", "addr": tcp_addr}
        })
        .to_string(),
    )
    .unwrap();

    run_with_registry(
        [
            "--config".to_owned(),
            cfg_path.to_string_lossy().into_owned(),
            "--nats-url".to_owned(),
            format!("nats://{}", nats_server.addr),
            "--allow-unauthenticated-nats".to_owned(),
            "--max-packets".to_owned(),
            "3".to_owned(),
            "--status-every-messages".to_owned(),
            "0".to_owned(),
        ],
        &SignalRegistry::with_builtins(),
        None,
    )
    .expect("live tcp sink run completes");

    let _ = nats_server.finish();
    let lines = tcp_reader.join().expect("tcp reader thread");
    // Packet 1 (201.0) emits; Packet 2 (201.2, delta 0.2 < 1.0) suppressed; Packet 3 (206.0) emits!
    assert_eq!(lines.len(), 2, "got lines: {lines:?}");
    assert_eq!(lines[0]["group"], "tcp_group");
    assert_eq!(lines[0]["name"], "btc_mid");
    assert_eq!(lines[0]["value"], 201.0);
    assert_eq!(lines[0]["valid"], true);
    assert_eq!(lines[1]["value"], 206.0);
    assert_eq!(lines[1]["valid"], true);

    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn integration_unix_sink_streams_ndjson() {
    use std::os::unix::net::UnixListener;

    let now = now_timestamp_ns();
    // Keep Unix socket path short to stay within macOS's 104-byte SUN_LEN.
    let sock_path = PathBuf::from(format!(
        "/tmp/msr-{}-{}.sock",
        std::process::id(),
        now % 1_000_000
    ));
    let _ = fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path).expect("bind unix socket");

    let reader_handle = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("accept uds sink");
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        BufReader::new(stream)
            .lines()
            .map(|line| serde_json::from_str::<Value>(&line.expect("line")).expect("json"))
            .collect::<Vec<_>>()
    });

    let mut sink = RuntimeSignalSink::open(
        &monte_config::SignalSinkConfig::Unix {
            path: sock_path.to_string_lossy().into_owned(),
        },
        "127.0.0.1:4222",
    )
    .expect("open unix sink");
    assert!(sink.emit(&SignalEnvelope {
        schema_version: SIGNAL_ENVELOPE_SCHEMA_VERSION,
        session_id: "test-uds-session".to_owned(),
        sequence: 1,
        group: "uds_group".to_owned(),
        name: "fv".to_owned(),
        signal_id: SignalId::from("Midpoint:btc"),
        value: Some(SignalOutputValue::Number(42.25)),
        valid: true,
        event_ts_ns: now,
        received_ts_ns: now,
        published_ts_ns: now,
    }));
    drop(sink);

    let lines = reader_handle.join().expect("unix reader");
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["group"], "uds_group");
    assert_eq!(lines[0]["name"], "fv");
    assert_eq!(lines[0]["value"], 42.25);
    assert_eq!(lines[0]["valid"], true);

    let _ = fs::remove_file(&sock_path);
}

#[test]
fn crossed_book_emits_invalid_and_uncrossing_emits_valid() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "cross",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc_mid", "signal_id": "Midpoint:btc", "min_publish_interval_ms": 60000}
        ],
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert!(sink.envelopes[0].valid);

    // Crossed snapshot (bid 105 > ask 102) immediately flips invalid.
    let t1 = base_ns + 1_000_000;
    clock.advance_to(t1);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t1, 1, 105.0, 102.0),
        t1,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 2);
    assert!(!sink.envelopes[1].valid);
    assert_eq!(sink.envelopes[1].value, None);

    // Uncrossed snapshot immediately flips valid again bypassing 60s throttle.
    let t2 = base_ns + 2_000_000;
    clock.advance_to(t2);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t2, 2, 103.0, 105.0),
        t2,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 3);
    assert!(sink.envelopes[2].valid);
    assert_eq!(
        sink.envelopes[2].value,
        Some(SignalOutputValue::Number(104.0))
    );
}

#[test]
fn tcp_sink_reconnects_cleanly_after_peer_disconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp listener");
    let addr = listener.local_addr().unwrap().to_string();

    let server = thread::spawn(move || {
        // First connection: read 1 line and close abruptly.
        let (first, _) = listener.accept().expect("accept first");
        let _ = first.set_read_timeout(Some(Duration::from_secs(5)));
        let mut reader = BufReader::new(first);
        let mut line1 = String::new();
        reader.read_line(&mut line1).expect("read first line");
        drop(reader);

        // Second connection: read until a post-reconnect live update arrives
        // (the first line on reconnect may be the resync replay of value 1.0).
        let (second, _) = listener.accept().expect("accept reconnect");
        let _ = second.set_read_timeout(Some(Duration::from_secs(5)));
        let mut reader = BufReader::new(second);
        let mut received = Vec::new();
        for _ in 0..45 {
            let mut line = String::new();
            let read = reader.read_line(&mut line).expect("read reconnected line");
            if read == 0 {
                break;
            }
            let parsed = serde_json::from_str::<Value>(&line).unwrap();
            let done = parsed["value"].as_f64().is_some_and(|v| v >= 2.0);
            received.push(parsed);
            if done {
                break;
            }
        }
        (serde_json::from_str::<Value>(&line1).unwrap(), received)
    });

    let mut sink = RuntimeSignalSink::open(
        &monte_config::SignalSinkConfig::Tcp { addr },
        "127.0.0.1:4222",
    )
    .expect("open tcp sink");

    let make_env = |seq: u64, v: f64| SignalEnvelope {
        schema_version: SIGNAL_ENVELOPE_SCHEMA_VERSION,
        session_id: "test-tcp-session".to_owned(),
        sequence: seq,
        group: "recon".to_owned(),
        name: "fv".to_owned(),
        signal_id: SignalId::from("Midpoint:btc"),
        value: Some(SignalOutputValue::Number(v)),
        valid: true,
        event_ts_ns: 100,
        received_ts_ns: 100,
        published_ts_ns: 100,
    };

    assert!(sink.emit(&make_env(1, 1.0)));
    sink.flush();

    // Emit periodic updates until the peer's second connection receives one
    // after reconnect backoff (20ms in tests).
    for step in 2..=40_u64 {
        assert!(sink.emit(&make_env(step, step as f64)));
        thread::sleep(Duration::from_millis(15));
    }
    drop(sink);

    let (first, after_reconnect) = server.join().expect("server finishes");
    assert_eq!(first["value"], 1.0);
    assert!(
        after_reconnect
            .iter()
            .any(|msg| msg["value"].as_f64().is_some_and(|v| v >= 2.0)),
        "expected a post-reconnect update >= 2.0, got {after_reconnect:?}"
    );
}

#[test]
fn integration_live_loop_fires_time_clock_while_feed_is_idle() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake nats");
    let addr = listener.local_addr().unwrap().to_string();

    let server_handle = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("accept client");
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer
            .write_all(b"INFO {\"server_id\":\"fake\"}\r\n")
            .unwrap();
        writer.flush().unwrap();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line.trim_end() == "PING" {
                writer.write_all(b"PONG\r\n").unwrap();
                writer.flush().unwrap();
                break;
            }
        }
        // Packet 1 seeds the feed and starts TimeClock(0.05s).
        let ts1 = now_timestamp_ns();
        let p1 = wire_book_snapshot("BINANCE.BTCUSDT", ts1, 0, 100.0, 102.0);
        write!(
            writer,
            "MSG md.binance.btcusdt.default 1 {}\r\n{p1}\r\n",
            p1.len()
        )
        .unwrap();
        writer.flush().unwrap();

        // Pause 150ms so TimeClock(0.05s) fires at least once while NATS is idle!
        thread::sleep(Duration::from_millis(150));

        // Packet 2 ends the run via max_packets=2.
        let ts2 = now_timestamp_ns();
        let p2 = wire_book_snapshot("BINANCE.BTCUSDT", ts2, 1, 101.0, 103.0);
        write!(
            writer,
            "MSG md.binance.btcusdt.default 1 {}\r\n{p2}\r\n",
            p2.len()
        )
        .unwrap();
        writer.flush().unwrap();
        thread::sleep(Duration::from_millis(50));
    });

    let config = parse_config(json!({
        "group": "live_clock",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "TimeClock:c50", "type": "TimeClock", "interval_seconds": 0.05},
            {"id": "Constant:one", "type": "Constant", "value": 1.0},
            {
                "id": "Accumulator:ticks",
                "type": "Accumulator",
                "input_signal": "Constant:one",
                "snap_signal": "TimeClock:c50"
            }
        ],
        "outputs": [
            {"name": "clock_ticks", "signal_id": "Accumulator:ticks"}
        ],
        "sink": {"type": "stdout"}
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut client = NatsClient::connect(
        &addr,
        "test-signal-runner",
        &["md.binance.btcusdt.default".to_owned()],
    )
    .unwrap();
    let mut sink = RecordingSink::default();
    let summary = drive_live_loop(
        &mut runner,
        &mut client,
        &mut sink,
        &LiveLoopOptions {
            max_packets: Some(2),
            max_messages: None,
            status_every_messages: 0,
            busy_poll: false,
        },
    )
    .expect("live loop finishes");
    assert!(summary.contains("max_packets"), "{summary}");
    server_handle.join().unwrap();

    // Initial value (0.0) on packet 1 plus at least one TimeClock increment (>= 1.0)!
    assert!(
        sink.envelopes.len() >= 2,
        "expected TimeClock emissions during idle period, got: {:?}",
        sink.envelopes
    );
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(0.0))
    );
    let max_val = sink
        .envelopes
        .iter()
        .filter_map(|e| e.value.as_ref().and_then(SignalOutputValue::as_f64))
        .fold(0.0_f64, f64::max);
    assert!(max_val >= 1.0, "expected accumulator >= 1.0, got {max_val}");
}

#[test]
fn resolve_subjects_supports_explicit_channels_feed_overrides_and_rejects_multi_channel_wildcards()
{
    use monte_config::{OnchainBlocks, SignalRunnerFeedOverride};
    use std::collections::BTreeMap;

    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let eth = InstrumentId::from("OKX.ETHUSDT");
    let empty_overrides = BTreeMap::new();

    // Explicit non-default concrete channels and symbol/venue wildcards with a
    // concrete channel token are accepted.
    for (pattern, expected) in [
        ("md.binance.btcusdt.bbo", "md.binance.btcusdt.bbo"),
        ("md.binance.*.bbo", "md.binance.btcusdt.bbo"),
        ("md.*.*.default", "md.binance.btcusdt.default"),
    ] {
        let resolved = resolve_subjects(
            std::slice::from_ref(&btc),
            OnchainBlocks::Finalized,
            &empty_overrides,
            &[pattern.to_owned()],
        )
        .unwrap_or_else(|err| panic!("expected {pattern} to be accepted, got: {err}"));
        assert_eq!(resolved.subscribe, vec![pattern]);
        assert_eq!(
            resolved
                .expected_by_instrument
                .get(&btc)
                .map(String::as_str),
            Some(expected)
        );
    }

    // Multi-channel wildcard patterns are rejected with a clear error.
    for wildcard in ["md.binance.btcusdt.*", "md.binance.>", "md.*.*.*", "md.>"] {
        let err = resolve_subjects(
            std::slice::from_ref(&btc),
            OnchainBlocks::Finalized,
            &empty_overrides,
            &[wildcard.to_owned()],
        )
        .expect_err(&format!("expected wildcard {wildcard} to be rejected"));
        assert!(
            err.contains("more than one channel"),
            "wildcard={wildcard}: {err}"
        );
    }

    // Two distinct channels for the same feed are rejected.
    let err = resolve_subjects(
        std::slice::from_ref(&btc),
        OnchainBlocks::Finalized,
        &empty_overrides,
        &[
            "md.binance.btcusdt.default".to_owned(),
            "md.binance.btcusdt.bbo".to_owned(),
        ],
    )
    .expect_err("two channels for one feed must be rejected");
    assert!(err.contains("more than one channel"), "{err}");

    // Overlapping patterns matching the same subject are rejected.
    let err = resolve_subjects(
        std::slice::from_ref(&btc),
        OnchainBlocks::Finalized,
        &empty_overrides,
        &[
            "md.binance.btcusdt.bbo".to_owned(),
            "md.binance.*.bbo".to_owned(),
        ],
    )
    .expect_err("overlapping patterns must be rejected");
    assert!(err.contains("more than once"), "{err}");

    // feed_overrides derive per-feed channel and concrete subject when
    // configured_subjects is empty.
    let mut overrides = BTreeMap::new();
    overrides.insert(
        btc.clone(),
        SignalRunnerFeedOverride {
            channel: Some("bbo".to_owned()),
            subject: None,
            stale_age_seconds: Some(2.0),
            max_feed_silence_seconds: None,
        },
    );
    overrides.insert(
        eth.clone(),
        SignalRunnerFeedOverride {
            channel: None,
            subject: Some("custom.okx.eth".to_owned()),
            stale_age_seconds: None,
            max_feed_silence_seconds: None,
        },
    );
    let resolved = resolve_subjects(
        &[btc.clone(), eth.clone()],
        OnchainBlocks::Finalized,
        &overrides,
        &[],
    )
    .expect("feed_overrides resolve subjects");
    assert_eq!(
        resolved
            .expected_by_instrument
            .get(&btc)
            .map(String::as_str),
        Some("md.binance.btcusdt.bbo")
    );
    assert_eq!(
        resolved
            .expected_by_instrument
            .get(&eth)
            .map(String::as_str),
        Some("custom.okx.eth")
    );
    assert_eq!(
        resolved.subscribe,
        vec!["custom.okx.eth", "md.binance.btcusdt.bbo"]
    );

    // Per-feed stale_age_seconds override applies independently of global
    // stale_feed_age_seconds.
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "ov_stale",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "Midpoint:eth", "type": "Midpoint", "instrument": "OKX.ETHUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"},
            {"name": "eth", "signal_id": "Midpoint:eth"}
        ],
        "sink": {"type": "stdout"},
        "stale_feed_age_seconds": 30.0,
        "feed_overrides": {
            "BINANCE.BTCUSDT": {
                "channel": "bbo",
                "stale_age_seconds": 1.0
            }
        }
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    assert_eq!(
        runner.expected_subjects().get(&btc).map(String::as_str),
        Some("md.binance.btcusdt.bbo")
    );
    assert!(!runner.accepts_subject(&btc, "md.binance.btcusdt.default"));
    assert!(runner.accepts_subject(&btc, "md.binance.btcusdt.bbo"));

    let mut sink = RecordingSink::default();
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    runner.on_envelope(
        snapshot_envelope("OKX.ETHUSDT", base_ns, 0, 3000.0, 3002.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 2);

    // 2s-old packet: BTC (1s override) turns stale, ETH (30s global) stays valid.
    let t1 = base_ns + 5_000_000_000;
    clock.advance_to(t1);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t1 - 2_000_000_000, 1, 101.0, 103.0),
        t1,
        &mut sink,
    );
    runner.on_envelope(
        snapshot_envelope("OKX.ETHUSDT", t1 - 2_000_000_000, 1, 3010.0, 3012.0),
        t1,
        &mut sink,
    );
    let btc_valids: Vec<bool> = sink
        .envelopes
        .iter()
        .filter(|e| e.name == "btc")
        .map(|e| e.valid)
        .collect();
    let eth_valids: Vec<bool> = sink
        .envelopes
        .iter()
        .filter(|e| e.name == "eth")
        .map(|e| e.valid)
        .collect();
    assert_eq!(btc_valids, vec![true, false]);
    assert_eq!(eth_valids, vec![true, true]);

    // Sub-2s override recovers cleanly when fresh data (< 0.5s old) arrives.
    let t2 = t1 + 100_000_000;
    clock.advance_to(t2);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t2 - 100_000_000, 2, 102.0, 104.0),
        t2,
        &mut sink,
    );
    let btc_valids: Vec<bool> = sink
        .envelopes
        .iter()
        .filter(|e| e.name == "btc")
        .map(|e| e.valid)
        .collect();
    assert_eq!(btc_valids, vec![true, false, true]);
}

#[test]
fn overdue_gap_hold_and_silence_does_not_flap_valid_before_invalid() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "gap_silence",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"},
        "max_feed_silence_seconds": {
            "BINANCE.BTCUSDT": 3.0
        }
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    runner.set_gap_hold_ns(2_000_000_000); // 2s gap hold
    let mut sink = RecordingSink::default();

    // Seed BTC -> emits valid=true.
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    // Sequence gap at t=0.5s -> emits valid=false (hold until t=2.5s, silent after t=3.5s).
    let t_gap = base_ns + 500_000_000;
    clock.advance_to(t_gap);
    runner.on_envelope(
        empty_envelope("BINANCE.BTCUSDT", t_gap, 3),
        t_gap,
        &mut sink,
    );

    // Jump straight past BOTH gap-hold expiry (2.5s) AND silence deadline (3.5s).
    let t_both_overdue = t_gap + 5_000_000_000;
    clock.advance_to(t_both_overdue);
    runner.on_timed_event(t_both_overdue, &mut sink);

    let valids: Vec<bool> = sink.envelopes.iter().map(|e| e.valid).collect();
    assert_eq!(
        valids,
        vec![true, false],
        "must not emit a false valid=true recovery flap when silence is also overdue"
    );
    assert!(
        runner
            .market_data()
            .feed_is_stale(&InstrumentId::from("BINANCE.BTCUSDT"))
    );
}

#[test]
fn queued_eth_packets_do_not_starve_btc_silence_invalidation() {
    let config = parse_config(json!({
        "group": "no_starve",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "Midpoint:eth", "type": "Midpoint", "instrument": "OKX.ETHUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"},
            {"name": "eth", "signal_id": "Midpoint:eth"}
        ],
        "sink": {"type": "stdout"},
        "max_feed_silence_seconds": {
            "BINANCE.BTCUSDT": 0.05,
            "OKX.ETHUSDT": 30.0
        }
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    // Seed both feeds 120ms in the past so BTC's 50ms silence deadline is
    // already overdue when drive_live_loop begins.
    let seed_ts = now_timestamp_ns().saturating_sub(120_000_000);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", seed_ts, 0, 100.0, 102.0),
        seed_ts,
        &mut sink,
    );
    runner.on_envelope(
        snapshot_envelope("OKX.ETHUSDT", seed_ts, 0, 3000.0, 3002.0),
        seed_ts,
        &mut sink,
    );

    // Queue 100 ETH packets immediately on the NATS socket so
    // client.has_pending_data() is true throughout the burst.
    let now = now_timestamp_ns();
    let eth_burst: Vec<(String, String)> = (1..=100_u64)
        .map(|seq| {
            let bid = 3000.0 + seq as f64;
            (
                "md.okx.ethusdt.default".to_owned(),
                wire_book_snapshot("OKX.ETHUSDT", now + seq * 1_000, seq, bid, bid + 2.0),
            )
        })
        .collect();
    let server = FakeNatsServer::start(1, eth_burst);
    let mut client = NatsClient::connect(
        &server.addr,
        "test-no-starve",
        &[
            "md.binance.btcusdt.default".to_owned(),
            "md.okx.ethusdt.default".to_owned(),
        ],
    )
    .unwrap();
    // Give the fake server a moment to flush the burst into our recv buffer.
    thread::sleep(Duration::from_millis(30));

    let summary = drive_live_loop(
        &mut runner,
        &mut client,
        &mut sink,
        &LiveLoopOptions {
            max_packets: Some(100),
            max_messages: None,
            status_every_messages: 0,
            busy_poll: false,
        },
    )
    .expect("live loop finishes");
    assert!(summary.contains("max_packets"), "{summary}");
    drop(client);
    let _ = server.finish();

    let btc_valids: Vec<bool> = sink
        .envelopes
        .iter()
        .filter(|e| e.name == "btc")
        .map(|e| e.valid)
        .collect();
    assert_eq!(
        btc_valids,
        vec![true, false],
        "BTC silence invalidation must not be starved by 100 queued ETH packets"
    );
    // And verify the BTC invalidation happened BEFORE the ETH burst was drained!
    let btc_invalid_idx = sink
        .envelopes
        .iter()
        .position(|e| e.name == "btc" && !e.valid)
        .expect("btc invalidation emitted");
    assert_eq!(
        btc_invalid_idx, 2,
        "expected BTC invalidation right after initial BTC/ETH seeds"
    );
}

#[test]
fn strictly_older_offchain_packet_is_dropped_and_does_not_overwrite_fresh_book() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "ooo",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    // Fresh BBO 100/102 -> midpoint 101.0.
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(101.0))
    );

    // Delayed 90s-old BBO 10/12 in the same publisher session -> MUST be dropped!
    let t_recv = base_ns + 10_000_000;
    clock.advance_to(t_recv);
    let emitted = runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns - 90_000_000_000, 1, 10.0, 12.0),
        t_recv,
        &mut sink,
    );
    assert_eq!(emitted, 0, "strictly older packet must be dropped");
    assert_eq!(sink.envelopes.len(), 1);
    let mid_idx = runner
        .market_data()
        .signal_index(&SignalId::from("Midpoint:btc"))
        .unwrap();
    let snap = runner
        .market_data()
        .signal_snapshot_by_index(mid_idx)
        .unwrap();
    assert!(snap.is_valid);
    assert_eq!(snap.value, SignalValue::Number(101.0));
}

#[test]
fn failing_sink_does_not_advance_last_published_or_sequence_and_retries() {
    struct FailingSink {
        fail_next: usize,
        envelopes: Vec<SignalEnvelope>,
    }

    impl SignalSink for FailingSink {
        fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
            if self.fail_next > 0 {
                self.fail_next -= 1;
                return false;
            }
            self.envelopes.push(envelope.clone());
            true
        }
    }

    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "retry",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = FailingSink {
        fail_next: 0,
        envelopes: Vec::new(),
    };

    // Initial valid emission succeeds -> sequence = 1.
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert!(sink.envelopes[0].valid);
    assert_eq!(sink.envelopes[0].sequence, 1);

    // Crossed book triggers valid=false, but sink synchronously rejects it!
    sink.fail_next = 1;
    let t1 = base_ns + 1_000_000;
    clock.advance_to(t1);
    let emitted = runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t1, 1, 105.0, 102.0),
        t1,
        &mut sink,
    );
    assert_eq!(emitted, 0, "dropped emit must not count as emitted");
    assert_eq!(sink.envelopes.len(), 1);

    // Next update once the 50ms retry backoff elapses retries the valid=false
    // transition and succeeds with sequence = 2 (no lost invalidation, no sequence gap).
    let t2 = t1 + 50_000_000;
    clock.advance_to(t2);
    let emitted = runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t2, 2, 106.0, 102.0),
        t2,
        &mut sink,
    );
    assert_eq!(emitted, 1);
    assert_eq!(sink.envelopes.len(), 2);
    assert!(!sink.envelopes[1].valid);
    assert_eq!(sink.envelopes[1].value, None);
    assert_eq!(sink.envelopes[1].sequence, 2);
}

#[test]
fn tcp_sink_replays_current_invalid_state_after_reconnect_during_silence() {
    let listener1 = TcpListener::bind("127.0.0.1:0").expect("bind initial tcp listener");
    let addr = listener1.local_addr().unwrap();
    let addr_str = addr.to_string();

    let mut sink = RuntimeSignalSink::open(
        &monte_config::SignalSinkConfig::Tcp {
            addr: addr_str.clone(),
        },
        "127.0.0.1:4222",
    )
    .expect("open tcp sink");

    let env_valid = SignalEnvelope {
        schema_version: SIGNAL_ENVELOPE_SCHEMA_VERSION,
        session_id: "sess-resync".to_owned(),
        sequence: 1,
        group: "resync".to_owned(),
        name: "btc".to_owned(),
        signal_id: SignalId::from("Midpoint:btc"),
        value: Some(SignalOutputValue::Number(101.0)),
        valid: true,
        event_ts_ns: 100,
        received_ts_ns: 100,
        published_ts_ns: 100,
    };
    let env_invalid = SignalEnvelope {
        schema_version: SIGNAL_ENVELOPE_SCHEMA_VERSION,
        session_id: "sess-resync".to_owned(),
        sequence: 2,
        group: "resync".to_owned(),
        name: "btc".to_owned(),
        signal_id: SignalId::from("Midpoint:btc"),
        value: None,
        valid: false,
        event_ts_ns: 200,
        received_ts_ns: 200,
        published_ts_ns: 200,
    };

    // Connection 1 receives initial valid=true, then both connection and
    // listener shut down completely (simulating a peer crash/restart).
    let (first, _) = listener1.accept().expect("accept first connection");
    let _ = first.set_read_timeout(Some(Duration::from_secs(5)));
    assert!(sink.emit(&env_valid));
    sink.flush();
    let mut line1 = String::new();
    BufReader::new(first)
        .read_line(&mut line1)
        .expect("read valid line");
    let parsed1: Value = serde_json::from_str(&line1).unwrap();
    assert_eq!(parsed1["valid"], true);
    assert_eq!(parsed1["value"], 101.0);
    drop(listener1);

    // Emit valid=false while the peer is down -> dropped on wire, stored in
    // latest_by_output with needs_resync=true.
    thread::sleep(Duration::from_millis(30));
    assert!(sink.emit(&env_invalid));
    sink.flush();

    // Bring peer back up during complete silence (ZERO further emit calls!).
    thread::sleep(Duration::from_millis(40));
    let listener2 = TcpListener::bind(addr).expect("rebind tcp listener");
    let reader_handle = thread::spawn(move || {
        let second = accept_tcp_with_timeout(&listener2, Duration::from_secs(5));
        let _ = second.set_read_timeout(Some(Duration::from_secs(5)));
        let mut line2 = String::new();
        BufReader::new(second)
            .read_line(&mut line2)
            .expect("read resynced invalid line");
        serde_json::from_str::<Value>(&line2).expect("valid resync json")
    });

    let parsed2 = reader_handle.join().expect("reconnect reader joins");
    assert_eq!(parsed2["session_id"], "sess-resync");
    assert_eq!(parsed2["sequence"], 2);
    assert_eq!(parsed2["valid"], false);
    assert_eq!(parsed2["value"], Value::Null);
    drop(sink);
}

#[test]
fn min_publish_interval_flushes_trailing_edge_update_when_interval_elapses() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "trailing",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {
                "name": "btc",
                "signal_id": "Midpoint:btc",
                "min_publish_interval_ms": 100,
                "min_delta": 1.0
            }
        ],
        "sink": {"type": "stdout"}
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    // t = 0ms: seed 100/102 -> emits 101.0 (seq=1).
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(101.0))
    );

    // t = 30ms (< 100ms): large move to 105/107 (mid 106.0) -> suppressed by
    // min_publish_interval_ms, schedules trailing wakeup at t = 100ms.
    let t1 = base_ns + 30_000_000;
    clock.advance_to(t1);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t1, 1, 105.0, 107.0),
        t1,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    let due_ns = runner
        .next_health_event_ns()
        .expect("trailing throttle flush scheduled");
    assert_eq!(due_ns, base_ns + 100_000_000);

    // At t = 100ms with no new packets, health maintenance flushes 106.0!
    clock.advance_to(due_ns);
    let emitted = runner.on_health_maintenance(due_ns, &mut sink);
    assert_eq!(emitted, 1);
    assert_eq!(sink.envelopes.len(), 2);
    assert!(sink.envelopes[1].valid);
    assert_eq!(
        sink.envelopes[1].value,
        Some(SignalOutputValue::Number(106.0))
    );
    assert_eq!(sink.envelopes[1].event_ts_ns, t1);
    assert_eq!(sink.envelopes[1].received_ts_ns, due_ns);
    assert_eq!(sink.envelopes[1].sequence, 2);

    // Calling health maintenance again at due_ns does NOT re-emit.
    assert_eq!(runner.on_health_maintenance(due_ns, &mut sink), 0);
    assert_eq!(sink.envelopes.len(), 2);
}

#[test]
fn envelope_carries_stable_session_id_and_strictly_monotonic_sequence() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "meta",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "Midpoint:eth", "type": "Midpoint", "instrument": "OKX.ETHUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"},
            {"name": "eth", "signal_id": "Midpoint:eth"}
        ],
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    let t1 = base_ns + 1_000_000;
    clock.advance_to(t1);
    runner.on_envelope(
        snapshot_envelope("OKX.ETHUSDT", t1, 0, 3000.0, 3002.0),
        t1,
        &mut sink,
    );
    let t2 = base_ns + 2_000_000;
    clock.advance_to(t2);
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", t2, 1, 102.0, 104.0),
        t2,
        &mut sink,
    );

    assert_eq!(sink.envelopes.len(), 3);
    let expected_session = runner.session_id();
    assert!(!expected_session.is_empty());
    let sequences: Vec<u64> = sink.envelopes.iter().map(|e| e.sequence).collect();
    assert_eq!(sequences, vec![1, 2, 3]);
    for env in &sink.envelopes {
        assert_eq!(env.session_id, expected_session);
    }
}

#[test]
fn drive_live_loop_ignores_envelopes_on_unexpected_subject_for_tracked_instrument() {
    let now = now_timestamp_ns();
    // Server delivers an envelope for BINANCE.BTCUSDT on `default` (wrong
    // channel) followed by one on `bbo` (expected channel via feed_overrides).
    let messages = vec![
        (
            "md.binance.btcusdt.default".to_owned(),
            wire_book_snapshot("BINANCE.BTCUSDT", now, 0, 10.0, 12.0),
        ),
        (
            "md.binance.btcusdt.bbo".to_owned(),
            wire_book_snapshot("BINANCE.BTCUSDT", now + 10_000_000, 0, 100.0, 102.0),
        ),
    ];
    let server = FakeNatsServer::start(1, messages);
    let config = parse_config(json!({
        "group": "subj_filter",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"}
        ],
        "feed_overrides": {
            "BINANCE.BTCUSDT": {"channel": "bbo"}
        },
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut client = NatsClient::connect(
        &server.addr,
        "test-subj-filter",
        &["md.binance.btcusdt.bbo".to_owned()],
    )
    .unwrap();
    let mut sink = RecordingSink::default();

    let summary = drive_live_loop(
        &mut runner,
        &mut client,
        &mut sink,
        &LiveLoopOptions {
            max_packets: Some(1),
            max_messages: None,
            status_every_messages: 0,
            busy_poll: false,
        },
    )
    .expect("live loop finishes");
    assert!(summary.contains("max_packets"), "{summary}");
    drop(client);
    let _ = server.finish();

    // Only the `bbo` envelope (101.0) was applied; the `default` envelope
    // (11.0) was dropped by defense-in-depth subject filtering.
    assert_eq!(sink.envelopes.len(), 1);
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(101.0))
    );
}

#[test]
fn bbo_does_not_regress_after_publisher_session_change() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "bbo_restart",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    // Session "first", seq 0: 99/101 -> mid 100.0.
    runner.on_envelope(
        snapshot_envelope_in_session("BINANCE.BTCUSDT", base_ns, 0, "first", 99.0, 101.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 1);
    assert_eq!(
        sink.envelopes[0].value,
        Some(SignalOutputValue::Number(100.0))
    );

    // Session "second", seq 0: 100/102 -> mid 101.0 (publisher restart resets baseline once).
    let t1 = base_ns + 10_000_000;
    clock.advance_to(t1);
    runner.on_envelope(
        snapshot_envelope_in_session("BINANCE.BTCUSDT", t1, 0, "second", 100.0, 102.0),
        t1,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 2);
    assert_eq!(
        sink.envelopes[1].value,
        Some(SignalOutputValue::Number(101.0))
    );

    // Session "second", seq 1: 101/103 -> mid 102.0.
    let t2 = base_ns + 20_000_000;
    clock.advance_to(t2);
    runner.on_envelope(
        snapshot_envelope_in_session("BINANCE.BTCUSDT", t2, 1, "second", 101.0, 103.0),
        t2,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 3);
    assert_eq!(
        sink.envelopes[2].value,
        Some(SignalOutputValue::Number(102.0))
    );

    // Session "second", seq 2: delayed 90s-old BBO 10/12 MUST be dropped even
    // after a publisher restart (no recorder snapshot arrived in between).
    let t3 = base_ns + 30_000_000;
    clock.advance_to(t3);
    let emitted = runner.on_envelope(
        snapshot_envelope_in_session(
            "BINANCE.BTCUSDT",
            base_ns - 90_000_000_000,
            2,
            "second",
            10.0,
            12.0,
        ),
        t3,
        &mut sink,
    );
    assert_eq!(
        emitted, 0,
        "strictly older post-restart BBO must be dropped"
    );
    assert_eq!(sink.envelopes.len(), 3);

    // A later periodic recorder snapshot in session "second" is also dropped
    // because the live level BookSnapshot already reseeded the book.
    let t4 = base_ns + 40_000_000;
    clock.advance_to(t4);
    let recorder_packet = MarketDataPacket::new(vec![MarketDataUpdate::recorder_book_snapshot(
        BookSnapshot::new(
            t4,
            InstrumentId::from("BINANCE.BTCUSDT"),
            vec![FeedBookLevel::aggregate(50.0, 10.0)],
            vec![FeedBookLevel::aggregate(52.0, 10.0)],
        ),
    )]);
    let emitted = runner.on_envelope(
        ParsedEnvelope {
            meta: make_envelope_meta("BINANCE.BTCUSDT", t4, 3, "second"),
            packet: Some(recorder_packet),
        },
        t4,
        &mut sink,
    );
    assert_eq!(
        emitted, 0,
        "periodic recorder snapshot after level reseed must be dropped"
    );

    let mid_idx = runner
        .market_data()
        .signal_index(&SignalId::from("Midpoint:btc"))
        .unwrap();
    let snap = runner
        .market_data()
        .signal_snapshot_by_index(mid_idx)
        .unwrap();
    assert!(snap.is_valid);
    assert_eq!(snap.value, SignalValue::Number(102.0));
}

#[test]
fn rejected_silence_invalidation_schedules_own_retry_without_new_market_data() {
    struct OneRejection {
        reject_next_invalid: bool,
        accepted: Vec<SignalEnvelope>,
    }

    impl SignalSink for OneRejection {
        fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
            if !envelope.valid && self.reject_next_invalid {
                self.reject_next_invalid = false;
                return false;
            }
            self.accepted.push(envelope.clone());
            true
        }
    }

    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "silence_retry",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"},
        "max_feed_silence_seconds": {
            "BINANCE.BTCUSDT": 3.0
        }
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = OneRejection {
        reject_next_invalid: true,
        accepted: Vec::new(),
    };

    // Seed BTC -> emits valid=true (seq=1).
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.accepted.len(), 1);
    assert!(sink.accepted[0].valid);
    assert_eq!(sink.accepted[0].sequence, 1);

    // Silence deadline passes -> sink rejects valid=false on first attempt.
    let t_silent = base_ns + 4_000_000_000;
    clock.advance_to(t_silent);
    let emitted = runner.on_timed_event(t_silent, &mut sink);
    assert_eq!(
        emitted, 0,
        "rejected invalidation must not count as emitted"
    );
    assert_eq!(sink.accepted.len(), 1);

    // Runner must schedule its own bounded retry wakeup even with zero market data.
    let retry_at = runner
        .next_timed_event_ns()
        .expect("rejected silence invalidation must schedule a retry");
    assert_eq!(retry_at, t_silent + 50_000_000);

    // Advance to retry deadline with zero additional packets -> delivers valid=false!
    clock.advance_to(retry_at);
    let emitted = runner.on_timed_event(retry_at, &mut sink);
    assert_eq!(emitted, 1);

    let accepted: Vec<bool> = sink.accepted.iter().map(|e| e.valid).collect();
    assert_eq!(accepted, vec![true, false]);
    assert_eq!(sink.accepted[1].value, None);
    assert_eq!(sink.accepted[1].sequence, 2);
    assert_eq!(sink.accepted[1].event_ts_ns, t_silent);
    assert_eq!(runner.next_timed_event_ns(), None);
}

#[test]
fn reconnect_stream_replays_multiple_outputs_in_ascending_sequence_order() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp listener");
    let addr = listener.local_addr().unwrap().to_string();

    let server = thread::spawn(move || {
        // First connection: receive `z` (seq 1) then `a` (seq 2), then close peer.
        let (first, _) = listener.accept().expect("accept first");
        let _ = first.set_read_timeout(Some(Duration::from_secs(5)));
        let mut reader1 = BufReader::new(first);
        let mut initial = Vec::new();
        for _ in 0..2 {
            let mut line = String::new();
            reader1.read_line(&mut line).expect("read initial line");
            initial.push(serde_json::from_str::<Value>(&line).expect("valid initial json"));
        }
        drop(reader1);

        // Second connection: accept reconnect with zero new emits and read 2 resync lines.
        let (second, _) = listener.accept().expect("accept reconnect");
        let _ = second.set_read_timeout(Some(Duration::from_secs(5)));
        let mut reader2 = BufReader::new(second);
        let mut replayed = Vec::new();
        for _ in 0..2 {
            let mut line = String::new();
            reader2.read_line(&mut line).expect("read replayed line");
            replayed.push(serde_json::from_str::<Value>(&line).expect("valid replayed json"));
        }
        (initial, replayed)
    });

    let mut sink = RuntimeSignalSink::open(
        &monte_config::SignalSinkConfig::Tcp { addr },
        "127.0.0.1:4222",
    )
    .expect("open tcp sink");

    let make_env = |seq: u64, name: &str, value: f64| SignalEnvelope {
        schema_version: SIGNAL_ENVELOPE_SCHEMA_VERSION,
        session_id: "sess-order".to_owned(),
        sequence: seq,
        group: "order".to_owned(),
        name: name.to_owned(),
        signal_id: SignalId::from(format!("Midpoint:{name}")),
        value: Some(SignalOutputValue::Number(value)),
        valid: true,
        event_ts_ns: seq * 100,
        received_ts_ns: seq * 100,
        published_ts_ns: seq * 100,
    };

    assert!(sink.emit(&make_env(1, "z", 10.0)));
    assert!(sink.emit(&make_env(2, "a", 20.0)));
    sink.flush();

    let (initial, replayed) = server.join().expect("server thread finishes");
    drop(sink);

    let initial_seqs: Vec<u64> = initial
        .iter()
        .map(|v| v["sequence"].as_u64().unwrap())
        .collect();
    assert_eq!(initial_seqs, vec![1, 2]);

    let seqs: Vec<u64> = replayed
        .iter()
        .map(|v| v["sequence"].as_u64().unwrap())
        .collect();
    assert_eq!(seqs, vec![1, 2]);
    assert!(seqs[0] < seqs[1]);
    assert_eq!(replayed[0]["name"], "z");
    assert_eq!(replayed[1]["name"], "a");
}

#[test]
fn reconnect_nats_replays_multiple_outputs_in_ascending_sequence_order() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake nats listener");
    let addr = listener.local_addr().unwrap().to_string();

    let read_two_pubs = |stream: TcpStream| -> Vec<(String, Value)> {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer
            .write_all(b"INFO {\"server_id\":\"fake\"}\r\n")
            .unwrap();
        writer.flush().unwrap();
        let mut received = Vec::new();
        while received.len() < 2 {
            let mut line = String::new();
            let n = reader.read_line(&mut line).expect("read nats client line");
            assert!(n > 0, "unexpected EOF before 2 PUBs");
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed == "PING" {
                writer.write_all(b"PONG\r\n").unwrap();
                writer.flush().unwrap();
            } else if let Some(rest) = trimmed.strip_prefix("PUB ") {
                let parts: Vec<&str> = rest.split_whitespace().collect();
                let subject = parts[0].to_owned();
                let size: usize = parts.last().unwrap().parse().unwrap();
                let mut payload = vec![0_u8; size];
                reader.read_exact(&mut payload).unwrap();
                let mut crlf = [0_u8; 2];
                reader.read_exact(&mut crlf).unwrap();
                let parsed: Value = serde_json::from_slice(&payload).unwrap();
                received.push((subject, parsed));
            }
        }
        received
    };

    let server = thread::spawn(move || {
        let (first, _) = listener.accept().expect("accept first nats conn");
        let initial = read_two_pubs(first);
        // Dropping `first` closes the peer; NATS sink detects EOF and resyncs on reconnect.
        let (second, _) = listener.accept().expect("accept reconnected nats conn");
        let replayed = read_two_pubs(second);
        (initial, replayed)
    });

    let mut sink = NatsSignalSink::connect(addr, "signal".to_owned());
    let make_env = |seq: u64, name: &str, value: f64| SignalEnvelope {
        schema_version: SIGNAL_ENVELOPE_SCHEMA_VERSION,
        session_id: "sess-nats-order".to_owned(),
        sequence: seq,
        group: "order".to_owned(),
        name: name.to_owned(),
        signal_id: SignalId::from(format!("Midpoint:{name}")),
        value: Some(SignalOutputValue::Number(value)),
        valid: true,
        event_ts_ns: seq * 100,
        received_ts_ns: seq * 100,
        published_ts_ns: seq * 100,
    };

    assert!(sink.emit(&make_env(1, "z", 10.0)));
    assert!(sink.emit(&make_env(2, "a", 20.0)));
    sink.flush();

    let (initial, replayed) = server.join().expect("fake nats server finishes");
    drop(sink);

    let initial_seqs: Vec<u64> = initial
        .iter()
        .map(|(_, v)| v["sequence"].as_u64().unwrap())
        .collect();
    assert_eq!(initial_seqs, vec![1, 2]);

    let seqs: Vec<u64> = replayed
        .iter()
        .map(|(_, v)| v["sequence"].as_u64().unwrap())
        .collect();
    assert_eq!(seqs, vec![1, 2]);
    assert!(seqs[0] < seqs[1]);
    assert_eq!(replayed[0].0, "signal.order.z");
    assert_eq!(replayed[1].0, "signal.order.a");
}

#[test]
fn connect_tcp_with_timeout_bounds_connect_attempts() {
    use super::sink::connect_tcp_with_timeout;

    // 1. Live local listener connects cleanly within the timeout.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind local listener");
    let live_addr = listener.local_addr().unwrap().to_string();
    let stream = connect_tcp_with_timeout(&live_addr, Duration::from_secs(2))
        .expect("connect to live local listener");
    drop(stream);

    // 2. Zero deadline fails immediately with TimedOut even against a live listener.
    let err = connect_tcp_with_timeout(&live_addr, Duration::ZERO)
        .expect_err("zero deadline must time out immediately");
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    drop(listener);

    // 3. Closed loopback port returns promptly without hanging.
    let start = Instant::now();
    let err = connect_tcp_with_timeout(&live_addr, Duration::from_millis(500))
        .expect_err("closed loopback port must fail");
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "closed port connect took too long: {:?} ({err})",
        start.elapsed()
    );

    // 4. Non-routable TEST-NET-1 address is bounded by the tight connect timeout
    //    (returns TimedOut or unreachable quickly instead of hanging for the OS SYN timeout).
    let start = Instant::now();
    let err = connect_tcp_with_timeout("192.0.2.1:81", Duration::from_millis(50))
        .expect_err("non-routable address must fail within timeout");
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "non-routable TCP connect was not bounded by timeout: {:?} ({err})",
        start.elapsed()
    );
}

#[test]
fn feed_override_max_feed_silence_seconds_controls_silence_deadline() {
    let base_ns: u64 = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "ov_silence",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"},
            {"id": "Midpoint:eth", "type": "Midpoint", "instrument": "OKX.ETHUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"},
            {"name": "eth", "signal_id": "Midpoint:eth"}
        ],
        "sink": {"type": "stdout"},
        "stale_feed_age_seconds": 30.0,
        "feed_overrides": {
            "BINANCE.BTCUSDT": {
                "channel": "bbo",
                "stale_age_seconds": 10.0,
                "max_feed_silence_seconds": 3.0
            }
        }
    }));

    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();

    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    runner.on_envelope(
        snapshot_envelope("OKX.ETHUSDT", base_ns, 0, 3000.0, 3002.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.envelopes.len(), 2);

    // At +3.0s (at limit, not strictly past): BTC is still valid.
    let t_at_limit = base_ns + 3_000_000_000;
    clock.advance_to(t_at_limit);
    assert_eq!(runner.on_health_maintenance(t_at_limit, &mut sink), 0);

    // At +3.1s (past feed_overrides.max_feed_silence_seconds=3.0s, well before
    // stale_age_seconds=10.0s): BTC flips invalid while ETH (30s) stays valid.
    let t_past = base_ns + 3_100_000_000;
    clock.advance_to(t_past);
    let emitted = runner.on_health_maintenance(t_past, &mut sink);
    assert_eq!(emitted, 1);
    assert_eq!(sink.envelopes[2].name, "btc");
    assert!(!sink.envelopes[2].valid);
    assert_eq!(sink.envelopes[2].value, None);
    assert!(
        runner
            .market_data()
            .feed_is_valid(&InstrumentId::from("OKX.ETHUSDT"))
    );
}

fn accept_tcp_with_timeout(listener: &TcpListener, timeout: Duration) -> std::net::TcpStream {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                return stream;
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "timed out after {timeout:?} waiting for TCP reconnect"
                );
                thread::sleep(Duration::from_millis(5));
            }
            Err(err) => panic!("unexpected accept error: {err}"),
        }
    }
}

#[test]
fn rejected_emit_backoff_is_honored_across_intermediate_packets() {
    #[derive(Default)]
    struct RejectingSink {
        attempts: usize,
        accept: bool,
        emitted: Vec<SignalEnvelope>,
    }
    impl SignalSink for RejectingSink {
        fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
            self.attempts += 1;
            if self.accept {
                self.emitted.push(envelope.clone());
                true
            } else {
                false
            }
        }
        fn flush(&mut self) {}
        fn dropped_count(&self) -> u64 {
            0
        }
    }

    let base_ns: u64 = 1_700_000_000_000_000_000;
    let _clock = SimulatedClock::install(base_ns);
    let config = parse_config(json!({
        "group": "retry_test",
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "outputs": [
            {"name": "btc", "signal_id": "Midpoint:btc"}
        ],
        "sink": {"type": "stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RejectingSink::default();

    // First packet triggers emit attempt #1 -> rejected; backoff schedules retry at +50ms.
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base_ns, 0, 100.0, 102.0),
        base_ns,
        &mut sink,
    );
    assert_eq!(sink.attempts, 1);

    // Intermediate packets before +50ms must NOT hammer sink.emit().
    for step in 1..=5 {
        let ts = base_ns + step * 5_000_000; // +5ms..+25ms
        runner.on_envelope(
            snapshot_envelope(
                "BINANCE.BTCUSDT",
                ts,
                step,
                100.0 + step as f64,
                102.0 + step as f64,
            ),
            ts,
            &mut sink,
        );
    }
    assert_eq!(
        sink.attempts, 1,
        "backoff must suppress retries before due time"
    );

    // Once due (+50ms), retry fires and succeeds with latest state.
    sink.accept = true;
    let due_ns = base_ns + 50_000_000;
    let emitted = runner.on_health_maintenance(due_ns, &mut sink);
    assert_eq!(emitted, 1);
    assert_eq!(sink.attempts, 2);
    assert_eq!(sink.emitted.len(), 1);
    assert_eq!(
        sink.emitted[0].value,
        Some(SignalOutputValue::Number(106.0))
    );
}

#[test]
fn configured_subjects_reject_crlf_injection_and_empty_tokens() {
    let instruments = vec![InstrumentId::from("BINANCE.BTCUSDT")];
    let overrides = std::collections::BTreeMap::new();
    let err = resolve_subjects(
        &instruments,
        monte_config::OnchainBlocks::Finalized,
        &overrides,
        &[
            "md.binance.btcusdt.default".to_owned(),
            "x 99\r\nPUB evil 4\r\nhack".to_owned(),
        ],
    )
    .unwrap_err();
    assert!(err.contains("invalid NATS subject"), "{err}");

    let empty_tok = resolve_subjects(
        &instruments,
        monte_config::OnchainBlocks::Finalized,
        &overrides,
        &["md..default".to_owned()],
    )
    .unwrap_err();
    assert!(empty_tok.contains("invalid NATS subject"), "{empty_tok}");
}

#[test]
fn flush_waits_for_full_sink_queue_to_drain() {
    use std::sync::mpsc;
    enum Cmd {
        Item,
        Flush(mpsc::SyncSender<()>),
    }

    let (tx, rx) = mpsc::sync_channel::<Cmd>(2);
    tx.try_send(Cmd::Item).unwrap();
    tx.try_send(Cmd::Item).unwrap();

    let drained = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let worker_drained = std::sync::Arc::clone(&drained);
    let worker = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(25));
        for cmd in rx {
            match cmd {
                Cmd::Item => {
                    worker_drained.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                Cmd::Flush(ack) => {
                    let _ = ack.try_send(());
                    break;
                }
            }
        }
    });

    sink::flush_sync_sender(&tx, Cmd::Flush, Duration::from_secs(1));
    assert_eq!(
        drained.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "flush must retry when queue is full and wait for queued items to drain"
    );
    worker.join().unwrap();
}

#[test]
fn raw_market_data_subscriptions_are_inferred_and_gate_dependents() {
    let config = parse_config(json!({
        "group": "raw",
        "signals": [
            {"id":"AggressorTradeImpulse:q","type":"AggressorTradeImpulse",
             "attr":"quantity","instrument":"COINBASE.BTCUSD"},
            {"id":"TimeClock:c","type":"TimeClock","interval_seconds":0.1},
            {"id":"Accumulator:a","type":"Accumulator","input_signal":"AggressorTradeImpulse:q",
             "snap_signal":"TimeClock:c"}
        ],
        "outputs":[{"name":"total","signal_id":"Accumulator:a"}],
        "sink":{"type":"stdout"}
    }));
    let runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let instrument = InstrumentId::from("COINBASE.BTCUSD");
    assert_eq!(runner.feed_instruments(), std::slice::from_ref(&instrument));
    for id in ["AggressorTradeImpulse:q", "Accumulator:a"] {
        let required = runner
            .market_data()
            .signal_graph
            .required_instruments_for(&SignalId::from(id));
        assert_eq!(required, [instrument.clone()].into_iter().collect());
    }
}

#[test]
fn throttled_impulses_keep_their_value_and_event_time_after_packet_cleanup() {
    let base = 1_700_000_000_000_000_000;
    let clock = SimulatedClock::install(base);
    let config = parse_config(json!({
        "group":"impulses",
        "signals":[{"id":"TradeAttrImpulse:px","type":"TradeAttrImpulse",
                    "instrument":"BINANCE.BTCUSDT","attr":"price"}],
        "outputs":[{"name":"trade_px","signal_id":"TradeAttrImpulse:px","min_publish_interval_ms":100}],
        "sink":{"type":"stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();
    runner.on_envelope(
        snapshot_envelope("BINANCE.BTCUSDT", base, 0, 100.0, 102.0),
        base,
        &mut sink,
    );
    for seq in 1..=2 {
        let due = base + seq * 100_000_000;
        let ts = due - 50_000_000;
        clock.advance_to(ts);
        runner.on_envelope(
            trade_envelope("BINANCE.BTCUSDT", ts, seq, Side::Buy, 101.5, 2.0),
            ts,
            &mut sink,
        );
        assert_eq!(sink.envelopes.len(), seq as usize);
        clock.advance_to(due);
        assert_eq!(runner.on_timed_event(due, &mut sink), 1);
        let last = sink.envelopes.last().unwrap();
        assert_eq!(last.value, Some(SignalOutputValue::Number(101.5)));
        assert_eq!(last.event_ts_ns, ts);
    }
}

#[test]
fn misrouted_updates_cannot_seed_a_different_configured_feed() {
    let base = 1_700_000_000_000_000_000;
    let _clock = SimulatedClock::install(base);
    let config = parse_config(json!({
        "group":"routing",
        "signals":[
            {"id":"Midpoint:a","type":"Midpoint","instrument":"BINANCE.BTCUSDT"},
            {"id":"Midpoint:b","type":"Midpoint","instrument":"BINANCE.ETHUSDT"}
        ],
        "outputs":[{"name":"eth","signal_id":"Midpoint:b"}],
        "sink":{"type":"stdout"}
    }));
    let mut runner = SignalRunner::new(&config, &SignalRegistry::with_builtins()).unwrap();
    let mut sink = RecordingSink::default();
    let mut packet = snapshot_envelope("BINANCE.ETHUSDT", base, 0, 100.0, 102.0);
    packet.meta = make_envelope_meta("BINANCE.BTCUSDT", base, 0, "sess-1");
    assert_eq!(runner.on_envelope(packet, base, &mut sink), 0);
    assert_eq!(runner.invalid_feeds().len(), 2);
}
