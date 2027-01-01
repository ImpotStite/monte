use super::*;
use crate::bot::live::{LiveFeed, between_messages, drive_live};
use crate::bot::tests::{runtime_config_json, test_output};
use monte_core::Side;
use monte_core::clock::SimulatedClock;
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{FeedBookLevel, TradeUpdate};

const MS: u64 = 1_000_000;
const BASE_NS: u64 = 1_750_000_000_000_000_000;

fn lighter_runtime_config_json() -> &'static str {
    r#"{
        "strategy_id": "Strategy:lighter_eth_test",
        "venue": {
            "type": "Lighter",
            "instrument": "LIGHTER.ETHUSDCP",
            "tick_size": 0.01,
            "market_index": 0,
            "account_index": 1,
            "api_key_index": 4
        },
        "strategy": {
            "feeds": [
                { "instrument": "LIGHTER.ETHUSDCP" }
            ],
            "signals": [
                {
                    "id": "Microprice:mid",
                    "type": "Microprice",
                    "instrument": "LIGHTER.ETHUSDCP",
                    "exclude_own_orders": true
                }
            ],
            "actors": [
                {
                    "id": "Quoter:q",
                    "type": "Quoter",
                    "instrument": "LIGHTER.ETHUSDCP",
                    "valuation": "Microprice:mid",
                    "quantity": 0.5,
                    "iterations_max": 2,
                    "iterations_widen": 1,
                    "baseline_edge_bps": 2.5,
                    "prop_skew_entry": 0.5,
                    "prop_skew_exit": 0.5,
                    "prop_maintain": 0.5,
                    "prop_improve": 0.5,
                    "post_only": true
                }
            ],
            "pnl_mark_signal": "Microprice:mid",
            "pnl_monitor_params": {
                "drawdown_reduce": 100.0,
                "drawdown_shutdown": 200.0
            }
        }
    }"#
}

fn write_temp_sim_config(name: &str, json: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "monte-live-sim-{name}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("sim.json");
    fs::write(&path, json).unwrap();
    path
}

fn build_sim_runtime(
    config_json: &str,
    sim_config_json: Option<&str>,
) -> LiveRuntime<LiveSimVenue> {
    let mut config = RuntimeConfig::from_json(config_json).unwrap();
    config
        .strategy
        .pnl_monitor_params
        .pnl_mark_resume_delay_seconds = Some(0.0);
    let config = isolate_live_sim_config(&config).unwrap();
    let sim_path = sim_config_json.map(|body| write_temp_sim_config("cfg", body));
    let sink = open_post_trade_sink(&config, &test_output()).unwrap();
    let mut runtime = live_sim_runtime(
        &config,
        sink,
        sim_path.as_deref(),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    if let Some(path) = sim_path
        && let Some(dir) = path.parent()
    {
        let _ = fs::remove_dir_all(dir);
    }
    runtime.apply_initial_mode(Some(StrategyMode::Normal));
    runtime
}

fn feed_snapshot(
    runtime: &mut LiveRuntime<LiveSimVenue>,
    instrument: &str,
    packet_ts: u64,
    received_ts: u64,
    bid: f64,
    ask: f64,
) {
    let snapshot = MarketDataPacket::single(MarketDataUpdate::book_snapshot(BookSnapshot::new(
        packet_ts,
        instrument,
        vec![
            FeedBookLevel::aggregate(bid, 5.0),
            FeedBookLevel::aggregate(bid - 20.0, 5.0),
        ],
        vec![
            FeedBookLevel::aggregate(ask, 5.0),
            FeedBookLevel::aggregate(ask + 20.0, 5.0),
        ],
    )));
    runtime
        .on_market_data_packet(
            snapshot,
            received_ts,
            ActionLifecycleTimestamps::default(),
            None,
        )
        .unwrap();
}

fn feed_trade(
    runtime: &mut LiveRuntime<LiveSimVenue>,
    instrument: &str,
    packet_ts: u64,
    received_ts: u64,
    side: Side,
    price: f64,
    qty: f64,
) {
    let trade = MarketDataPacket::single(MarketDataUpdate::trade_update(
        instrument,
        TradeUpdate::new(packet_ts, side, price, qty),
    ));
    runtime
        .on_market_data_packet(
            trade,
            received_ts,
            ActionLifecycleTimestamps::default(),
            None,
        )
        .unwrap();
}

#[test]
fn live_sim_quotes_at_the_constant_edge_signal() {
    let _clock = SimulatedClock::install(BASE_NS);
    let mut config: serde_json::Value =
        serde_json::from_str(lighter_runtime_config_json()).unwrap();
    let strategy = &mut config["strategy"];
    strategy["signals"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id": "Constant:edge", "type": "Constant", "value": 5.0
        }));
    strategy["actors"][0]["baseline_edge_bps"] = serde_json::json!("Constant:edge");
    let mut runtime = build_sim_runtime(
        &config.to_string(),
        Some(
            r#"{ "default_alo_submit_latency_ms": 10, "default_non_alo_submit_latency_ms": 10, "default_cancel_latency_ms": 10 }"#,
        ),
    );
    feed_snapshot(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        BASE_NS,
        BASE_NS,
        1999.5,
        2000.5,
    );
    let prices: Vec<_> = runtime
        .runner
        .engine
        .order_manager
        .orders()
        .values()
        .filter(|order| order.is_open())
        .map(|order| order.price)
        .collect();
    assert_eq!(prices.len(), 2);
    assert!(
        prices.contains(&1999.0) && prices.contains(&2001.0),
        "{prices:?}"
    );
}

#[test]
fn live_runtime_batches_actor_valuations_but_keeps_marks_eager() {
    let _clock = SimulatedClock::install(BASE_NS);
    let mut config: serde_json::Value =
        serde_json::from_str(lighter_runtime_config_json()).unwrap();
    let strategy = &mut config["strategy"];
    strategy["signals"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id": "LinearCombination:fair",
            "type": "LinearCombination",
            "signals": ["Microprice:mid"],
            "weights": [1.0]
        }));
    strategy["actors"][0]["valuation"] = serde_json::json!("LinearCombination:fair");
    let snapshot = |bid: f64| {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            BASE_NS,
            "LIGHTER.ETHUSDCP",
            vec![FeedBookLevel::aggregate(bid, 5.0)],
            vec![FeedBookLevel::aggregate(bid + 2.0, 5.0)],
        ))
    };
    let fair = monte_core::SignalId::from("LinearCombination:fair");
    for (mark, expected_updates) in [("Microprice:mid", 1), ("LinearCombination:fair", 2)] {
        config["strategy"]["pnl_mark_signal"] = serde_json::json!(mark);
        let mut runtime = build_sim_runtime(
            &config.to_string(),
            Some(
                r#"{"default_alo_submit_latency_ms": 12, "default_non_alo_submit_latency_ms": 12, "default_cancel_latency_ms": 12}"#,
            ),
        );
        let data = &mut runtime.runner.engine.market_data;
        let packet = MarketDataPacket::new(vec![snapshot(100.0), snapshot(101.0)]);
        let notifications = data.on_packet_signal_notifications(packet);
        assert_eq!(
            notifications.iter().filter(|n| n.id == fair).count(),
            expected_updates,
            "PnL mark {mark}"
        );
        assert_eq!(
            data.signal_graph.signal_value(&fair),
            Some(monte_signals::SignalValue::Number(102.0))
        );
    }
}

#[test]
fn submit_and_cancel_latencies_are_enforced() {
    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{
                "default_alo_submit_latency_ms": 50, "default_non_alo_submit_latency_ms": 50,
                "default_cancel_latency_ms": 0,
                "simulators": [{"instrument": "LIGHTER.ETHUSDCP", "cancel_latency_ms": 40}]
            }"#,
        ),
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:lat_test");
    let mut stats = ShadowLiveStats::default();
    let inst = InstrumentId::from("LIGHTER.ETHUSDCP");

    feed_snapshot(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        BASE_NS,
        BASE_NS,
        2000.0,
        2001.0,
    );
    assert!(
        between_messages(&mut runtime, &comms, &mut stats)
            .unwrap()
            .is_none()
    );

    // Trade at +20ms (before 50ms submit latency) must NOT fill our pending bid.
    clock.advance_to(BASE_NS + 20 * MS);
    feed_trade(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        BASE_NS + 20 * MS,
        BASE_NS + 20 * MS,
        Side::Sell,
        1990.0,
        10.0,
    );
    assert_eq!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&inst),
        0.0
    );

    // Advance past 50ms submit latency so quotes rest, then request shutdown cancels (40ms latency).
    clock.advance_to(BASE_NS + 60 * MS);
    assert!(
        between_messages(&mut runtime, &comms, &mut stats)
            .unwrap()
            .is_none()
    );
    assert!(runtime.open_order_count() > 0);

    // Request cancel at +60ms (lands at +100ms). A crossing trade at +80ms must still fill us!
    runtime
        .runner
        .request_shutdown_cancels(BASE_NS + 60 * MS)
        .unwrap();
    clock.advance_to(BASE_NS + 80 * MS);
    feed_trade(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        BASE_NS + 80 * MS,
        BASE_NS + 80 * MS,
        Side::Sell,
        1990.0,
        10.0,
    );
    assert!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&inst)
            > 0.0,
        "trade arriving before cancel_latency_ms must fill the resting bid"
    );
}

#[test]
fn l2_level_venue_charges_fees_and_disables_own_order_subtraction() {
    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{ "default_alo_submit_latency_ms": 10, "default_non_alo_submit_latency_ms": 10, "default_cancel_latency_ms": 10 }"#,
        ),
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:l2_test");
    let mut stats = ShadowLiveStats::default();
    let inst = InstrumentId::from("LIGHTER.ETHUSDCP");

    // Seed bid=1999.99 / ask=2001.01 (mid=2000.50). With baseline_edge_bps=2.5,
    // the Quoter rests at the exact public BBO (1999.99 / 2001.01) for 0.5 ETH:
    // if `feeds_show_own_orders` were enabled, subtracting our simulated orders
    // would empty both sides and invalidate `Microprice:mid`.
    let snapshot = MarketDataPacket::single(MarketDataUpdate::book_snapshot(BookSnapshot::new(
        BASE_NS,
        "LIGHTER.ETHUSDCP",
        vec![FeedBookLevel::aggregate(1999.99, 0.5)],
        vec![FeedBookLevel::aggregate(2001.01, 0.5)],
    )));
    runtime
        .on_market_data_packet(
            snapshot,
            BASE_NS,
            ActionLifecycleTimestamps::default(),
            None,
        )
        .unwrap();
    clock.advance_to(BASE_NS + 15 * MS);
    assert!(
        between_messages(&mut runtime, &comms, &mut stats)
            .unwrap()
            .is_none()
    );
    let resting_prices: Vec<f64> = runtime
        .runner
        .engine
        .order_manager
        .orders()
        .values()
        .filter(|order| order.is_open())
        .map(|order| order.price)
        .collect();
    assert!(
        resting_prices.contains(&1999.99) && resting_prices.contains(&2001.01),
        "quoter must rest at exact public BBO to test own-order exclusion; got {resting_prices:?}"
    );
    // Re-feed a book update now that our simulated quotes are resting, so the
    // engine propagates any own-order updates into `Microprice:mid` (a second
    // BookSnapshot would be dropped by `without_seeded_recorder_snapshots`).
    // If `feeds_show_own_orders` were true, subtracting our 0.5 ETH quotes from
    // the 0.5 ETH public BBO would empty both sides and invalidate the mark.
    clock.advance_to(BASE_NS + 20 * MS);
    let refresh = MarketDataPacket::single(MarketDataUpdate::book_update(
        "LIGHTER.ETHUSDCP",
        monte_feed::BookUpdate::new(BASE_NS + 20 * MS, Side::Buy, 1999.99, 0.5, 0.5),
    ));
    runtime
        .on_market_data_packet(
            refresh,
            BASE_NS + 20 * MS,
            ActionLifecycleTimestamps::default(),
            None,
        )
        .unwrap();
    assert!(
        runtime.runner.engine.pnl_mark_values().is_some(),
        "simulated resting orders must not be subtracted from public L2 book"
    );

    // Trade through our resting bid on L2 book and verify fill + maker fee deduction
    // + packet-derived fill accounting.
    clock.advance_to(BASE_NS + 25 * MS);
    feed_trade(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        BASE_NS + 25 * MS,
        BASE_NS + 25 * MS,
        Side::Sell,
        1995.0,
        10.0,
    );
    let packet_events = runtime.take_packet_order_event_cycles();
    stats.record_order_event_cycles(&packet_events);
    assert!(
        stats.fill_records > 0,
        "packet-derived simulated fills should be counted in console stats"
    );
    let pos = runtime
        .runner
        .engine
        .strategy
        .position_for_instrument(&inst);
    assert!(pos > 0.0, "L2 crossing sell trade should fill resting bid");
    let total_fees: f64 = runtime
        .runner
        .engine
        .order_manager
        .orders()
        .values()
        .map(|order| order.fee_quote)
        .sum();
    assert!(
        total_fees > 0.0,
        "default Lighter maker fee (0.4 bps) should be charged on fill; fees={total_fees}"
    );
}

#[test]
fn recorder_clock_skew_does_not_affect_simulated_latencies() {
    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{ "default_alo_submit_latency_ms": 50, "default_non_alo_submit_latency_ms": 50, "default_cancel_latency_ms": 50 }"#,
        ),
    );
    let inst = InstrumentId::from("LIGHTER.ETHUSDCP");

    // Recorder timestamp is 5 seconds in the future vs local wall clock
    // (100x larger than the 50ms simulated latency, within the 30s stale limit).
    let skewed_future = BASE_NS + 5_000 * MS;
    feed_snapshot(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        skewed_future,
        BASE_NS,
        2000.0,
        2001.0,
    );

    // Trade arrives 10ms later on local clock (still skewed +5s on recorder clock):
    // must NOT trigger early activation before 50ms local submit latency.
    clock.advance_to(BASE_NS + 10 * MS);
    feed_trade(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        skewed_future + 10 * MS,
        BASE_NS + 10 * MS,
        Side::Sell,
        1990.0,
        10.0,
    );
    assert_eq!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&inst),
        0.0,
        "future recorder timestamp must not bypass submit latency"
    );

    // Past 50ms local clock (even with recorder timestamp 5s in the past), fill succeeds.
    clock.advance_to(BASE_NS + 60 * MS);
    let skewed_past = BASE_NS - 5_000 * MS;
    feed_trade(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        skewed_past,
        BASE_NS + 60 * MS,
        Side::Sell,
        1990.0,
        10.0,
    );
    assert!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&inst)
            > 0.0
    );
}

#[test]
fn quiet_feed_wakeup_and_graceful_shutdown_via_drive_live() {
    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        runtime_config_json(),
        Some(
            r#"{ "default_alo_submit_latency_ms": 30, "default_non_alo_submit_latency_ms": 30, "default_cancel_latency_ms": 20 }"#,
        ),
    );
    feed_snapshot(
        &mut runtime,
        "OKX.XAUUSDTP",
        BASE_NS,
        BASE_NS,
        2400.0,
        2401.0,
    );
    feed_snapshot(
        &mut runtime,
        "BINANCE.XAUTUSDTP",
        BASE_NS,
        BASE_NS,
        2400.0,
        2401.0,
    );
    feed_snapshot(
        &mut runtime,
        "KURU2.XAUT0USDC",
        BASE_NS,
        BASE_NS,
        2400.0,
        2401.0,
    );

    // Delayed submission advertises its activation deadline to the live loop.
    assert_eq!(
        runtime.runner.venue.next_event_ns(),
        Some(BASE_NS + 30 * MS)
    );

    // Drive the real `drive_live` loop on SimulatedClock: first wait hits the
    // exact 30ms timeout (Idle) to wake and accept quotes, then a heartbeat
    // message hits `max_messages = 1` and triggers graceful shutdown without
    // touching the process-global SHUTDOWN_REQUESTED flag.
    struct ClockSteppingFeed {
        idle_polls: usize,
        observed_first_timeout: Option<Duration>,
    }
    impl LiveFeed for ClockSteppingFeed {
        fn has_pending_data(&mut self) -> anyhow::Result<bool> {
            Ok(false)
        }
        fn next_message(
            &mut self,
            timeout: Duration,
            _busy_poll: bool,
        ) -> anyhow::Result<LiveRead> {
            if self.idle_polls == 0 {
                self.observed_first_timeout = Some(timeout);
                self.idle_polls += 1;
                monte_core::clock::sleep(timeout);
                return Ok(LiveRead::Idle);
            }
            Ok(LiveRead::Message(NatsMessage {
                subscription_id: 1,
                subject: "md.kuru2.xaut0usdc.default".to_owned(),
                reply: None,
                payload: br#"{"heartbeat":true}"#.to_vec(),
            }))
        }
    }

    let mut feed = ClockSteppingFeed {
        idle_polls: 0,
        observed_first_timeout: None,
    };
    let comms = strategy_control::StrategyComms::offline("Strategy:wakeup_test");
    let settings = ShadowLiveSettings {
        max_messages: Some(1),
        ..ShadowLiveSettings::default()
    };
    let summary = drive_live(&mut runtime, &mut feed, &comms, &settings, "test").unwrap();
    assert_eq!(feed.observed_first_timeout, Some(Duration::from_millis(30)));
    assert!(
        summary.contains("open_orders=0"),
        "graceful shutdown should cancel every simulated order: {summary}"
    );
    assert_eq!(runtime.open_order_count(), 0);
    assert!(clock.now_ns() >= BASE_NS + 50 * MS);
}

#[test]
fn isolate_live_sim_config_separates_identity_subjects_and_output_dir() {
    let config = RuntimeConfig::from_json(lighter_runtime_config_json()).unwrap();
    let isolated = isolate_live_sim_config(&config).unwrap();
    assert_eq!(
        isolated.strategy_id.as_ref().map(StrategyId::as_str),
        Some("Strategy:lighter_eth_test_sim")
    );
    // Even an ID already ending in `_sim` gets isolated from a live run with that ID.
    let again = isolate_live_sim_config(&isolated).unwrap();
    assert_eq!(
        again.strategy_id.as_ref().map(StrategyId::as_str),
        Some("Strategy:lighter_eth_test_sim_sim")
    );
    let live_out = run_output(&config, None).unwrap();
    let sim_out = run_output(&isolated, None).unwrap();
    assert_ne!(live_out.dir, sim_out.dir);
}

#[test]
fn sim_config_validation_and_cli_parsing() {
    let missing_config = CliArgs::parse([
        "--config".to_owned(),
        "runtime.json".to_owned(),
        "--strategy".to_owned(),
        "strategy.json".to_owned(),
        "--live-sim".to_owned(),
    ])
    .unwrap_err();
    assert!(missing_config.to_string().contains("--sim-config"));

    // Valid --live-sim with --sim-config
    let parsed = CliArgs::parse([
        "--config".to_owned(),
        "runtime.json".to_owned(),
        "--strategy".to_owned(),
        "strategy.json".to_owned(),
        "--live-sim".to_owned(),
        "--sim-config".to_owned(),
        "sim.json".to_owned(),
    ])
    .unwrap();
    assert!(matches!(
        parsed.mode,
        CliMode::LiveSim {
            sim_config: Some(_),
            ..
        }
    ));

    // --sim-config refused outside --live-sim (both --shadow-live and --live)
    for bad_mode in ["--shadow-live", "--live"] {
        let err = CliArgs::parse([
            "--config".to_owned(),
            "runtime.json".to_owned(),
            "--strategy".to_owned(),
            "strategy.json".to_owned(),
            bad_mode.to_owned(),
            "--sim-config".to_owned(),
            "sim.json".to_owned(),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("--live-sim"), "{bad_mode}: {err}");
    }

    // Starting position & fee override load cleanly
    let runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{
                "simulators": [{
                    "instrument": "LIGHTER.ETHUSDCP",
                    "alo_submit_latency_ms": 0, "non_alo_submit_latency_ms": 0,
                    "cancel_latency_ms": 0
                }],
                "starting_positions": { "LIGHTER.ETHUSDCP": 1.25 },
                "fees_bps": { "LIGHTER.ETHUSDCP": { "maker": 0.0, "taker": 2.0 } }
            }"#,
        ),
    );
    assert_eq!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&InstrumentId::from("LIGHTER.ETHUSDCP")),
        1.25
    );

    // Non-zero --prod-strategy-id is refused under --live-sim.
    let prod_id_err = CliArgs::parse([
        "--config".to_owned(),
        "runtime.json".to_owned(),
        "--strategy".to_owned(),
        "strategy.json".to_owned(),
        "--prod-strategy-id".to_owned(),
        "42".to_owned(),
        "--live-sim".to_owned(),
    ])
    .unwrap_err();
    assert!(prod_id_err.to_string().contains("--prod-strategy-id"));

    // Unknown field, negative fill delta, non-positive max_feed_age_seconds,
    // duplicate simulator, and unknown instrument are rejected.
    let config = RuntimeConfig::from_json(lighter_runtime_config_json()).unwrap();
    for (label, body, expected_fragment) in [
        ("missing_all", "{}", "missing alo_submit_latency_ms"),
        (
            "missing_non_alo_submit",
            r#"{"default_alo_submit_latency_ms":0,"default_cancel_latency_ms":0}"#,
            "missing non_alo_submit_latency_ms",
        ),
        (
            "missing_cancel",
            r#"{"default_alo_submit_latency_ms":0,"default_non_alo_submit_latency_ms":0}"#,
            "missing cancel_latency_ms",
        ),
        (
            "replaced_shared_submit",
            r#"{"default_submit_latency_ms":10}"#,
            "expected one of `default_alo_submit_latency_ms`, `default_non_alo_submit_latency_ms`",
        ),
        (
            "unknown_field",
            r#"{ "simulators": [{ "instrument": "LIGHTER.ETHUSDCP", "unknown_latency_ms": 5 }] }"#,
            "unknown field",
        ),
        (
            "negative_default_fill_delta",
            r#"{ "default_fill_delta_vs_md_ms": -5 }"#,
            "non-negative",
        ),
        (
            "negative_per_instrument_fill_delta",
            r#"{ "simulators": [{ "instrument": "LIGHTER.ETHUSDCP", "fill_delta_vs_md_ms": -5 }] }"#,
            "non-negative",
        ),
        (
            "zero_max_feed_age",
            r#"{ "max_feed_age_seconds": 0.0 }"#,
            "finite and positive",
        ),
        (
            "negative_max_feed_age",
            r#"{ "max_feed_age_seconds": -1.0 }"#,
            "finite and positive",
        ),
        (
            "duplicate_simulator",
            r#"{ "simulators": [{ "instrument": "LIGHTER.ETHUSDCP" }, { "instrument": "LIGHTER.ETHUSDCP" }] }"#,
            "more than once",
        ),
        (
            "unknown_instrument",
            r#"{ "starting_positions": { "KURU2.MONUSDC": 1.0 } }"#,
            "KURU2.MONUSDC",
        ),
    ] {
        let path = write_temp_sim_config(label, body);
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let err = live_sim_runtime(&config, sink, Some(&path), &SignalRegistry::with_builtins())
            .err()
            .unwrap_or_else(|| panic!("{label} should have failed"));
        if let Some(dir) = path.parent() {
            let _ = fs::remove_dir_all(dir);
        }
        assert!(
            err.to_string().contains(expected_fragment),
            "{label}: expected {expected_fragment:?} in {err}"
        );
    }
}

#[test]
fn fill_delta_vs_md_ms_delays_fill_notification_and_schedules_wakeup() {
    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{
                "default_alo_submit_latency_ms": 10, "default_non_alo_submit_latency_ms": 10,
                "default_cancel_latency_ms": 10,
                "default_fill_delta_vs_md_ms": 40
            }"#,
        ),
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:fill_delta_test");
    let mut stats = ShadowLiveStats::default();
    let instrument = InstrumentId::from("LIGHTER.ETHUSDCP");

    feed_snapshot(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        BASE_NS,
        BASE_NS,
        2000.0,
        2001.0,
    );
    clock.advance_to(BASE_NS + 10 * MS);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert!(runtime.open_order_count() >= 1);

    // Aggressive sell through our resting bid fills at +20ms, but fill
    // notification is delayed by 40ms (until +60ms).
    let trade_ts = BASE_NS + 20 * MS;
    clock.advance_to(trade_ts);
    feed_trade(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        trade_ts,
        trade_ts,
        Side::Sell,
        1990.0,
        1.0,
    );
    // Drain any immediate post-trade responses and advance past the 10ms order
    // latency so only the 40ms delayed fill notification remains pending.
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    clock.advance_to(trade_ts + 10 * MS);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&instrument),
        0.0,
        "fill notification should wait for fill_delta_vs_md_ms"
    );
    assert_eq!(
        runtime.runner.venue.next_event_ns(),
        Some(trade_ts + 40 * MS),
        "simulator should schedule wakeup when delayed fill notification comes due"
    );

    // Just before +60ms: still not delivered.
    clock.advance_to(trade_ts + 39 * MS);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&instrument),
        0.0
    );

    // At +60ms: fill notification arrives and updates position.
    clock.advance_to(trade_ts + 40 * MS);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&instrument)
            > 0.0,
        "delayed fill notification should arrive at trade_ts + fill_delta_vs_md_ms"
    );
}

fn hyperliquid_runtime_config_json() -> &'static str {
    r#"{
        "strategy_id": "Strategy:hl_btc_test",
        "venue": {
            "type": "Hyperliquid",
            "instrument": "HYPERLIQUID.BTCUSDCP",
            "native_id": "BTC",
            "leverage": 5,
            "tick_size": 1.0
        },
        "strategy": {
            "feeds": [
                { "instrument": "HYPERLIQUID.BTCUSDCP" }
            ],
            "signals": [
                {
                    "id": "Microprice:mid",
                    "type": "Microprice",
                    "instrument": "HYPERLIQUID.BTCUSDCP",
                    "exclude_own_orders": true
                }
            ],
            "actors": [
                {
                    "id": "Quoter:q",
                    "type": "Quoter",
                    "instrument": "HYPERLIQUID.BTCUSDCP",
                    "valuation": "Microprice:mid",
                    "quantity": 0.1,
                    "iterations_max": 2,
                    "iterations_widen": 1,
                    "baseline_edge_bps": 2.5,
                    "prop_skew_entry": 0.5,
                    "prop_skew_exit": 0.5,
                    "prop_maintain": 0.5,
                    "prop_improve": 0.5,
                    "post_only": true
                }
            ],
            "pnl_mark_signal": "Microprice:mid",
            "pnl_monitor_params": {
                "drawdown_reduce": 100.0,
                "drawdown_shutdown": 200.0
            }
        }
    }"#
}

#[test]
fn overdue_timer_preempts_busy_feed_without_triggering_feed_silence() {
    use crate::bot::live::{OVERDUE_TIMER_PREEMPT_NS, overdue_timer_preempts_feed};

    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{ "default_alo_submit_latency_ms": 50, "default_non_alo_submit_latency_ms": 50, "default_cancel_latency_ms": 50 }"#,
        ),
    );
    assert!(runtime.runner.venue.prioritizes_overdue_timers());

    assert!(!overdue_timer_preempts_feed(
        true,
        Some(BASE_NS),
        BASE_NS + OVERDUE_TIMER_PREEMPT_NS - 1
    ));
    assert!(overdue_timer_preempts_feed(
        true,
        Some(BASE_NS),
        BASE_NS + OVERDUE_TIMER_PREEMPT_NS
    ));
    assert!(!overdue_timer_preempts_feed(
        false,
        Some(BASE_NS),
        BASE_NS + OVERDUE_TIMER_PREEMPT_NS
    ));
    assert!(!overdue_timer_preempts_feed(true, None, BASE_NS));

    // Seed the feed, then jump clock past both the markout timer (+100ms
    // overdue) and the 30s off-chain feed-silence limit while a busy feed
    // reports `has_pending_data() == true`. Overdue timer preemption must run
    // the timer WITHOUT marking the feed stale while packets are queued.
    feed_snapshot(
        &mut runtime,
        "LIGHTER.ETHUSDCP",
        BASE_NS,
        BASE_NS,
        2000.0,
        2001.0,
    );
    assert!(runtime.runner.engine.feeds_valid());

    clock.advance_to(BASE_NS + 35_000 * MS);
    struct BusyFeedOnce {
        reads: usize,
    }
    impl LiveFeed for BusyFeedOnce {
        fn has_pending_data(&mut self) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn next_message(
            &mut self,
            _timeout: Duration,
            _busy_poll: bool,
        ) -> anyhow::Result<LiveRead> {
            self.reads += 1;
            // After the overdue timer preempts and runs, deliver one heartbeat
            // so `max_messages: Some(1)` exits cleanly.
            Ok(LiveRead::Message(
                monte_market_data::live_consume::NatsMessage {
                    subscription_id: 1,
                    subject: "md.heartbeat".to_owned(),
                    reply: None,
                    payload: br#"{"type":"heartbeat"}"#.to_vec(),
                },
            ))
        }
    }
    let mut feed = BusyFeedOnce { reads: 0 };
    let comms = strategy_control::StrategyComms::offline("Strategy:preempt_test");
    let settings = ShadowLiveSettings {
        max_messages: Some(1),
        ..ShadowLiveSettings::default()
    };
    drive_live(&mut runtime, &mut feed, &comms, &settings, "test").unwrap();
    assert_eq!(feed.reads, 1);
    assert!(
        runtime
            .next_preemptible_timer_ns()
            .is_some_and(|next| next >= BASE_NS + 35_000 * MS),
        "overdue markout timer should have preempted the busy feed and caught up to now"
    );
    assert!(
        runtime.runner.engine.feeds_valid(),
        "overdue timer preemption must not mark a feed silent while packets are queued"
    );
}

#[test]
fn backlog_recovery_snapshot_venue_gates_cancels_silence_empty_and_quiet_snapshots() {
    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        hyperliquid_runtime_config_json(),
        Some(
            r#"{
                "default_alo_submit_latency_ms": 10, "default_non_alo_submit_latency_ms": 10,
                "default_cancel_latency_ms": 3000,
                "max_feed_age_seconds": 2.0,
                "starting_positions": { "HYPERLIQUID.BTCUSDCP": 0.75 }
            }"#,
        ),
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:backlog_snap_test");
    let mut stats = ShadowLiveStats::default();
    let instrument = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
    let make_meta = |published_ns: Option<u64>, seq: u64| EnvelopeMeta {
        feed_id: "hyperliquid".to_owned(),
        exchange: "HYPERLIQUID".to_owned(),
        instrument: instrument.clone(),
        channel: "l2".to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(seq),
        publisher_session_id: Some("sess-1".to_owned()),
        event_ts_ns: published_ns,
        received_ts_ns: published_ns,
        normalized_ts_ns: published_ns,
        published_ts_ns: published_ns,
    };
    let make_snapshot_envelope =
        |published_ns: Option<u64>, packet_ts: u64, seq: u64| ParsedEnvelope {
            meta: make_meta(published_ns, seq),
            packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
                BookSnapshot::new(
                    packet_ts,
                    "HYPERLIQUID.BTCUSDCP",
                    vec![
                        FeedBookLevel::aggregate(100_000.0, 5.0),
                        FeedBookLevel::aggregate(99_990.0, 5.0),
                    ],
                    vec![
                        FeedBookLevel::aggregate(100_010.0, 5.0),
                        FeedBookLevel::aggregate(100_020.0, 5.0),
                    ],
                ),
            ))),
        };

    // Missing published_ts_ns degrades gracefully (not treated as stale).
    let no_pub_env = make_snapshot_envelope(None, BASE_NS, 1);
    assert!(
        runtime
            .backlog_delivery_gate(&no_pub_env, BASE_NS)
            .unwrap()
            .is_none()
    );
    let cycles = runtime.on_envelope(no_pub_env, BASE_NS).unwrap();
    let actions: Vec<_> = cycles
        .iter()
        .flat_map(|cycle| &cycle.action_records)
        .collect();
    assert!(!actions.is_empty());
    for action in actions {
        let trigger = action.market_data_trigger.as_ref().unwrap();
        assert_eq!(trigger.exchange, "HYPERLIQUID");
        assert_eq!(trigger.instrument, instrument);
        assert_eq!(trigger.channel.as_deref(), Some("l2"));
        assert_eq!(trigger.publisher_session_id.as_deref(), Some("sess-1"));
        assert_eq!(trigger.publisher_sequence, Some(1));
        assert_eq!(trigger.source_sequence, None);
    }
    clock.advance_to(BASE_NS + 10 * MS);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert!(runtime.runner.engine.feeds_valid());
    assert!(runtime.open_order_count() >= 1);

    // Delivery lags > 2s behind: cancels orders (3s cancel latency) and marks feed gapped.
    let stale_recv = BASE_NS + 3_500 * MS;
    clock.advance_to(stale_recv);
    let stale_env = make_snapshot_envelope(Some(BASE_NS + 100 * MS), BASE_NS + 100 * MS, 2);
    let cancel_cycles = runtime
        .backlog_delivery_gate(&stale_env, stale_recv)
        .unwrap()
        .expect("stale envelope should be discarded and trigger recovery");
    assert_eq!(
        cancel_cycles[0].action_records[0]
            .market_data_trigger
            .as_ref()
            .unwrap()
            .publisher_sequence,
        Some(2)
    );
    assert!(!runtime.runner.engine.feeds_valid());
    assert_eq!(runtime.backlog_recovery.episodes(), 1);
    assert_eq!(runtime.backlog_recovery.waiting_count(), 1);
    assert_eq!(runtime.backlog_recovery.gapped_count(), 1);
    assert!(runtime.backlog_recovery.is_draining());

    // Fresh snapshot inside the 2s quiet window is discarded (#2).
    let during_quiet = stale_recv + 1_000 * MS;
    clock.advance_to(during_quiet);
    let quiet_env = make_snapshot_envelope(Some(during_quiet), during_quiet, 3);
    assert!(
        runtime
            .backlog_delivery_gate(&quiet_env, during_quiet)
            .unwrap()
            .is_some()
    );
    assert!(runtime.backlog_recovery.is_draining());

    // Past the 2s quiet window (+2.1s), cancels have NOT drained yet (3s cancel
    // latency), so a fresh snapshot must still be discarded (#3).
    let before_cancels_drain = stale_recv + 2_100 * MS;
    clock.advance_to(before_cancels_drain);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert!(runtime.open_order_count() >= 1);
    let blocked_env = make_snapshot_envelope(Some(before_cancels_drain), before_cancels_drain, 4);
    assert!(
        runtime
            .backlog_delivery_gate(&blocked_env, before_cancels_drain)
            .unwrap()
            .is_some()
    );
    assert!(!runtime.backlog_recovery.is_draining());
    assert_eq!(runtime.backlog_recovery.waiting_count(), 1);

    // Advance past 3s cancel latency so simulated cancels drain.
    let after_cancels = stale_recv + 3_100 * MS;
    clock.advance_to(after_cancels);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(runtime.open_order_count(), 0);

    // Non-snapshot trade update is discarded (#4).
    let trade_env = ParsedEnvelope {
        meta: make_meta(Some(after_cancels), 5),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::trade_update(
            "HYPERLIQUID.BTCUSDCP",
            TradeUpdate::new(after_cancels, Side::Buy, 100_005.0, 0.1),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&trade_env, after_cancels)
            .unwrap()
            .is_some()
    );

    // Empty BookSnapshot unseed marker is rejected (#5).
    let empty_snap_env = ParsedEnvelope {
        meta: make_meta(Some(after_cancels), 6),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                after_cancels,
                "HYPERLIQUID.BTCUSDCP",
                Vec::<FeedBookLevel>::new(),
                Vec::<FeedBookLevel>::new(),
            ),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&empty_snap_env, after_cancels)
            .unwrap()
            .is_some()
    );

    // Snapshot with genuinely stale packet_ts (> 30s STALE_FEED_AGE_NS) is rejected (#6).
    let wait_ts = after_cancels + 32_000 * MS;
    clock.advance_to(wait_ts);
    let stale_pkt_env = make_snapshot_envelope(Some(wait_ts), BASE_NS, 7);
    assert!(
        runtime
            .backlog_delivery_gate(&stale_pkt_env, wait_ts)
            .unwrap()
            .is_some()
    );
    assert_eq!(runtime.backlog_recovery.waiting_count(), 1);

    // A quiet-book snapshot (packet_ts 5s old, > 2s max_feed_age_seconds but
    // within 30s STALE_FEED_AGE_NS, with fresh published_ts_ns) resynchronizes
    // the feed and preserves simulated position.
    let fresh_ts = wait_ts + 100 * MS;
    clock.advance_to(fresh_ts);
    let quiet_book_snap = make_snapshot_envelope(Some(fresh_ts), fresh_ts - 5_000 * MS, 8);
    assert!(
        runtime
            .backlog_delivery_gate(&quiet_book_snap, fresh_ts)
            .unwrap()
            .is_none()
    );
    assert_eq!(runtime.backlog_recovery.waiting_count(), 0);
    assert_eq!(runtime.backlog_recovery.gapped_count(), 0);
    runtime.on_envelope(quiet_book_snap, fresh_ts).unwrap();
    assert!(runtime.runner.engine.feeds_valid());
    assert_eq!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&instrument),
        0.75,
        "backlog recovery must preserve simulated positions"
    );
    assert_eq!(runtime.backlog_recovery.discarded(), 6);
}

#[test]
fn backlog_recovery_incremental_venue_resumes_without_snapshot_and_handles_boundary() {
    let clock = SimulatedClock::install(BASE_NS);
    let mut runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{
                "default_alo_submit_latency_ms": 10, "default_non_alo_submit_latency_ms": 10,
                "default_cancel_latency_ms": 10,
                "max_feed_age_seconds": 2.0,
                "starting_positions": { "LIGHTER.ETHUSDCP": 0.5 }
            }"#,
        ),
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:backlog_inc_test");
    let mut stats = ShadowLiveStats::default();
    let instrument = InstrumentId::from("LIGHTER.ETHUSDCP");
    let make_meta = |published_ns: u64, seq: u64| EnvelopeMeta {
        feed_id: "lighter".to_owned(),
        exchange: "LIGHTER".to_owned(),
        instrument: instrument.clone(),
        channel: "book".to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(seq),
        publisher_session_id: Some("sess-1".to_owned()),
        event_ts_ns: Some(published_ns),
        received_ts_ns: Some(published_ns),
        normalized_ts_ns: Some(published_ns),
        published_ts_ns: Some(published_ns),
    };

    // Seed Lighter once (as happens on WS connect).
    let init = ParsedEnvelope {
        meta: make_meta(BASE_NS, 1),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                BASE_NS,
                "LIGHTER.ETHUSDCP",
                vec![FeedBookLevel::aggregate(2000.0, 5.0)],
                vec![FeedBookLevel::aggregate(2001.0, 5.0)],
            ),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&init, BASE_NS)
            .unwrap()
            .is_none()
    );
    runtime.on_envelope(init, BASE_NS).unwrap();
    clock.advance_to(BASE_NS + 10 * MS);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert!(runtime.runner.engine.feeds_valid());

    // Stale envelope triggers recovery: Lighter is gapped, NOT waiting for a periodic snapshot.
    let stale_recv = BASE_NS + 3_500 * MS;
    clock.advance_to(stale_recv);
    let stale_trade = ParsedEnvelope {
        meta: make_meta(BASE_NS + 100 * MS, 2),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::trade_update(
            "LIGHTER.ETHUSDCP",
            TradeUpdate::new(BASE_NS + 100 * MS, Side::Buy, 2000.5, 0.1),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&stale_trade, stale_recv)
            .unwrap()
            .is_some()
    );
    assert_eq!(runtime.backlog_recovery.episodes(), 1);
    assert_eq!(runtime.backlog_recovery.gapped_count(), 1);
    assert_eq!(runtime.backlog_recovery.waiting_count(), 0);
    assert!(!runtime.runner.engine.feeds_valid());

    // Drain cancels, then send a fresh trade at exact `stale_recv + quiet_ns` boundary:
    // incremental venue resumes directly without needing a BookSnapshot.
    clock.advance_to(stale_recv + 20 * MS);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(runtime.open_order_count(), 0);

    // Also verify that if the feed was marked stale before resuming, the
    // admitted envelope is not double-recorded in FeedSilence (which would
    // skip `update_feed_age` and leave the feed stuck stale).
    runtime
        .runner
        .engine
        .market_data
        .set_feed_stale(&instrument, true);
    let exact_boundary = stale_recv + 2_000 * MS;
    clock.advance_to(exact_boundary);
    let fresh_trade = ParsedEnvelope {
        meta: make_meta(exact_boundary, 3),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::trade_update(
            "LIGHTER.ETHUSDCP",
            TradeUpdate::new(exact_boundary, Side::Buy, 2000.5, 0.1),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&fresh_trade, exact_boundary)
            .unwrap()
            .is_none()
    );
    assert_eq!(runtime.backlog_recovery.gapped_count(), 0);
    assert!(!runtime.backlog_recovery.is_draining());
    runtime.on_envelope(fresh_trade, exact_boundary).unwrap();
    assert!(
        runtime.runner.engine.feeds_valid(),
        "admitted envelope must run update_feed_age and clear stale state"
    );
    assert_eq!(
        runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&instrument),
        0.5
    );

    // A stale envelope arriving at that exact boundary timestamp must start
    // episode 2 cleanly (no `>` vs `<` off-by-one skip).
    let stale2 = ParsedEnvelope {
        meta: make_meta(BASE_NS + 100 * MS, 4),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::trade_update(
            "LIGHTER.ETHUSDCP",
            TradeUpdate::new(BASE_NS + 100 * MS, Side::Sell, 2000.5, 0.1),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&stale2, exact_boundary)
            .unwrap()
            .is_some()
    );
    assert_eq!(runtime.backlog_recovery.episodes(), 2);
    assert_eq!(runtime.backlog_recovery.gapped_count(), 1);
    assert!(!runtime.runner.engine.feeds_valid());
}

#[test]
fn backlog_recovery_honors_feed_overrides_seeding_watermark_and_stale_age() {
    let clock = SimulatedClock::install(BASE_NS);
    let config_json = r#"{
        "strategy_id": "Strategy:backlog_overrides_test",
        "venue": {
            "type": "Lighter",
            "instrument": "LIGHTER.ETHUSDCP",
            "tick_size": 0.01,
            "market_index": 0,
            "account_index": 1,
            "api_key_index": 4
        },
        "feed_overrides": {
            "BINANCE.BTCUSDT": {
                "seeding_mode": "immediate"
            },
            "BINANCE.ETHUSDT": {
                "stale_age_seconds": 300.0
            }
        },
        "strategy": {
            "feeds": [
                { "instrument": "LIGHTER.ETHUSDCP" },
                { "instrument": "BINANCE.BTCUSDT" },
                { "instrument": "BINANCE.ETHUSDT" }
            ],
            "signals": [
                {
                    "id": "Microprice:mid",
                    "type": "Microprice",
                    "instrument": "LIGHTER.ETHUSDCP",
                    "exclude_own_orders": true
                },
                {
                    "id": "Microprice:btc_mid",
                    "type": "Microprice",
                    "instrument": "BINANCE.BTCUSDT",
                    "exclude_own_orders": true
                },
                {
                    "id": "Microprice:eth_mid",
                    "type": "Microprice",
                    "instrument": "BINANCE.ETHUSDT",
                    "exclude_own_orders": true
                }
            ],
            "actors": [
                {
                    "id": "Quoter:q",
                    "type": "Quoter",
                    "instrument": "LIGHTER.ETHUSDCP",
                    "valuation": "Microprice:mid",
                    "quantity": 0.5,
                    "iterations_max": 2,
                    "iterations_widen": 1,
                    "baseline_edge_bps": 2.5,
                    "prop_skew_entry": 0.5,
                    "prop_skew_exit": 0.5,
                    "prop_maintain": 0.5,
                    "prop_improve": 0.5,
                    "post_only": true
                }
            ],
            "pnl_mark_signal": "Microprice:mid",
            "pnl_monitor_params": {
                "drawdown_reduce": 100.0,
                "drawdown_shutdown": 200.0
            }
        }
    }"#;
    let mut runtime = build_sim_runtime(
        config_json,
        Some(
            r#"{
                "default_alo_submit_latency_ms": 10, "default_non_alo_submit_latency_ms": 10,
                "default_cancel_latency_ms": 10,
                "max_feed_age_seconds": 2.0
            }"#,
        ),
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:backlog_overrides_test");
    let mut stats = ShadowLiveStats::default();
    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let eth = InstrumentId::from("BINANCE.ETHUSDT");
    let make_meta = |inst: &InstrumentId, published_ns: u64, seq: u64| EnvelopeMeta {
        feed_id: format!("binance-{}", inst.as_str()),
        exchange: "BINANCE".to_owned(),
        instrument: inst.clone(),
        channel: "bbo".to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(seq),
        publisher_session_id: Some("sess-1".to_owned()),
        event_ts_ns: Some(published_ns),
        received_ts_ns: Some(published_ns),
        normalized_ts_ns: Some(published_ns),
        published_ts_ns: Some(published_ns),
    };

    // Seed both feeds.
    let btc_init = ParsedEnvelope {
        meta: make_meta(&btc, BASE_NS, 1),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                BASE_NS,
                "BINANCE.BTCUSDT",
                vec![FeedBookLevel::aggregate(50_000.0, 1.0)],
                vec![FeedBookLevel::aggregate(50_001.0, 1.0)],
            ),
        ))),
    };
    let eth_init = ParsedEnvelope {
        meta: make_meta(&eth, BASE_NS, 1),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                BASE_NS,
                "BINANCE.ETHUSDT",
                vec![FeedBookLevel::aggregate(3_000.0, 1.0)],
                vec![FeedBookLevel::aggregate(3_001.0, 1.0)],
            ),
        ))),
    };
    let lighter = InstrumentId::from("LIGHTER.ETHUSDCP");
    let lighter_init = ParsedEnvelope {
        meta: EnvelopeMeta {
            feed_id: "lighter".to_owned(),
            exchange: "LIGHTER".to_owned(),
            instrument: lighter.clone(),
            channel: "book".to_owned(),
            market_type: None,
            source_sequence: None,
            publisher_sequence: Some(1),
            publisher_session_id: Some("sess-1".to_owned()),
            event_ts_ns: Some(BASE_NS),
            received_ts_ns: Some(BASE_NS),
            normalized_ts_ns: Some(BASE_NS),
            published_ts_ns: Some(BASE_NS),
        },
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                BASE_NS,
                "LIGHTER.ETHUSDCP",
                vec![FeedBookLevel::aggregate(2_000.0, 5.0)],
                vec![FeedBookLevel::aggregate(2_001.0, 5.0)],
            ),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&lighter_init, BASE_NS)
            .unwrap()
            .is_none()
    );
    runtime.on_envelope(lighter_init, BASE_NS).unwrap();
    assert!(
        runtime
            .backlog_delivery_gate(&btc_init, BASE_NS)
            .unwrap()
            .is_none()
    );
    runtime.on_envelope(btc_init, BASE_NS).unwrap();
    assert!(
        runtime
            .backlog_delivery_gate(&eth_init, BASE_NS)
            .unwrap()
            .is_none()
    );
    runtime.on_envelope(eth_init, BASE_NS).unwrap();
    assert!(runtime.runner.engine.feeds_valid());

    // Trigger backlog recovery with a stale envelope.
    // LIGHTER.ETHUSDCP is incremental, BINANCE.BTCUSDT has seeding_mode=immediate (not waiting);
    // only BINANCE.ETHUSDT waits for a snapshot.
    let stale_recv = BASE_NS + 3_500 * MS;
    clock.advance_to(stale_recv);
    let stale_env = ParsedEnvelope {
        meta: make_meta(&btc, BASE_NS + 100 * MS, 2),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::trade_update(
            "BINANCE.BTCUSDT",
            TradeUpdate::new(BASE_NS + 100 * MS, Side::Buy, 50_000.5, 0.1),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&stale_env, stale_recv)
            .unwrap()
            .is_some()
    );
    assert_eq!(runtime.backlog_recovery.gapped_count(), 3);
    assert_eq!(runtime.backlog_recovery.waiting_count(), 1);

    // During quiet window, a discarded BTCUSDT packet advances its watermark.
    let drain_ts = stale_recv + 500 * MS;
    clock.advance_to(drain_ts);
    let discarded_btc = ParsedEnvelope {
        meta: make_meta(&btc, drain_ts, 3),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                drain_ts,
                "BINANCE.BTCUSDT",
                vec![FeedBookLevel::aggregate(50_010.0, 1.0)],
                vec![FeedBookLevel::aggregate(50_011.0, 1.0)],
            ),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&discarded_btc, drain_ts)
            .unwrap()
            .is_some()
    );

    // Drain cancels and advance past quiet window.
    let resume_ts = stale_recv + 2_500 * MS;
    clock.advance_to(resume_ts);
    between_messages(&mut runtime, &comms, &mut stats).unwrap();

    // Post-drain BTCUSDT BBO snapshot carries an event timestamp older than the
    // discarded drain packet; watermark reset on incremental_ready release must admit it.
    let post_drain_btc = ParsedEnvelope {
        meta: make_meta(&btc, resume_ts, 4),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                drain_ts - 100 * MS,
                "BINANCE.BTCUSDT",
                vec![FeedBookLevel::aggregate(50_020.0, 1.0)],
                vec![FeedBookLevel::aggregate(50_021.0, 1.0)],
            ),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&post_drain_btc, resume_ts)
            .unwrap()
            .is_none()
    );
    runtime.on_envelope(post_drain_btc, resume_ts).unwrap();
    assert_eq!(
        runtime
            .runner
            .engine
            .market_data
            .feeds
            .get(&btc)
            .unwrap()
            .best_bid()
            .map(|l| l.price),
        Some(50_020.0),
        "BTCUSDT post-drain BBO snapshot must not be dropped as out-of-order"
    );

    // ETHUSDT waits for snapshot and honors overridden stale_age_seconds=300s
    // (accepts a quiet-book snapshot 120s old, which exceeds the 60s default).
    let eth_resync_ts = BASE_NS + 200_000 * MS;
    clock.advance_to(eth_resync_ts);
    let eth_quiet_snap = ParsedEnvelope {
        meta: make_meta(&eth, eth_resync_ts, 2),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                eth_resync_ts - 120_000 * MS,
                "BINANCE.ETHUSDT",
                vec![FeedBookLevel::aggregate(3_050.0, 2.0)],
                vec![FeedBookLevel::aggregate(3_051.0, 2.0)],
            ),
        ))),
    };
    assert!(
        runtime
            .backlog_delivery_gate(&eth_quiet_snap, eth_resync_ts)
            .unwrap()
            .is_none()
    );
    assert_eq!(runtime.backlog_recovery.waiting_count(), 0);
    assert_eq!(runtime.backlog_recovery.gapped_count(), 0);
    runtime.on_envelope(eth_quiet_snap, eth_resync_ts).unwrap();
    assert_eq!(
        runtime
            .runner
            .engine
            .market_data
            .feeds
            .get(&eth)
            .unwrap()
            .best_bid()
            .map(|l| l.price),
        Some(3_050.0)
    );
}

#[test]
fn kalshi_live_sim_parent_fill_before_amend_ack_leaves_no_phantom_order() {
    use monte_actors::OrderIntent;
    use monte_core::ActorId;

    let clock = SimulatedClock::install(BASE_NS);
    let instrument = "KALSHI.TEST";
    let mut config: serde_json::Value = serde_json::from_str(
        &lighter_runtime_config_json().replace("LIGHTER.ETHUSDCP", instrument),
    )
    .unwrap();
    config["venue"] = serde_json::json!({
        "type": "Kalshi", "instrument": instrument, "ticker": "TEST",
        "tick_size": 0.01, "target_base_quantity": 0.0
    });
    let mut runtime = build_sim_runtime(
        &config.to_string(),
        Some(
            r#"{
            "default_alo_submit_latency_ms": 0, "default_non_alo_submit_latency_ms": 0, "default_cancel_latency_ms": 10,
            "fees_bps": {"KALSHI.TEST": {"maker": 0.0, "taker": 0.0}}
        }"#,
        ),
    );
    let manager = &mut runtime.runner.engine.order_manager;
    let venue = &mut runtime.runner.venue;
    venue
        .simulator
        .on_market_data_packet(&MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                BASE_NS,
                instrument,
                vec![FeedBookLevel::aggregate(0.4, 10.)],
                vec![FeedBookLevel::aggregate(0.6, 10.)],
            ),
        )));
    let submit = OrderIntent::SubmitLimit {
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument.into(),
        side: Side::Buy,
        price: 0.50,
        quantity: 10.,
        post_only: true,
    };
    let requests = manager.apply_intents([submit], BASE_NS).unwrap();
    venue.send_batch(&requests).unwrap();
    for event in venue.poll() {
        manager.apply_order_event(event).unwrap();
    }
    let amend = OrderIntent::ModifyLimit {
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument.into(),
        side: Side::Buy,
        price: 0.51,
        quantity: 5.,
    };
    let requests = manager.apply_intents([amend], BASE_NS).unwrap();
    let child = requests[0].internal_order_id();
    venue.send_batch(&requests).unwrap();
    for (ms, price, quantity) in [(5, 0.50, 3.), (15, 0.51, 2.)] {
        let ts = BASE_NS + ms * MS;
        clock.advance_to(ts);
        venue
            .simulator
            .on_market_data_packet(&MarketDataPacket::single(MarketDataUpdate::trade_update(
                instrument,
                TradeUpdate::new(ts, Side::Sell, price, quantity),
            )));
        for event in venue.poll() {
            manager.apply_order_event(event).unwrap();
        }
    }
    let order = manager.live_order(child).unwrap();
    assert_eq!(order.filled_quantity, 2.);
    assert!(!order.is_open());
}

#[test]
fn live_sim_config_accepts_level_queue_models_and_rejects_contradictions() {
    // Valid risk_averse without exponent, and no fills on book crosses.
    let _runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{
                "simulators": [{
                    "instrument": "LIGHTER.ETHUSDCP",
                    "alo_submit_latency_ms": 10, "non_alo_submit_latency_ms": 10,
                    "cancel_latency_ms": 10,
                    "level_queue_model": {"type": "risk_averse"},
                    "fill_on_book_cross": false
                }]
            }"#,
        ),
    );
    // Valid explicit power with custom exponent.
    let _runtime = build_sim_runtime(
        lighter_runtime_config_json(),
        Some(
            r#"{
                "simulators": [{
                    "instrument": "LIGHTER.ETHUSDCP",
                    "alo_submit_latency_ms": 10, "non_alo_submit_latency_ms": 10,
                    "cancel_latency_ms": 10,
                    "level_queue_model": {"type": "power", "cancel_ahead_exponent": 3.0}
                }]
            }"#,
        ),
    );
    // Reject risk_averse with an exponent, and pendle_front off Pendle.
    let mut config = RuntimeConfig::from_json(lighter_runtime_config_json()).unwrap();
    config
        .strategy
        .pnl_monitor_params
        .pnl_mark_resume_delay_seconds = Some(0.0);
    let config = isolate_live_sim_config(&config).unwrap();
    for (model, reason) in [
        (
            r#"{"type": "risk_averse", "cancel_ahead_exponent": 2.0}"#,
            "cancel_ahead_exponent",
        ),
        (
            r#"{"type": "pendle_front"}"#,
            "LIGHTER.ETHUSDCP.level_queue_model pendle_front is only supported on PENDLELOB",
        ),
    ] {
        let sim_path = write_temp_sim_config(
            "bad-queue-model",
            &format!(
                r#"{{
                "simulators": [{{
                    "instrument": "LIGHTER.ETHUSDCP",
                    "alo_submit_latency_ms": 10, "non_alo_submit_latency_ms": 10,
                    "cancel_latency_ms": 10,
                    "level_queue_model": {model}
                }}]
            }}"#
            ),
        );
        let sink = open_post_trade_sink(&config, &test_output()).unwrap();
        let err = match live_sim_runtime(
            &config,
            sink,
            Some(sim_path.as_path()),
            &SignalRegistry::with_builtins(),
        ) {
            Ok(_) => panic!("expected error for {model}"),
            Err(err) => err.to_string(),
        };
        if let Some(dir) = sim_path.parent() {
            let _ = fs::remove_dir_all(dir);
        }
        assert!(err.contains(reason), "{err}");
    }
}
