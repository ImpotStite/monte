//! Live-bot wiring for `RuntimeConfig.feed_overrides`: NATS subject derivation
//! and per-feed arriving-data staleness thresholds.

use super::*;

use crate::live_feed_health::{FeedAgePolicy, FeedSubjectOverride};

pub(super) fn age_policy(config: &RuntimeConfig) -> FeedAgePolicy {
    let limits = config
        .feed_overrides
        .iter()
        .filter_map(|(instrument, settings)| {
            let seconds = settings.stale_age_seconds?;
            Some((instrument.clone(), ((seconds * 1e9).round() as u64).max(1)))
        })
        .collect();
    FeedAgePolicy::new(STALE_FEED_AGE_NS, limits)
}

pub(super) fn subject_overrides(
    config: &RuntimeConfig,
) -> BTreeMap<InstrumentId, FeedSubjectOverride> {
    config
        .feed_overrides
        .iter()
        .map(|(instrument, settings)| {
            (
                instrument.clone(),
                FeedSubjectOverride {
                    channel: settings.channel.clone(),
                    subject: settings.subject.clone(),
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bot::live::{LiveRuntime, LiveVenue};
    use crate::bot::tests::runtime_config_json;
    use monte_core::Side;
    use monte_engine::BookSnapshot;
    use monte_feed::{BookUpdate, FeedBookLevel, TradeUpdate};

    struct DummyLiveVenue;

    impl ExecutionVenue for DummyLiveVenue {
        fn submit(&mut self, _request: SubmitOrderRequest) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn cancel(&mut self, _request: CancelOrderRequest) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn poll(&mut self) -> Vec<OrderEvent> {
            Vec::new()
        }
    }

    impl LiveVenue for DummyLiveVenue {
        fn venue_label(&self) -> String {
            "dummy".to_owned()
        }
        fn gas_spent_mon(&self) -> f64 {
            0.0
        }
        fn on_market_data_packet(
            _runner: &mut crate::bot::live::LiveRunner<Self>,
            _packet: &MarketDataPacket,
        ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
            Ok(Vec::new())
        }
    }

    fn runtime_with_feed_overrides(overrides: Value) -> RuntimeConfig {
        let mut config: Value = serde_json::from_str(runtime_config_json()).unwrap();
        config["feed_overrides"] = overrides;
        RuntimeConfig::from_json(&config.to_string()).unwrap()
    }

    fn dummy_sink() -> (PathBuf, RuntimePostTradeSink) {
        let dir = std::env::temp_dir().join(format!(
            "monte-feed-overrides-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let output = RunOutput::new(&dir, "test");
        let sink = open_post_trade_sink(
            &RuntimeConfig::from_json(runtime_config_json()).unwrap(),
            &output,
        )
        .unwrap();
        (dir, sink)
    }

    #[test]
    fn derives_subjects_with_channel_and_subject_overrides() {
        let mut config: Value = serde_json::from_str(runtime_config_json()).unwrap();
        config["onchain_blocks"] = serde_json::json!("proposed");
        config["feed_overrides"] = serde_json::json!({
            "BINANCE.XAUTUSDTP": { "channel": "bbo" },
            "OKX.XAUUSDTP": { "subject": "custom.okx.xau.bbo" }
        });
        let config = RuntimeConfig::from_json(&config.to_string()).unwrap();

        assert_eq!(
            shadow_subjects(&config, &[]).unwrap(),
            vec![
                "custom.okx.xau.bbo".to_owned(),
                "md.binance.xautusdtp.bbo".to_owned(),
                "md.kuru2.xaut0usdc.proposed".to_owned(),
            ]
        );

        // Explicit `--subject` accepts single-channel patterns for `default` or `bbo`.
        for allowed in [
            vec![
                "md.binance.xautusdtp.bbo".to_owned(),
                "custom.okx.xau.bbo".to_owned(),
                "md.kuru2.xaut0usdc.proposed".to_owned(),
            ],
            vec![
                "md.binance.*.bbo".to_owned(),
                "custom.okx.xau.bbo".to_owned(),
                "md.kuru2.xaut0usdc.proposed".to_owned(),
            ],
            vec![
                "md.binance.*.default".to_owned(),
                "custom.okx.xau.bbo".to_owned(),
                "md.kuru2.xaut0usdc.proposed".to_owned(),
            ],
        ] {
            assert_eq!(shadow_subjects(&config, &allowed).unwrap(), allowed);
        }

        // Wildcards or pairs matching both `default` and `bbo` on Binance are rejected,
        // whether configured via `channel: "bbo"` or concrete `subject`.
        let concrete_bbo = runtime_with_feed_overrides(serde_json::json!({
            "BINANCE.XAUTUSDTP": { "subject": "md.binance.xautusdtp.bbo" },
            "OKX.XAUUSDTP": { "subject": "custom.okx.xau.bbo" }
        }));
        for cfg in [&config, &concrete_bbo] {
            for bad in [
                vec![
                    "md.binance.*.*".to_owned(),
                    "custom.okx.xau.bbo".to_owned(),
                    "md.kuru2.xaut0usdc.proposed".to_owned(),
                ],
                vec![
                    "md.binance.xautusdtp.*".to_owned(),
                    "custom.okx.xau.bbo".to_owned(),
                    "md.kuru2.xaut0usdc.proposed".to_owned(),
                ],
                vec![
                    "md.binance.>".to_owned(),
                    "custom.okx.xau.bbo".to_owned(),
                    "md.kuru2.xaut0usdc.proposed".to_owned(),
                ],
                vec![
                    "md.binance.xautusdtp.default".to_owned(),
                    "md.binance.xautusdtp.bbo".to_owned(),
                    "custom.okx.xau.bbo".to_owned(),
                    "md.kuru2.xaut0usdc.proposed".to_owned(),
                ],
            ] {
                let err = shadow_subjects(cfg, &bad).unwrap_err().to_string();
                assert!(
                    err.contains("feed BINANCE.XAUTUSDTP on more than one channel")
                        && err.contains("md.binance.xautusdtp.default")
                        && err.contains("md.binance.xautusdtp.bbo"),
                    "{bad:?}: {err}"
                );
            }
            let err = shadow_subjects(cfg, &["md.>".to_owned()])
                .unwrap_err()
                .to_string();
            assert!(err.contains("on more than one channel"), "{err}");
        }

        // Single-channel wildcard patterns are also accepted for the concrete subject override.
        for allowed in [
            vec![
                "md.binance.*.default".to_owned(),
                "custom.okx.xau.bbo".to_owned(),
                "md.kuru2.xaut0usdc.default".to_owned(),
            ],
            vec![
                "md.binance.*.bbo".to_owned(),
                "custom.okx.xau.bbo".to_owned(),
                "md.kuru2.xaut0usdc.default".to_owned(),
            ],
        ] {
            assert_eq!(shadow_subjects(&concrete_bbo, &allowed).unwrap(), allowed);
        }

        // Wildcard matching both `default` and a custom overridden channel on OKX is rejected.
        let custom_okx = runtime_with_feed_overrides(serde_json::json!({
            "OKX.XAUUSDTP": { "channel": "fast_bbo" }
        }));
        let wildcard_okx = vec![
            "md.binance.*.default".to_owned(),
            "md.okx.>".to_owned(),
            "md.kuru2.xaut0usdc.default".to_owned(),
        ];
        let err = shadow_subjects(&custom_okx, &wildcard_okx)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(
                "feed OKX.XAUUSDTP on more than one channel \
                 (md.okx.xauusdtp.default, md.okx.xauusdtp.fast_bbo)"
            ),
            "{err}"
        );
    }

    #[test]
    fn channel_override_supersedes_onchain_blocks() {
        let mut config: Value = serde_json::from_str(runtime_config_json()).unwrap();
        config["onchain_blocks"] = serde_json::json!("proposed");
        config["feed_overrides"] = serde_json::json!({
            "KURU2.XAUT0USDC": { "channel": "default" }
        });
        let config = RuntimeConfig::from_json(&config.to_string()).unwrap();

        assert_eq!(
            shadow_subjects(&config, &[]).unwrap(),
            vec![
                "md.binance.xautusdtp.default".to_owned(),
                "md.kuru2.xaut0usdc.default".to_owned(),
                "md.okx.xauusdtp.default".to_owned(),
            ]
        );
    }

    #[test]
    fn live_runtime_enforces_per_feed_stale_age_seconds() {
        let config = runtime_with_feed_overrides(serde_json::json!({
            "BINANCE.XAUTUSDTP": { "stale_age_seconds": 1.0 },
            "OKX.XAUUSDTP": { "stale_age_seconds": 60.0 }
        }));
        let engine = build_strategy_engine_with_prod_strategy_id(
            &config,
            &SignalRegistry::with_builtins(),
            0,
        )
        .unwrap();
        let (temp_dir, sink) = dummy_sink();
        let runner = StrategyRunner::new(engine, DummyLiveVenue, sink);
        let mut runtime = LiveRuntime::new(runner, &config, Duration::from_secs(1)).unwrap();

        let binance = InstrumentId::from("BINANCE.XAUTUSDTP");
        let okx = InstrumentId::from("OKX.XAUUSDTP");
        let now = 1_000_000_000_000_u64;

        let packet = |instrument: &str, age_ns: u64| {
            MarketDataPacket::book_update(
                instrument,
                BookUpdate::new(now - age_ns, Side::Buy, 100.0, 0.0, 1.0),
            )
        };

        // Binance has a 1s stale limit: 1.0s is fresh, 1.0s + 1ns marks stale.
        runtime
            .on_market_data_packet(
                packet("BINANCE.XAUTUSDTP", 1_000_000_000),
                now,
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));

        runtime
            .on_market_data_packet(
                packet("BINANCE.XAUTUSDTP", 1_000_000_001),
                now,
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_stale(&binance));

        // Recovery hysteresis: still stale at 1.0s and 0.5s, fresh below 0.5s.
        for still_stale_age in [1_000_000_000, 500_000_000] {
            runtime
                .on_market_data_packet(
                    packet("BINANCE.XAUTUSDTP", still_stale_age),
                    now,
                    ActionLifecycleTimestamps::default(),
                    None,
                )
                .unwrap();
            assert!(runtime.runner.engine.market_data.feed_is_stale(&binance));
        }

        runtime
            .on_market_data_packet(
                packet("BINANCE.XAUTUSDTP", 499_999_999),
                now,
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));

        // OKX has a 60s stale limit: 45s is fresh, 60s + 1ns marks stale,
        // and recovers under FRESH_FEED_AGE_NS (2s).
        runtime
            .on_market_data_packet(
                packet("OKX.XAUUSDTP", 45_000_000_000),
                now,
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&okx));

        runtime
            .on_market_data_packet(
                packet("OKX.XAUUSDTP", 60_000_000_001),
                now,
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_stale(&okx));

        runtime
            .on_market_data_packet(
                packet("OKX.XAUUSDTP", FRESH_FEED_AGE_NS - 1),
                now,
                ActionLifecycleTimestamps::default(),
                None,
            )
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&okx));

        drop(runtime);
        let _ = fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn runtime_json_feed_overrides_wire_policy_into_market_data_engine() {
        let config = runtime_with_feed_overrides(serde_json::json!({
            "BINANCE.XAUTUSDTP": {
                "channel": "bbo",
                "seeding_mode": "immediate",
                "trades_lead_the_book": false,
                "caps_book_depth": false
            }
        }));
        let mut engine = build_strategy_engine_with_prod_strategy_id(
            &config,
            &SignalRegistry::with_builtins(),
            0,
        )
        .unwrap();

        let binance = InstrumentId::from("BINANCE.XAUTUSDTP");
        // Immediate seeding: a single level update marks Binance valid.
        engine.market_data.on_book_update(
            binance.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 5.0),
        );
        assert!(engine.market_data.feed_is_valid(&binance));

        // Deep snapshot (> 200 bps): caps_book_depth=false retains all 30 levels.
        let bids: Vec<FeedBookLevel> = (0..30)
            .map(|i| FeedBookLevel::aggregate(99.9 - i as f64 * 0.5, 10.0))
            .collect();
        let asks: Vec<FeedBookLevel> = (0..30)
            .map(|i| FeedBookLevel::aggregate(100.1 + i as f64 * 0.5, 10.0))
            .collect();
        engine.market_data.on_book_snapshot(BookSnapshot::new(
            200,
            "BINANCE.XAUTUSDTP",
            bids,
            asks,
        ));
        assert_eq!(
            engine.market_data.feeds[&binance].buy_book().levels().len(),
            30
        );

        // trades_lead_the_book=false leaves best ask untouched by a buy trade.
        engine.market_data.on_trade_update(
            binance.clone(),
            TradeUpdate::new(300, Side::Buy, 100.1, 4.0),
        );
        assert_eq!(
            engine.market_data.feeds[&binance]
                .best_ask()
                .unwrap()
                .quantity,
            10.0
        );
    }

    fn bbo_envelope(
        instrument: &str,
        session: &str,
        seq: u64,
        packet_ts: u64,
        bid: f64,
    ) -> ParsedEnvelope {
        let (exchange, symbol) = instrument.split_once('.').unwrap();
        let payload = serde_json::json!({
            "exchange": exchange,
            "instrument": symbol,
            "channel": "bbo",
            "publisher_session_id": session,
            "publisher_sequence": seq,
            "event_ts_ns": packet_ts,
            "received_ts_ns": packet_ts,
            "normalized_ts_ns": packet_ts,
            "published_ts_ns": packet_ts,
            "updates": [{
                "type": "BookSnapshot",
                "bids": [{"price": bid, "quantity": 5.0}],
                "asks": [{"price": bid + 1.0, "quantity": 5.0}]
            }]
        })
        .to_string();
        parse_market_data_envelope(payload.as_bytes())
            .unwrap()
            .unwrap()
    }

    #[test]
    fn live_bot_drops_strictly_older_bbo_in_same_and_restarted_session() {
        let config = runtime_with_feed_overrides(serde_json::json!({
            "BINANCE.XAUTUSDTP": { "channel": "bbo" }
        }));
        let binance = InstrumentId::from("BINANCE.XAUTUSDTP");
        let t = 1_000_000_000_000_u64;
        let old_ts = t - 90_000_000_000;

        let run_scenario =
            |deliver: &mut dyn FnMut(ParsedEnvelope, u64),
             inspect: &dyn Fn() -> (Option<f64>, bool, bool)| {
                // Fresh quote seeds book at bid=100.
                deliver(bbo_envelope("BINANCE.XAUTUSDTP", "s1", 0, t, 100.0), t);
                let (bid, valid, stale) = inspect();
                assert_eq!(bid, Some(100.0));
                assert!(valid && !stale);

                // Strictly older 90s-old quote in the same session is dropped without mutating book.
                deliver(
                    bbo_envelope("BINANCE.XAUTUSDTP", "s1", 1, old_ts, 10.0),
                    t + 10_000_000,
                );
                let (bid, valid, stale) = inspect();
                assert_eq!(bid, Some(100.0));
                assert!(valid && !stale);

                // Publisher session restart resets watermark; seq=0 and seq=1 advance book.
                deliver(
                    bbo_envelope("BINANCE.XAUTUSDTP", "s2", 0, t + 1, 101.0),
                    t + 20_000_000,
                );
                assert_eq!(inspect().0, Some(101.0));

                deliver(
                    bbo_envelope("BINANCE.XAUTUSDTP", "s2", 1, t + 2, 102.0),
                    t + 30_000_000,
                );
                assert_eq!(inspect().0, Some(102.0));

                // Strictly older 90s-old quote in the restarted session is dropped.
                deliver(
                    bbo_envelope("BINANCE.XAUTUSDTP", "s2", 2, old_ts, 10.0),
                    t + 40_000_000,
                );
                let (bid, valid, stale) = inspect();
                assert_eq!(bid, Some(102.0));
                assert!(valid && !stale);

                // Distinct update sharing the latest timestamp is still applied.
                deliver(
                    bbo_envelope("BINANCE.XAUTUSDTP", "s2", 3, t + 2, 103.0),
                    t + 50_000_000,
                );
                let (bid, valid, stale) = inspect();
                assert_eq!(bid, Some(103.0));
                assert!(valid && !stale);
            };

        // LiveRuntime path (covers live bot and --live-sim).
        let (live_dir, live_sink) = dummy_sink();
        let live_engine = build_strategy_engine_with_prod_strategy_id(
            &config,
            &SignalRegistry::with_builtins(),
            0,
        )
        .unwrap();
        let live_runner = StrategyRunner::new(live_engine, DummyLiveVenue, live_sink);
        let live_runtime = std::cell::RefCell::new(
            LiveRuntime::new(live_runner, &config, Duration::from_secs(1)).unwrap(),
        );
        run_scenario(
            &mut |env, recv| {
                live_runtime.borrow_mut().on_envelope(env, recv).unwrap();
            },
            &|| {
                let rt = live_runtime.borrow();
                let md = &rt.runner.engine.market_data;
                (
                    md.feeds[&binance].best_bid().map(|l| l.price),
                    md.feed_is_valid(&binance),
                    md.feed_is_stale(&binance),
                )
            },
        );
        // Recorder book snapshots, unseeded snapshots, and incremental deltas are never dropped;
        // strictly older non-recorder BookSnapshots on already-seeded feeds are dropped.
        {
            let rt = live_runtime.borrow();
            let mut silence = FeedSilence::from_config(&config);
            let fresh_env = bbo_envelope("BINANCE.XAUTUSDTP", "s2", 1, t + 2, 102.0);
            silence.heard_envelope(&rt.runner.engine.market_data, &fresh_env, t + 30_000_000);
            let older_recorder_snap = MarketDataPacket::single(
                monte_engine::MarketDataUpdate::recorder_book_snapshot(BookSnapshot::new(
                    old_ts,
                    binance.clone(),
                    vec![FeedBookLevel::aggregate(99.0, 5.0)],
                    vec![FeedBookLevel::aggregate(100.0, 5.0)],
                )),
            );
            let mut env = bbo_envelope("BINANCE.XAUTUSDTP", "s2", 2, old_ts, 99.0);
            env.packet = Some(older_recorder_snap.clone());
            silence.heard_envelope(&rt.runner.engine.market_data, &env, t + 60_000_000);
            assert!(matches!(
                silence
                    .inner_mut()
                    .check_packet_order(&older_recorder_snap, true),
                crate::live_feed_health::PacketOrderDecision::Keep
            ));

            let older_plain_snap = bbo_envelope("BINANCE.XAUTUSDTP", "s2", 3, old_ts, 99.0)
                .packet
                .unwrap();
            assert!(
                matches!(
                    silence
                        .inner_mut()
                        .check_packet_order(&older_plain_snap, false),
                    crate::live_feed_health::PacketOrderDecision::Keep
                ),
                "unseeded feed must still accept older periodic minute BookSnapshot"
            );
            assert!(
                matches!(
                    silence
                        .inner_mut()
                        .check_packet_order(&older_plain_snap, true),
                    crate::live_feed_health::PacketOrderDecision::DropOutOfOrder(_)
                ),
                "seeded feed drops strictly older BBO BookSnapshot"
            );

            let older_delta = MarketDataPacket::book_update(
                binance.clone(),
                monte_feed::BookUpdate::new(old_ts, monte_core::Side::Buy, 99.0, 5.0, 0.0),
            );
            assert!(
                matches!(
                    silence.inner_mut().check_packet_order(&older_delta, true),
                    crate::live_feed_health::PacketOrderDecision::Keep
                ),
                "incremental BookUpdate deltas must never be dropped out-of-order"
            );

            let older_empty_snap = MarketDataPacket::single(
                monte_engine::MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    old_ts,
                    binance.clone(),
                    Vec::<FeedBookLevel>::new(),
                    Vec::<FeedBookLevel>::new(),
                )),
            );
            assert!(
                matches!(
                    silence
                        .inner_mut()
                        .check_packet_order(&older_empty_snap, true),
                    crate::live_feed_health::PacketOrderDecision::Keep
                ),
                "empty BookSnapshot unseed markers must never be dropped"
            );

            silence.reset_packet_ts(&binance);
            assert!(
                matches!(
                    silence
                        .inner_mut()
                        .check_packet_order(&older_plain_snap, true),
                    crate::live_feed_health::PacketOrderDecision::Keep
                ),
                "reset_packet_ts allows validated backlog-recovery resync snapshot"
            );
        }
        drop(live_runtime);
        let _ = fs::remove_dir_all(&live_dir);

        // ShadowRuntime path (shadow-live).
        let (shadow_dir, shadow_sink) = dummy_sink();
        let shadow_runtime =
            std::cell::RefCell::new(ShadowRuntime::from_config(&config, shadow_sink, 0).unwrap());
        run_scenario(
            &mut |env, recv| {
                shadow_runtime.borrow_mut().on_envelope(env, recv).unwrap();
            },
            &|| {
                let rt = shadow_runtime.borrow();
                let md = &rt.runner.engine.market_data;
                (
                    md.feeds[&binance].best_bid().map(|l| l.price),
                    md.feed_is_valid(&binance),
                    md.feed_is_stale(&binance),
                )
            },
        );
        drop(shadow_runtime);
        let _ = fs::remove_dir_all(&shadow_dir);
    }

    #[test]
    fn stale_age_seconds_override_uses_half_hysteresis_and_default_silence_fallback() {
        let mut raw: Value = serde_json::from_str(runtime_config_json()).unwrap();
        raw["feed_overrides"] = serde_json::json!({
            "BINANCE.XAUTUSDTP": { "stale_age_seconds": 1.0 },
            "OKX.XAUUSDTP": { "stale_age_seconds": 1.0 },
            "KURU2.XAUT0USDC": { "stale_age_seconds": 2.0 }
        });
        raw["max_feed_silence_seconds"] = serde_json::json!({
            "OKX.XAUUSDTP": 5.0
        });
        let config = RuntimeConfig::from_json(&raw.to_string()).unwrap();

        let binance = InstrumentId::from("BINANCE.XAUTUSDTP");
        let okx = InstrumentId::from("OKX.XAUUSDTP");
        let kuru2 = InstrumentId::from("KURU2.XAUT0USDC");

        // Half-hysteresis recovery threshold: 1s stale -> 0.5s recovery; default 30s -> 2s recovery.
        let stale_ages = age_policy(&config);
        assert_eq!(stale_ages.stale_limit_ns(&binance), 1_000_000_000);
        assert_eq!(
            stale_ages.stale_and_fresh_limits_ns(&binance).1,
            500_000_000
        );
        assert_eq!(stale_ages.stale_limit_ns(&kuru2), 2_000_000_000);
        assert_eq!(
            stale_ages.stale_and_fresh_limits_ns(&kuru2).1,
            1_000_000_000
        );
        assert_eq!(
            FeedAgePolicy::default()
                .stale_and_fresh_limits_ns(&binance)
                .1,
            FRESH_FEED_AGE_NS
        );

        // Silence fallback derives from stale_age_seconds when max_feed_silence_seconds is unset;
        // explicit max_feed_silence_seconds always takes precedence.
        let silence = FeedSilence::from_config(&config);
        assert_eq!(silence.limit_ns(&binance), 1_000_000_000);
        assert_eq!(silence.limit_ns(&okx), 5_000_000_000);
        assert_eq!(silence.limit_ns(&kuru2), 62_000_000_000);

        let default_config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        let default_silence = FeedSilence::from_config(&default_config);
        assert_eq!(default_silence.limit_ns(&binance), 30_000_000_000);
        assert_eq!(default_silence.limit_ns(&kuru2), 90_000_000_000);

        // Drive LiveRuntime end-to-end for arriving-data hysteresis and silence fallback.
        let engine = build_strategy_engine_with_prod_strategy_id(
            &config,
            &SignalRegistry::with_builtins(),
            0,
        )
        .unwrap();
        let (temp_dir, sink) = dummy_sink();
        let runner = StrategyRunner::new(engine, DummyLiveVenue, sink);
        let mut runtime = LiveRuntime::new(runner, &config, Duration::from_secs(1)).unwrap();

        let t0 = 1_000_000_000_000_u64;
        runtime
            .on_envelope(bbo_envelope("BINANCE.XAUTUSDTP", "s1", 0, t0, 100.0), t0)
            .unwrap();
        runtime
            .on_envelope(bbo_envelope("OKX.XAUUSDTP", "s1", 0, t0, 100.0), t0)
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&okx));

        // Arriving packet aged > 1.0s marks Binance stale.
        let t1 = t0 + 2_000_000_000;
        runtime
            .on_envelope(
                bbo_envelope("BINANCE.XAUTUSDTP", "s1", 1, t1 - 1_000_000_001, 101.0),
                t1,
            )
            .unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_stale(&binance));

        // Arriving packet aged exactly 0.5s keeps Binance stale (half-hysteresis).
        let t2 = t1 + 1_000_000_000;
        runtime
            .on_envelope(
                bbo_envelope("BINANCE.XAUTUSDTP", "s1", 2, t2 - 500_000_000, 102.0),
                t2,
            )
            .unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_stale(&binance));

        // Arriving packet aged < 0.5s recovers Binance; refresh OKX at t3 too so
        // both start their silence windows together.
        let t3 = t2 + 1_000_000_000;
        runtime
            .on_envelope(
                bbo_envelope("BINANCE.XAUTUSDTP", "s1", 3, t3 - 499_999_999, 103.0),
                t3,
            )
            .unwrap();
        runtime
            .on_envelope(bbo_envelope("OKX.XAUUSDTP", "s1", 1, t3, 103.0), t3)
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&okx));

        // Silence fallback: Binance (1.0s) is fresh at +1.0s and stale at +1.0s + 1ns,
        // while OKX (explicit max_feed_silence_seconds = 5.0s) remains fresh until t3 + 5.0s + 1ns.
        runtime.on_timed_event(t3 + 1_000_000_000).unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&okx));

        runtime.on_timed_event(t3 + 1_000_000_001).unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_stale(&binance));
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&okx));

        runtime.on_timed_event(t3 + 5_000_000_000).unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&okx));

        runtime.on_timed_event(t3 + 5_000_000_001).unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_stale(&okx));

        drop(runtime);
        let _ = fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn feed_override_max_feed_silence_seconds_matches_top_level_and_overrides_stale_age() {
        let mut raw: Value = serde_json::from_str(runtime_config_json()).unwrap();
        raw["feed_overrides"] = serde_json::json!({
            "BINANCE.XAUTUSDTP": {
                "stale_age_seconds": 1.0,
                "max_feed_silence_seconds": 5.0
            },
            "KURU2.XAUT0USDC": {
                "stale_age_seconds": 2.0,
                "max_feed_silence_seconds": 12.0
            }
        });
        let config = RuntimeConfig::from_json(&raw.to_string()).unwrap();

        let binance = InstrumentId::from("BINANCE.XAUTUSDTP");
        let okx = InstrumentId::from("OKX.XAUUSDTP");
        let kuru2 = InstrumentId::from("KURU2.XAUT0USDC");

        // Explicit feed_overrides.<inst>.max_feed_silence_seconds takes precedence
        // over stale_age_seconds derivation on both off-chain and on-chain feeds.
        let silence = FeedSilence::from_config(&config);
        assert_eq!(silence.limit_ns(&binance), 5_000_000_000);
        assert_eq!(silence.limit_ns(&kuru2), 12_000_000_000);
        assert_eq!(silence.limit_ns(&okx), 30_000_000_000);

        let engine = build_strategy_engine_with_prod_strategy_id(
            &config,
            &SignalRegistry::with_builtins(),
            0,
        )
        .unwrap();
        let (temp_dir, sink) = dummy_sink();
        let runner = StrategyRunner::new(engine, DummyLiveVenue, sink);
        let mut runtime = LiveRuntime::new(runner, &config, Duration::from_secs(1)).unwrap();

        let t0 = 1_000_000_000_000_u64;
        runtime
            .on_envelope(bbo_envelope("BINANCE.XAUTUSDTP", "s1", 0, t0, 100.0), t0)
            .unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));

        // Still fresh past stale_age_seconds (1s) and right at max_feed_silence_seconds (5s).
        runtime.on_timed_event(t0 + 2_000_000_000).unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));
        runtime.on_timed_event(t0 + 5_000_000_000).unwrap();
        assert!(!runtime.runner.engine.market_data.feed_is_stale(&binance));

        // Marks stale at max_feed_silence_seconds + 1ns.
        runtime.on_timed_event(t0 + 5_000_000_001).unwrap();
        assert!(runtime.runner.engine.market_data.feed_is_stale(&binance));

        drop(runtime);
        let _ = fs::remove_dir_all(&temp_dir);
    }

    /// The strategy sets the limit simulation also uses. The runtime config can
    /// replace it, in either of its two places.
    #[test]
    fn a_strategy_silence_limit_applies_live_unless_the_runtime_replaces_it() {
        let mut raw: Value = serde_json::from_str(runtime_config_json()).unwrap();
        raw["strategy"]["feed_settings"] = serde_json::json!({
            "BINANCE.XAUTUSDTP": {"max_feed_silence_seconds": 2.0},
            "OKX.XAUUSDTP": {"max_feed_silence_seconds": 3.0},
            "KURU2.XAUT0USDC": {"max_feed_silence_seconds": 4.0}
        });
        raw["max_feed_silence_seconds"] = serde_json::json!({"OKX.XAUUSDTP": 13.0});
        raw["feed_overrides"] = serde_json::json!({
            "BINANCE.XAUTUSDTP": {"stale_age_seconds": 1.0},
            "KURU2.XAUT0USDC": {"max_feed_silence_seconds": 14.0}
        });
        let config = RuntimeConfig::from_json(&raw.to_string()).unwrap();
        let silence = FeedSilence::from_config(&config);
        for (instrument, seconds) in [
            ("BINANCE.XAUTUSDTP", 2),
            ("OKX.XAUUSDTP", 13),
            ("KURU2.XAUT0USDC", 14),
        ] {
            assert_eq!(
                silence.limit_ns(&InstrumentId::from(instrument)),
                seconds * 1_000_000_000,
                "{instrument}"
            );
        }
    }

    /// A signal's reach is checked against the feed as the runtime overrides
    /// it, not only as the strategy sets it.
    #[test]
    fn a_runtime_override_of_book_capping_decides_what_signals_may_read() {
        let build = |feed_overrides: Value| {
            let mut raw: Value = serde_json::from_str(runtime_config_json()).unwrap();
            raw["strategy"]["signals"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "id": "PriceForNotional:unlimited",
                    "type": "PriceForNotional",
                    "instrument": "BINANCE.XAUTUSDTP",
                    "target_notional": 1000
                }));
            raw["feed_overrides"] = feed_overrides;
            let config = RuntimeConfig::from_json(&raw.to_string()).unwrap();
            build_strategy_engine_with_prod_strategy_id(
                &config,
                &SignalRegistry::with_builtins(),
                0,
            )
            .map(|_| ())
            .map_err(|error| error.to_string())
        };

        let error = build(serde_json::json!({})).unwrap_err();
        assert!(error.contains("PriceForNotional:unlimited"), "{error}");
        assert!(
            error.contains("BINANCE.XAUTUSDTP.max_book_depth_bps"),
            "{error}"
        );
        let uncapped = serde_json::json!({"BINANCE.XAUTUSDTP": {"caps_book_depth": false}});
        assert_eq!(build(uncapped), Ok(()));
    }

    #[test]
    fn strategy_feed_settings_apply_in_live_and_merge_field_by_field_with_feed_overrides() {
        let mut raw: Value = serde_json::from_str(runtime_config_json()).unwrap();
        raw["strategy"]["feed_settings"] = serde_json::json!({
            "BINANCE.XAUTUSDTP": {
                "seeding_mode": "immediate",
                "trades_lead_the_book": false,
                "caps_book_depth": false
            },
            "OKX.XAUUSDTP": {
                "seeding_mode": "immediate",
                "trades_lead_the_book": true,
                "caps_book_depth": false
            }
        });
        // Runtime overrides only a subset of fields on BINANCE and leaves OKX untouched.
        raw["feed_overrides"] = serde_json::json!({
            "BINANCE.XAUTUSDTP": {
                "channel": "bbo",
                "caps_book_depth": true
            }
        });
        let config = RuntimeConfig::from_json(&raw.to_string()).unwrap();

        let mut engine = build_strategy_engine_with_prod_strategy_id(
            &config,
            &SignalRegistry::with_builtins(),
            0,
        )
        .unwrap();

        let binance = InstrumentId::from("BINANCE.XAUTUSDTP");
        let okx = InstrumentId::from("OKX.XAUUSDTP");

        // Both instruments keep seeding_mode: "immediate" from strategy.feed_settings.
        engine.market_data.on_book_update(
            binance.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 5.0),
        );
        engine.market_data.on_book_update(
            okx.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 5.0),
        );
        assert!(engine.market_data.feed_is_valid(&binance));
        assert!(engine.market_data.feed_is_valid(&okx));

        // Build 30 deep levels (> 200 bps): BINANCE was overridden to caps_book_depth=true
        // by runtime.feed_overrides (trimmed to 20), while OKX keeps caps_book_depth=false (30).
        let deep = |instr: &str| {
            let bids: Vec<FeedBookLevel> = (0..30)
                .map(|i| FeedBookLevel::aggregate(99.9 - i as f64 * 0.5, 10.0))
                .collect();
            let asks: Vec<FeedBookLevel> = (0..30)
                .map(|i| FeedBookLevel::aggregate(100.1 + i as f64 * 0.5, 10.0))
                .collect();
            BookSnapshot::new(200, instr, bids, asks)
        };
        engine
            .market_data
            .on_book_snapshot(deep("BINANCE.XAUTUSDTP"));
        engine.market_data.on_book_snapshot(deep("OKX.XAUUSDTP"));
        assert_eq!(
            engine.market_data.feeds[&binance].buy_book().levels().len(),
            20
        );
        assert_eq!(engine.market_data.feeds[&okx].buy_book().levels().len(), 30);

        // BINANCE keeps trades_lead_the_book=false from strategy.feed_settings (runtime omitted it),
        // while OKX keeps trades_lead_the_book=true from strategy.feed_settings.
        engine.market_data.on_trade_update(
            binance.clone(),
            TradeUpdate::new(300, Side::Buy, 100.1, 4.0),
        );
        engine
            .market_data
            .on_trade_update(okx.clone(), TradeUpdate::new(300, Side::Buy, 100.1, 4.0));
        assert_eq!(
            engine.market_data.feeds[&binance]
                .best_ask()
                .unwrap()
                .quantity,
            10.0
        );
        assert_eq!(
            engine.market_data.feeds[&okx].best_ask().unwrap().quantity,
            6.0
        );
    }
}
