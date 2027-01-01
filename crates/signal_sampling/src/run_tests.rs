use super::*;
use monte_engine::BookSnapshot;
use monte_feed::FeedBookLevel;
use serde_json::json;

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data")
}

fn config(instruments: &[&str]) -> SignalSamplingConfig {
    SignalSamplingConfig::from_json(&config_json(instruments).to_string()).unwrap()
}

fn config_json(instruments: &[&str]) -> serde_json::Value {
    let mut signals = Vec::new();
    let mut lookaheads = Vec::new();
    let mut samplers =
        vec![json!({"id": "ClockSampler:second", "type": "ClockSampler", "interval_ms": 1000})];
    for (i, instrument) in instruments.iter().enumerate() {
        for (side, field) in [
            ("bid", "price"),
            ("bid", "quantity"),
            ("ask", "quantity"),
            ("ask", "price"),
        ] {
            signals.push(
                json!({"id": format!("BookField:{i}_{side}_{field}"), "type": "BookField",
                "instrument": instrument, "side": side, "field": field, "level": 0}),
            );
        }
        let trade = format!("TradeAttrImpulse:{i}");
        signals.push(json!({"id": trade, "type": "TradeAttrImpulse", "instrument": instrument, "attr": "signed_quantity"}));
        signals.push(json!({"id": format!("TradeAttrImpulse:price{i}"), "type": "TradeAttrImpulse", "instrument": instrument, "attr": "price"}));
        signals.push(json!({"id": format!("Accumulator:{i}"), "type": "Accumulator", "input_signal": trade, "snap_signal": trade}));
        samplers.push(json!({"id": format!("TradeSampler:{i}"), "type": "TradeSampler", "instrument": instrument}));
        lookaheads.push(json!({"id": format!("TimeLookahead:{i}"), "type": "TimeLookahead", "signal": format!("BookField:{i}_bid_price"), "seconds": 10}));
        lookaheads.push(json!({"id": format!("TradeCountLookahead:{i}"), "type": "TradeCountLookahead", "signal": format!("BookField:{i}_bid_price"), "instrument": instrument, "length": 2}));
    }
    let outputs: Vec<_> = signals.iter().map(|signal| signal["id"].clone()).collect();
    json!({
        "signals": signals, "output_signals": outputs, "samplers": samplers, "lookaheads": lookaheads,
        "feeds": instruments.iter().map(|instrument| json!({"instrument": instrument})).collect::<Vec<_>>(),
        "start_ts": "2026-06-29T01:00:00Z", "end_ts": "2026-06-29T01:01:00Z"
    })
}

fn unchunked_csv(config: SignalSamplingConfig) -> String {
    let mut run = HistoricalSignalSamplingRun::new(config, Some(fixture_root())).unwrap();
    let packets = run.replay.load_packet_stream().unwrap();
    let mut handler = SampleTableHandler {
        market_data: &mut run.market_data,
        signal_sampling: &mut run.signal_sampling,
        writer: None,
    };
    run.event_loop.run_replay(packets, &mut handler).unwrap();
    run.signal_sampling.sample_end(&mut run.market_data);
    run.signal_sampling
        .fulfill_remaining_time_lookaheads(&run.market_data);
    run.signal_sampling.to_csv()
}

#[test]
fn chunks_preserve_books_signals_clocks_and_lookaheads_across_feeds() {
    for instruments in [
        vec!["KURU1.MONUSDC"],
        vec!["COINBASE.MONUSD"],
        vec!["KURU1.MONUSDC", "COINBASE.MONUSD"],
    ] {
        let expected = unchunked_csv(config(&instruments));
        assert!(expected.lines().count() > 60);
        // Include boundaries aligned with clock ticks and between clock ticks.
        for chunk_ns in [7_000_000_000, 13_500_000_000] {
            let mut run =
                HistoricalSignalSamplingRun::new(config(&instruments), Some(fixture_root()))
                    .unwrap();
            run.run_sampling_chunked(chunk_ns, None).unwrap();
            assert_eq!(
                run.signal_sampling.to_csv(),
                expected,
                "feeds {instruments:?}, chunk {chunk_ns}"
            );
            let mut streamed_run =
                HistoricalSignalSamplingRun::new(config(&instruments), Some(fixture_root()))
                    .unwrap();
            let mut output = Vec::new();
            streamed_run
                .run_sampling_chunked(chunk_ns, Some(&mut output))
                .unwrap();
            streamed_run
                .signal_sampling
                .write_ready(&mut output, true)
                .unwrap();
            assert_eq!(
                String::from_utf8(output).unwrap(),
                expected,
                "streamed feeds {instruments:?}, chunk {chunk_ns}"
            );
        }
    }
}

#[test]
fn only_signals_whose_notifications_are_read_notify_and_output_is_unchanged() {
    let plain = config(&["KURU1.MONUSDC"]);
    let mut run = HistoricalSignalSamplingRun::new(plain, Some(fixture_root())).unwrap();
    assert_eq!(run.signal_sampling.notification_signals().count(), 0);
    let seed = BookSnapshot::new(
        1,
        "KURU1.MONUSDC",
        vec![FeedBookLevel::aggregate(1.0, 1.0)],
        vec![FeedBookLevel::aggregate(2.0, 1.0)],
    );
    let cycle = run.market_data.on_book_snapshot(seed.clone());
    assert!(cycle.signal_notifications().is_empty());

    // Add both readers of notifications: a sampler that fires on one and a
    // lookahead whose clock waits for one.
    let with_readers = || {
        let mut value = config_json(&["KURU1.MONUSDC"]);
        value["samplers"].as_array_mut().unwrap().push(json!({
            "id": "ImpulseSampler:trade", "type": "ImpulseSampler",
            "input_signal": "TradeAttrImpulse:0",
        }));
        value["lookaheads"].as_array_mut().unwrap().push(json!({
            "id": "SignalLookahead:bid", "type": "SignalLookahead",
            "observation_signal": "BookField:0_ask_price",
            "clock_signal": "BookField:0_bid_quantity",
            "threshold_signal": "BookField:0_bid_price",
        }));
        let config = SignalSamplingConfig::from_json(&value.to_string()).unwrap();
        HistoricalSignalSamplingRun::new(config, Some(fixture_root())).unwrap()
    };
    let cycle = with_readers().market_data.on_book_snapshot(seed);
    let notified: Vec<_> = cycle
        .signal_notifications()
        .iter()
        .map(|notification| notification.id.as_str())
        .collect();
    assert_eq!(notified, ["BookField:0_bid_quantity"]);

    let sample = |mut run: HistoricalSignalSamplingRun| {
        run.run_sampling_chunked(CONTINUOUS_REPLAY_WINDOW_NS, None)
            .unwrap();
        run.signal_sampling.to_csv()
    };
    let filtered = sample(with_readers());
    let mut unfiltered = with_readers();
    unfiltered
        .market_data
        .signal_graph
        .swap_notification_filter(&mut None);
    assert_eq!(filtered, sample(unfiltered));

    let mut lines = filtered
        .lines()
        .map(|line| line.split(',').collect::<Vec<_>>());
    let header = lines.next().unwrap();
    let column = |name: &str| header.iter().position(|cell| *cell == name).unwrap();
    let sampler = column("ImpulseSampler:trade");
    let lookahead = column("SignalLookahead:bid");
    let rows: Vec<_> = lines.collect();
    assert!(rows.iter().any(|row| row[sampler] == "1"));
    assert!(rows.iter().any(|row| !row[lookahead].is_empty()));
}

#[test]
fn chunked_read_errors_propagate_even_after_streaming_output() {
    let mut run =
        HistoricalSignalSamplingRun::new(config(&["KURU1.MONUSDC"]), Some(fixture_root())).unwrap();
    // An unsupported feed makes the deferred reader fail on its first chunk.
    run.replay = HistoricalReplayRun::new(
        HistoricalMarketDataReader::new(Some(fixture_root())).unwrap(),
        [monte_core::InstrumentId::from("UNKNOWN.TEST")],
        1_782_694_800_000_000_000,
        1_782_694_860_000_000_000,
    )
    .unwrap();
    let mut output = Vec::new();
    assert!(run.write_samples(&mut output).is_err());
    // Clock samples may already have been streamed before the lazy read error surfaces.
    assert!(output.starts_with(b"timestamp,"));
}

#[test]
fn empty_chunks_preserve_clock_samples() {
    let json = json!({
        "signals": [], "output_signals": [],
        "samplers": [{"id": "ClockSampler:second", "type": "ClockSampler", "interval_ms": 1000}],
        "feeds": [{"instrument": "KURU1.MONUSDC"}],
        "init_ts": 0, "start_ts": 10_000_000_000_u64, "end_ts": 15_000_000_000_u64
    })
    .to_string();
    let expected = unchunked_csv(SignalSamplingConfig::from_json(&json).unwrap());
    let mut run = HistoricalSignalSamplingRun::new(
        SignalSamplingConfig::from_json(&json).unwrap(),
        Some(fixture_root()),
    )
    .unwrap();
    run.run_sampling_chunked(2_000_000_000, None).unwrap();
    assert_eq!(run.signal_sampling.to_csv(), expected);
    assert_eq!(expected.lines().count(), 6);
}

/// Two runs that meet at a time sample the same clock rows as one run over
/// both, the tick where they meet included.
///
/// Without a warmup the later run seeds from the snapshot stamped where they
/// meet. That one holds every block stamped before then, even one received
/// just after, so only the row there may differ.
#[test]
fn clock_samples_of_adjoining_runs_match_one_run() {
    let run = |init_ts: &str, start_ts: &str, end_ts: &str| {
        let mut signals = Vec::new();
        for (side, field, level) in [
            ("bid", "price", 0),
            ("bid", "quantity", 0),
            ("ask", "price", 0),
            ("ask", "quantity", 0),
            ("bid", "price", 9),
            ("ask", "price", 9),
        ] {
            signals.push(json!({
                "id": format!("BookField:{side}_{field}_{level}"), "type": "BookField",
                "instrument": "KURU2.MONUSDC", "side": side, "field": field, "level": level
            }));
        }
        let outputs: Vec<_> = signals.iter().map(|signal| signal["id"].clone()).collect();
        let json = json!({
            "signals": signals, "output_signals": outputs,
            "samplers": [{"id": "ClockSampler:second", "type": "ClockSampler", "interval_ms": 1000}],
            "feeds": [{"instrument": "KURU2.MONUSDC"}],
            "init_ts": init_ts, "start_ts": start_ts, "end_ts": end_ts
        })
        .to_string();
        let csv = unchunked_csv(SignalSamplingConfig::from_json(&json).unwrap());
        csv.lines().skip(1).map(str::to_owned).collect::<Vec<_>>()
    };
    let (init, start) = ("2026-12-04T14:58:00Z", "2026-12-04T14:59:00Z");
    let (boundary, end) = ("2026-12-04T15:00:00Z", "2026-12-04T15:01:00Z");
    let whole = run(init, start, end);
    assert_eq!(whole.len(), 120);
    assert!(
        whole
            .iter()
            .all(|row| !row.contains(",,") && !row.ends_with(','))
    );

    let earlier = run(init, start, boundary);
    assert_eq!(earlier, whole[..60]);
    assert_eq!(run("2026-12-04T14:59:50Z", boundary, end), whole[60..]);

    let cold = run(boundary, boundary, end);
    assert_eq!(cold.len(), 60);
    assert!(cold[0].starts_with("1796396400000000000,"));
    assert_eq!(cold[1..], whole[61..]);
}

#[test]
fn continuation_does_not_reseed_stale_orders_or_drop_boundary_trades() {
    let mut sampling = config(&["KURU1.MONUSDC"]);
    sampling.init_ts = Some(json!("2026-08-06T13:16:00Z"));
    sampling.start_ts = Some(json!("2026-08-06T13:20:00Z"));
    sampling.end_ts = Some(json!("2026-08-06T13:29:00Z"));
    sampling.samplers.push(
        serde_json::from_value(json!({
            "id": "BookSampler:all", "type": "BookSampler", "instrument": "KURU1.MONUSDC"
        }))
        .unwrap(),
    );
    let expected = unchunked_csv(sampling.clone());
    let mut run = HistoricalSignalSamplingRun::new(sampling, Some(fixture_root())).unwrap();
    run.run_sampling_chunked(60_000_000_000, None).unwrap();
    assert_eq!(run.signal_sampling.to_csv(), expected);
}

#[test]
fn custom_signal_runs_through_signal_sampling_with_custom_registry() {
    use monte_config::SignalConfig;
    use monte_core::SignalId;
    use monte_signals::{BuildError, Signal, SignalRegistry, SignalValue, required_id};

    struct FixedSignal {
        id: SignalId,
    }
    impl Signal for FixedSignal {
        fn id(&self) -> &SignalId {
            &self.id
        }
        fn dependencies(&self) -> &[SignalId] {
            &[]
        }
        fn value(&self) -> SignalValue {
            SignalValue::Number(7.5)
        }
        fn is_valid(&self) -> bool {
            true
        }
    }

    fn build_fixed(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        Ok(Box::new(FixedSignal {
            id: required_id(config)?,
        }))
    }

    let mut registry = SignalRegistry::with_builtins();
    registry.register("CustomFixed", build_fixed);

    let json = json!({
        "samplers": [{"id": "ClockSampler:1s", "type": "ClockSampler", "interval_ms": 1000}],
        "signals": [{"id": "CustomFixed:0123456789abcdef", "type": "CustomFixed"}],
        "output_signals": ["CustomFixed:0123456789abcdef"],
        "feeds": [{"instrument": "KURU1.MONUSDC"}],
        "init_ts": 0, "start_ts": 10_000_000_000_u64, "end_ts": 12_000_000_000_u64
    })
    .to_string();

    assert!(SignalSamplingConfig::from_json(&json).is_err());
    let config =
        SignalSamplingConfig::from_json_with_registry(&json, &registry.validation_registry())
            .unwrap();
    let mut run =
        HistoricalSignalSamplingRun::new_with_registry(config, Some(fixture_root()), &registry)
            .unwrap();
    let mut out = Vec::new();
    run.write_samples(&mut out).unwrap();
    let csv = String::from_utf8(out).unwrap();
    let lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        lines[0],
        "timestamp,ClockSampler:1s,CustomFixed:0123456789abcdef"
    );
    assert_eq!(lines.len(), 3);
    assert!(lines[1..].iter().all(|line| line.ends_with(",7.5")));
}

#[test]
fn signal_sampling_applies_feed_settings_policy_overrides() {
    use monte_core::{InstrumentId, Side};
    use monte_engine::BookSnapshot;
    use monte_feed::{BookUpdate, FeedBookLevel, TradeUpdate};

    let json = json!({
        "samplers": [{"id": "ClockSampler:1s", "type": "ClockSampler", "interval_ms": 1000}],
        "signals": [
            {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
        ],
        "output_signals": ["Midpoint:btc"],
        "feeds": [{"instrument": "BINANCE.BTCUSDT"}],
        "feed_settings": {
            "BINANCE.BTCUSDT": {
                "seeding_mode": "immediate",
                "trades_lead_the_book": false,
                "caps_book_depth": false
            }
        },
        "init_ts": 0,
        "start_ts": 1_000_000_000_u64,
        "end_ts": 2_000_000_000_u64
    })
    .to_string();

    let cfg = SignalSamplingConfig::from_json(&json).unwrap();
    let mut run = HistoricalSignalSamplingRun::new(cfg, Some(fixture_root())).unwrap();
    let btc = InstrumentId::from("BINANCE.BTCUSDT");

    // seeding_mode: "immediate" seeds Binance on the first book update.
    run.market_data.on_book_update(
        btc.clone(),
        BookUpdate::new(100, Side::Buy, 100.0, 0.0, 5.0),
    );
    assert!(run.market_data.feed_is_valid(&btc));

    // caps_book_depth: false retains all 30 deep levels (> 200 bps).
    let bids: Vec<FeedBookLevel> = (0..30)
        .map(|i| FeedBookLevel::aggregate(99.9 - i as f64 * 0.5, 10.0))
        .collect();
    let asks: Vec<FeedBookLevel> = (0..30)
        .map(|i| FeedBookLevel::aggregate(100.1 + i as f64 * 0.5, 10.0))
        .collect();
    run.market_data
        .on_book_snapshot(BookSnapshot::new(200, "BINANCE.BTCUSDT", bids, asks));
    assert_eq!(run.market_data.feeds[&btc].buy_book().levels().len(), 30);

    // trades_lead_the_book: false leaves best ask untouched on a buy trade.
    run.market_data
        .on_trade_update(btc.clone(), TradeUpdate::new(300, Side::Buy, 100.1, 4.0));
    assert_eq!(
        run.market_data.feeds[&btc].best_ask().unwrap().quantity,
        10.0
    );
}

#[test]
fn feed_sources_from_settings_maps_archive_source_and_channel() {
    use crate::util::feed_sources_from_settings;
    use monte_config::{ArchiveSource, FeedSettings};
    use monte_core::InstrumentId;
    use monte_market_data::replay::HistoricalFeedSource;
    use std::collections::BTreeMap;

    let settings = BTreeMap::from([
        (
            InstrumentId::from("BINANCE.BTCUSDT"),
            FeedSettings {
                max_book_depth_bps: None,
                archive_source: Some(ArchiveSource::External),
                archive_channel: Some("bbo".to_owned()),
                ..FeedSettings::default()
            },
        ),
        (
            InstrumentId::from("EXT_MODEL.MONUSDC"),
            FeedSettings {
                max_book_depth_bps: None,
                archive_source: None,
                archive_channel: Some("custom".to_owned()),
                ..FeedSettings::default()
            },
        ),
        (
            InstrumentId::from("COINBASE.MONUSD"),
            FeedSettings {
                max_book_depth_bps: Some(200.0),
                archive_source: Some(ArchiveSource::Native),
                archive_channel: None,
                ..FeedSettings::default()
            },
        ),
        (
            InstrumentId::from("OKX.MONUSDT"),
            FeedSettings {
                max_book_depth_bps: Some(100.0),
                archive_source: None,
                archive_channel: None,
                ..FeedSettings::default()
            },
        ),
    ]);

    let sources = feed_sources_from_settings(&settings);
    assert_eq!(
        sources.get(&InstrumentId::from("BINANCE.BTCUSDT")),
        Some(&HistoricalFeedSource::external(Some("bbo".to_owned())))
    );
    assert_eq!(
        sources.get(&InstrumentId::from("EXT_MODEL.MONUSDC")),
        Some(&HistoricalFeedSource::external(Some("custom".to_owned())))
    );
    assert_eq!(
        sources.get(&InstrumentId::from("COINBASE.MONUSD")),
        Some(&HistoricalFeedSource::native())
    );
    assert!(!sources.contains_key(&InstrumentId::from("OKX.MONUSDT")));
}

#[test]
fn shared_sampling_matches_separate_runs_and_checks_clocks_before_writing() {
    let root = std::env::temp_dir().join(format!("shared-sampling-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let spec = root.join("second.json");
    let first = root.join("first.csv");
    let second = root.join("second.csv");
    let make_second = |interval| {
        json!({
            "start_ts": "2026-06-29T01:00:00Z", "end_ts": "2026-06-29T01:01:00Z",
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [{"id": "BookField:ask", "type": "BookField", "instrument": "COINBASE.MONUSD",
                         "side": "ask", "field": "price", "level": 0}],
            "output_signals": ["BookField:ask"],
            "samplers": [{"id": "ClockSampler:second", "type": "ClockSampler", "interval_ms": interval}]
        }).to_string()
    };
    let base = config(&["COINBASE.MONUSD"]);
    let write = || {
        shared::write_shared(
            base.clone(),
            first.clone(),
            vec![(spec.clone(), second.clone())],
            None,
            Some(fixture_root()),
            &SignalRegistry::with_builtins(),
        )
    };
    std::fs::write(&spec, make_second(500)).unwrap();
    assert!(write().is_err());
    assert!(!first.exists() && !second.exists());
    std::fs::write(&spec, make_second(1000)).unwrap();
    let error = shared::write_shared(
        base.clone(),
        root.join("missing/../second.csv"),
        vec![(spec.clone(), second.clone())],
        None,
        Some(fixture_root()),
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("duplicate sampling destination"));
    assert!(!second.exists());
    write().unwrap();
    assert_eq!(std::fs::read_to_string(first).unwrap(), unchunked_csv(base));
    assert_eq!(
        std::fs::read_to_string(second).unwrap(),
        unchunked_csv(SignalSamplingConfig::from_json(&make_second(1000)).unwrap())
    );
    std::fs::remove_dir_all(root).unwrap();
}
