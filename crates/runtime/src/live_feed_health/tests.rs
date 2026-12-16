use super::*;
use monte_config::OnchainBlocks;
use monte_engine::BookSnapshot;
use monte_feed::FeedBookLevel;
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_signals::SignalRegistry;
use serde_json::json;

const SECOND: u64 = 1_000_000_000;

fn make_meta(instrument: &str, ts_ns: u64, seq: u64, session: &str) -> EnvelopeMeta {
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
        .expect("parse envelope meta")
        .expect("non-heartbeat")
        .meta
}

fn snapshot_packet(instrument: &str, ts_ns: u64, bid: f64, ask: f64) -> MarketDataPacket {
    MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
        ts_ns,
        InstrumentId::from(instrument),
        vec![FeedBookLevel::aggregate(bid, 5.0)],
        vec![FeedBookLevel::aggregate(ask, 5.0)],
    ))])
}

fn recorder_snapshot_packet(instrument: &str, ts_ns: u64, bid: f64, ask: f64) -> MarketDataPacket {
    MarketDataPacket::new(vec![MarketDataUpdate::recorder_book_snapshot(
        BookSnapshot::new(
            ts_ns,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(bid, 5.0)],
            vec![FeedBookLevel::aggregate(ask, 5.0)],
        ),
    )])
}

#[test]
fn hysteresis_scales_with_per_feed_stale_limit_and_floors_at_one_ns() {
    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let eth = InstrumentId::from("OKX.ETHUSDT");
    let sol = InstrumentId::from("BINANCE.SOLUSDT");
    let mut per_feed = BTreeMap::new();
    per_feed.insert(eth.clone(), SECOND); // 1s -> fresh limit 0.5s
    per_feed.insert(sol.clone(), 1); // 1ns -> fresh limit clamped to 1ns
    let policy = FeedAgePolicy::new(DEFAULT_STALE_FEED_AGE_NS, per_feed);

    assert_eq!(
        policy.stale_and_fresh_limits_ns(&btc),
        (30 * SECOND, 2 * SECOND)
    );
    assert_eq!(
        policy.stale_and_fresh_limits_ns(&eth),
        (SECOND, 500_000_000)
    );
    assert_eq!(policy.stale_and_fresh_limits_ns(&sol), (1, 1));

    let mut market_data = MarketDataEngine::from_signal_configs(
        &[],
        [btc.clone(), eth.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let now = 100 * SECOND;

    // ETH stale limit is 1s: 1.5s old marks it stale, 0.5s old keeps it stale,
    // and 0.499s old recovers it.
    let stale_pkt = snapshot_packet("OKX.ETHUSDT", now - 1_500_000_000, 100.0, 101.0);
    assert_eq!(
        update_feed_age(&mut market_data, &stale_pkt, None, now, &policy),
        Some(FeedAgeChange::Stale {
            instrument: eth.clone(),
            age_ns: 1_500_000_000,
            stale_limit_ns: SECOND,
        })
    );
    assert!(market_data.feed_is_stale(&eth));

    let boundary_pkt = snapshot_packet("OKX.ETHUSDT", now - 500_000_000, 100.0, 101.0);
    assert_eq!(
        update_feed_age(&mut market_data, &boundary_pkt, None, now, &policy),
        None
    );
    assert!(market_data.feed_is_stale(&eth));

    let fresh_pkt = snapshot_packet("OKX.ETHUSDT", now - 499_999_999, 100.0, 101.0);
    assert_eq!(
        update_feed_age(&mut market_data, &fresh_pkt, None, now, &policy),
        Some(FeedAgeChange::Fresh {
            instrument: eth.clone(),
            age_ns: 499_999_999,
            fresh_limit_ns: 500_000_000,
        })
    );
    assert!(!market_data.feed_is_stale(&eth));
}

#[test]
fn stale_bbo_rejected_before_and_after_publisher_restart_while_recorder_images_preserved() {
    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let mut market_data =
        MarketDataEngine::from_signal_configs(&[], [btc.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let mut health = LiveFeedHealth::new(
        FeedAgePolicy::default(),
        &BTreeMap::new(),
        DEFAULT_FEED_GAP_HOLD_NS,
    );
    let base = 1_700_000_000 * SECOND;

    // Session 1, seq 0: seed 100/102.
    let env0 = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base, 0, "sess-1"),
        packet: Some(snapshot_packet("BINANCE.BTCUSDT", base, 100.0, 102.0)),
    };
    assert_eq!(health.observe_envelope(&mut market_data, &env0, base), None);
    let PreparePacketOutcome::Processed {
        packet: Some(pkt0), ..
    } = health.prepare_packet(&mut market_data, env0.packet.unwrap(), Some(&env0.meta), base)
    else {
        panic!("initial snapshot must be accepted");
    };
    market_data.on_packet(pkt0);
    assert!(market_data.feed_is_valid(&btc));

    // Session 1, seq 1: strictly older BBO (base - 60s) is dropped before book mutation.
    let t1 = base + 10_000_000;
    let older = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base - 60 * SECOND, 1, "sess-1"),
        packet: Some(snapshot_packet(
            "BINANCE.BTCUSDT",
            base - 60 * SECOND,
            10.0,
            12.0,
        )),
    };
    health.observe_envelope(&mut market_data, &older, t1);
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            older.packet.unwrap(),
            Some(&older.meta),
            t1
        ),
        PreparePacketOutcome::DroppedOutOfOrder(Some(OutOfOrderDrop { count: 1, .. }))
    ));
    assert!(!market_data.feed_is_stale(&btc));

    // Session 2 (publisher restart), seq 0: baseline resets once; accepted & clears reseeding.
    let t2 = base + 20_000_000;
    let restart_env = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", t2, 0, "sess-2"),
        packet: Some(snapshot_packet("BINANCE.BTCUSDT", t2, 101.0, 103.0)),
    };
    assert!(matches!(
        health.observe_envelope(&mut market_data, &restart_env, t2),
        Some(SequenceEvent::SessionChanged { .. })
    ));
    let PreparePacketOutcome::Processed {
        packet: Some(pkt2), ..
    } = health.prepare_packet(
        &mut market_data,
        restart_env.packet.unwrap(),
        Some(&restart_env.meta),
        t2,
    )
    else {
        panic!("first packet in new session must be accepted");
    };
    market_data.on_packet(pkt2);
    assert!(
        health.sequences.reseeding.is_empty(),
        "non-empty level BookSnapshot must clear reseeding"
    );

    // Session 2, seq 1: strictly older BBO after restart MUST still be dropped.
    let t3 = base + 30_000_000;
    let post_restart_older = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base - 90 * SECOND, 1, "sess-2"),
        packet: Some(snapshot_packet(
            "BINANCE.BTCUSDT",
            base - 90 * SECOND,
            5.0,
            6.0,
        )),
    };
    health.observe_envelope(&mut market_data, &post_restart_older, t3);
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            post_restart_older.packet.unwrap(),
            Some(&post_restart_older.meta),
            t3
        ),
        PreparePacketOutcome::DroppedOutOfOrder(Some(OutOfOrderDrop { count: 2, .. }))
    ));

    // Session 2, seq 2: synthetic 1-minute recorder snapshot carrying an older
    // timestamp is NOT treated as an out-of-order error; it reaches
    // without_seeded_recorder_snapshots and is dropped cleanly because the feed
    // is already seeded and valid (and not reseeding).
    let t4 = base + 40_000_000;
    let rec_img = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", t2 - SECOND, 2, "sess-2"),
        packet: Some(recorder_snapshot_packet(
            "BINANCE.BTCUSDT",
            t2 - SECOND,
            50.0,
            52.0,
        )),
    };
    health.observe_envelope(&mut market_data, &rec_img, t4);
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            rec_img.packet.unwrap(),
            Some(&rec_img.meta),
            t4
        ),
        PreparePacketOutcome::Processed {
            packet: None,
            age_change: None,
            ..
        }
    ));
}

#[test]
fn simultaneous_gap_hold_and_silence_expiry_keeps_feed_invalid() {
    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let mut market_data =
        MarketDataEngine::from_signal_configs(&[], [btc.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let mut silence_limits = BTreeMap::new();
    silence_limits.insert(btc.clone(), 4.0);
    let mut health = LiveFeedHealth::new(FeedAgePolicy::default(), &silence_limits, 2 * SECOND);
    let base = 1_700_000_000 * SECOND;

    // Seed feed at base.
    let env0 = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base, 0, "sess-1"),
        packet: Some(snapshot_packet("BINANCE.BTCUSDT", base, 100.0, 102.0)),
    };
    health.observe_envelope(&mut market_data, &env0, base);
    if let PreparePacketOutcome::Processed {
        packet: Some(pkt), ..
    } = health.prepare_packet(&mut market_data, env0.packet.unwrap(), Some(&env0.meta), base)
    {
        market_data.on_packet(pkt);
    }
    assert!(market_data.feed_is_valid(&btc));

    // Trigger a 2s gap hold at base + 1s (expires at base + 3s; silence expires at base + 5s).
    let t_gap = base + SECOND;
    let gap_env = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", t_gap, 5, "sess-1"),
        packet: None,
    };
    assert!(matches!(
        health.observe_envelope(&mut market_data, &gap_env, t_gap),
        Some(SequenceEvent::Gap {
            missing: 4,
            validity_changed: true,
            ..
        })
    ));
    assert!(!market_data.feed_is_valid(&btc));

    // Jump straight past BOTH deadlines (base + 6s): release_expired_holds and
    // hold_silent_feeds both fire; the feed stays invalid at the end.
    let t_late = base + 6 * SECOND;
    let released = health.release_expired_holds(&mut market_data, t_late);
    let silent = health.hold_silent_feeds(&mut market_data, t_late);
    assert_eq!(released.len(), 1);
    assert_eq!(silent.len(), 1);
    assert!(market_data.feed_is_stale(&btc));
    assert!(!market_data.feed_is_gapped(&btc));
    assert!(!market_data.feed_is_valid(&btc));
}

#[test]
fn silence_limits_derive_from_age_policy_and_explicit_overrides() {
    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let kuru = InstrumentId::from("KURU2.MONUSDC");
    let okx = InstrumentId::from("OKX.ETHUSDT");

    let mut per_feed_stale = BTreeMap::new();
    per_feed_stale.insert(btc.clone(), 5 * SECOND);
    per_feed_stale.insert(kuru.clone(), 12 * SECOND);
    let age_policy = FeedAgePolicy::new(20 * SECOND, per_feed_stale);

    let mut explicit = BTreeMap::new();
    explicit.insert(okx.clone(), 45.0);

    let silence = FeedSilence::from_seconds(age_policy, &explicit);
    assert_eq!(silence.limit_ns(&btc), 5 * SECOND);
    assert_eq!(
        silence.limit_ns(&kuru),
        ONCHAIN_SNAPSHOT_INTERVAL_NS + 12 * SECOND
    );
    assert_eq!(silence.limit_ns(&okx), 45 * SECOND);
    assert_eq!(
        silence.limit_ns(&InstrumentId::from("COINBASE.BTCUSD")),
        20 * SECOND
    );
}

#[test]
fn subject_resolution_enforces_bot_and_signal_runner_policies() {
    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let kuru = InstrumentId::from("KURU2.XAUT0USDC");
    let empty = BTreeMap::new();

    // Bot policy allows off-chain channel wildcards (md.binance.*.*) while
    // still rejecting multi-channel on-chain wildcards (md.>).
    let bot_ok = resolve_subjects(
        &[btc.clone(), kuru.clone()],
        OnchainBlocks::Finalized,
        &empty,
        &[
            "md.binance.*.*".to_owned(),
            "md.kuru2.xaut0usdc.proposed".to_owned(),
        ],
        SubjectCheckPolicy::bot(),
        "empty",
    )
    .expect("bot policy allows off-chain wildcard");
    assert_eq!(
        bot_ok.expected_by_instrument.get(&btc).map(String::as_str),
        Some("md.binance.btcusdt.default")
    );

    let bot_err = resolve_subjects(
        &[btc.clone(), kuru.clone()],
        OnchainBlocks::Finalized,
        &empty,
        &["md.>".to_owned()],
        SubjectCheckPolicy::bot(),
        "empty",
    )
    .unwrap_err();
    assert!(bot_err.contains("KURU2.XAUT0USDC on more than one channel"));

    // Signal runner policy rejects off-chain channel wildcards too and accepts
    // explicit concrete non-default channels like md.binance.*.bbo.
    let sr_wild = resolve_subjects(
        std::slice::from_ref(&btc),
        OnchainBlocks::Finalized,
        &empty,
        &["md.binance.*.*".to_owned()],
        SubjectCheckPolicy::signal_runner(),
        "empty",
    )
    .unwrap_err();
    assert!(sr_wild.contains("more than one channel"));

    let sr_bbo = resolve_subjects(
        std::slice::from_ref(&btc),
        OnchainBlocks::Finalized,
        &empty,
        &["md.binance.*.bbo".to_owned()],
        SubjectCheckPolicy::signal_runner(),
        "empty",
    )
    .expect("signal runner accepts explicit bbo channel");
    assert_eq!(
        sr_bbo.expected_by_instrument.get(&btc).map(String::as_str),
        Some("md.binance.btcusdt.bbo")
    );
}

#[test]
fn out_of_order_guard_preserves_unseed_markers_and_deltas_and_checks_seeded_state() {
    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let mut market_data =
        MarketDataEngine::from_signal_configs(&[], [btc.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let mut health = LiveFeedHealth::new(
        FeedAgePolicy::default(),
        &BTreeMap::new(),
        10 * SECOND,
    );
    let base = 1_700_000_000 * SECOND;

    // Seed BTCUSDT at base.
    let seed = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base, 0, "sess-1"),
        packet: Some(snapshot_packet("BINANCE.BTCUSDT", base, 100.0, 102.0)),
    };
    health.observe_envelope(&mut market_data, &seed, base);
    let PreparePacketOutcome::Processed {
        packet: Some(pkt), ..
    } = health.prepare_packet(&mut market_data, seed.packet.unwrap(), Some(&seed.meta), base)
    else {
        panic!("seed snapshot must be processed");
    };
    market_data.on_packet(pkt);
    assert!(market_data.feed_is_valid(&btc));

    // Mark feed stale (feed_is_valid() == false, Feed::is_valid() == true):
    // strictly older non-empty BBO snapshot must STILL be dropped.
    market_data.set_feed_stale(&btc, true);
    assert!(!market_data.feed_is_valid(&btc));
    let older_bbo = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base - SECOND, 1, "sess-1"),
        packet: Some(snapshot_packet("BINANCE.BTCUSDT", base - SECOND, 90.0, 91.0)),
    };
    health.observe_envelope(&mut market_data, &older_bbo, base + 10_000_000);
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            older_bbo.packet.unwrap(),
            Some(&older_bbo.meta),
            base + 10_000_000,
        ),
        PreparePacketOutcome::DroppedOutOfOrder(_)
    ));

    // Strictly older incremental BookUpdate delta must NOT be dropped.
    let older_delta = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base - 2 * SECOND, 2, "sess-1"),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_update(
            "BINANCE.BTCUSDT",
            monte_feed::BookUpdate::new(
                base - 2 * SECOND,
                monte_core::Side::Buy,
                99.5,
                0.0,
                1.0,
            ),
        ))),
    };
    health.observe_envelope(&mut market_data, &older_delta, base + 20_000_000);
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            older_delta.packet.unwrap(),
            Some(&older_delta.meta),
            base + 20_000_000,
        ),
        PreparePacketOutcome::Processed { packet: Some(_), .. }
    ));

    // Strictly older empty BookSnapshot unseed marker must NOT be dropped.
    let empty_unseed = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base - 3 * SECOND, 3, "sess-1"),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                base - 3 * SECOND,
                "BINANCE.BTCUSDT",
                Vec::<FeedBookLevel>::new(),
                Vec::<FeedBookLevel>::new(),
            ),
        ))),
    };
    health.observe_envelope(&mut market_data, &empty_unseed, base + 30_000_000);
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            empty_unseed.packet.unwrap(),
            Some(&empty_unseed.meta),
            base + 30_000_000,
        ),
        PreparePacketOutcome::Processed { packet: Some(_), .. }
    ));
}
