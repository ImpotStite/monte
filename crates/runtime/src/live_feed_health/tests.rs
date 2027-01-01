use super::*;
use monte_config::OnchainBlocks;
use monte_core::InstrumentId;
use monte_engine::{BookSnapshot, MarketDataEngine, MarketDataPacket, MarketDataUpdate};
use monte_feed::FeedBookLevel;
use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope, parse_market_data_envelope};
use monte_signals::SignalRegistry;
use serde_json::json;
use std::collections::BTreeMap;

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
    assert_eq!(
        health.observe_envelope(
            &mut market_data,
            env0.as_feed_health_ref(),
            env0.packet.as_ref(),
            base,
        ),
        None
    );
    let PreparePacketOutcome::Processed {
        packet: Some(pkt0), ..
    } = health.prepare_packet(
        &mut market_data,
        env0.packet.unwrap(),
        Some(env0.meta.as_feed_health_ref()),
        base,
    )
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
    health.observe_envelope(
        &mut market_data,
        older.as_feed_health_ref(),
        older.packet.as_ref(),
        t1,
    );
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            older.packet.unwrap(),
            Some(older.meta.as_feed_health_ref()),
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
        health.observe_envelope(
            &mut market_data,
            restart_env.as_feed_health_ref(),
            restart_env.packet.as_ref(),
            t2,
        ),
        Some(SequenceEvent::SessionChanged { .. })
    ));
    let PreparePacketOutcome::Processed {
        packet: Some(pkt2), ..
    } = health.prepare_packet(
        &mut market_data,
        restart_env.packet.unwrap(),
        Some(restart_env.meta.as_feed_health_ref()),
        t2,
    )
    else {
        panic!("first packet in new session must be accepted");
    };
    market_data.on_packet(pkt2);
    assert!(
        health.sequences().reseeding().is_empty(),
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
    health.observe_envelope(
        &mut market_data,
        post_restart_older.as_feed_health_ref(),
        post_restart_older.packet.as_ref(),
        t3,
    );
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            post_restart_older.packet.unwrap(),
            Some(post_restart_older.meta.as_feed_health_ref()),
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
    health.observe_envelope(
        &mut market_data,
        rec_img.as_feed_health_ref(),
        rec_img.packet.as_ref(),
        t4,
    );
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            rec_img.packet.unwrap(),
            Some(rec_img.meta.as_feed_health_ref()),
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
    health.observe_envelope(
        &mut market_data,
        env0.as_feed_health_ref(),
        env0.packet.as_ref(),
        base,
    );
    if let PreparePacketOutcome::Processed {
        packet: Some(pkt), ..
    } = health.prepare_packet(
        &mut market_data,
        env0.packet.unwrap(),
        Some(env0.meta.as_feed_health_ref()),
        base,
    ) {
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
        health.observe_envelope(
            &mut market_data,
            gap_env.as_feed_health_ref(),
            gap_env.packet.as_ref(),
            t_gap,
        ),
        Some(SequenceEvent::Gap {
            missing: 4,
            validity_changed: true,
            ..
        })
    ));
    assert!(!market_data.feed_is_valid(&btc));

    // Jump straight past BOTH deadlines (base + 6s) with no book update after
    // the gap: the gap hold stays latched (no wake expiry scheduled), silence
    // also fires, and the feed remains invalid throughout.
    assert_eq!(health.next_hold_expiry_ns(), None);
    let t_late = base + 6 * SECOND;
    let released = health.release_expired_holds(&mut market_data, t_late);
    let silent = health.hold_silent_feeds(&mut market_data, t_late);
    assert!(released.is_empty());
    assert_eq!(silent.len(), 1);
    assert!(market_data.feed_is_stale(&btc));
    assert!(market_data.feed_is_gapped(&btc));
    assert!(!market_data.feed_is_valid(&btc));

    // A fresh book snapshot arriving after expiry clears the hold on release.
    let heal_env = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", t_late, 6, "sess-1"),
        packet: Some(snapshot_packet("BINANCE.BTCUSDT", t_late, 100.0, 101.0)),
    };
    health.observe_envelope(
        &mut market_data,
        heal_env.as_feed_health_ref(),
        heal_env.packet.as_ref(),
        t_late,
    );
    if let PreparePacketOutcome::Processed {
        packet: Some(pkt), ..
    } = health.prepare_packet(
        &mut market_data,
        heal_env.packet.unwrap(),
        Some(heal_env.meta.as_feed_health_ref()),
        t_late,
    ) {
        market_data.on_packet(pkt);
    }
    assert_eq!(health.next_hold_expiry_ns(), Some(t_gap + 2 * SECOND));
    assert_eq!(
        health.release_expired_holds(&mut market_data, t_late).len(),
        1
    );
    assert!(!market_data.feed_is_gapped(&btc));
    assert!(market_data.feed_is_valid(&btc));
}

fn deliver_envelope(
    health: &mut LiveFeedHealth,
    md: &mut MarketDataEngine,
    meta: EnvelopeMeta,
    packet: Option<MarketDataPacket>,
    now: u64,
) {
    let env = ParsedEnvelope { meta, packet };
    health.observe_envelope(md, env.as_feed_health_ref(), env.packet.as_ref(), now);
    if let Some(p) = env.packet
        && let PreparePacketOutcome::Processed {
            packet: Some(kept), ..
        } = health.prepare_packet(md, p, Some(env.meta.as_feed_health_ref()), now)
    {
        md.on_packet(kept);
    }
}

#[test]
fn scalar_only_gap_hold_expires_on_timer_while_mixed_feed_waits_for_book() {
    let inst = InstrumentId::from("EXT_MODEL.MONUSDC");
    let base = 1000 * SECOND;
    for mixed in [false, true] {
        let mut configs: Vec<monte_config::SignalConfig> = vec![
            serde_json::from_value(json!({
                "id": "ExternalScalar:fair", "type": "ExternalScalar",
                "instrument": inst.as_str(), "key": "fair"
            }))
            .unwrap(),
        ];
        if mixed {
            configs.push(
                serde_json::from_value(json!({
                    "id": "Midpoint:mid", "type": "Midpoint", "instrument": inst.as_str()
                }))
                .unwrap(),
            );
        }
        let mut md = MarketDataEngine::from_signal_configs(
            &configs,
            [inst.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut health =
            LiveFeedHealth::new(FeedAgePolicy::default(), &BTreeMap::new(), 2 * SECOND);
        let scalar = |ts| {
            MarketDataPacket::scalar_update(monte_feed::ScalarUpdate::new(
                ts,
                inst.clone(),
                "fair",
                Some(10.5),
            ))
        };
        let seed = if mixed {
            snapshot_packet(inst.as_str(), base, 10.0, 11.0)
        } else {
            scalar(base)
        };
        deliver_envelope(
            &mut health,
            &mut md,
            make_meta(inst.as_str(), base, 0, "s"),
            Some(seed),
            base,
        );
        assert!(md.feed_is_valid(&inst));

        // A second gap extends the timer. No further data arrives on the scalar-only feed.
        for (seq, ts) in [(2, base + SECOND), (4, base + 2 * SECOND)] {
            deliver_envelope(
                &mut health,
                &mut md,
                make_meta(inst.as_str(), ts, seq, "s"),
                None,
                ts,
            );
        }
        let deadline = base + 4 * SECOND;
        if mixed {
            let ts = deadline - SECOND;
            deliver_envelope(
                &mut health,
                &mut md,
                make_meta(inst.as_str(), ts, 5, "s"),
                Some(scalar(ts)),
                ts,
            );
        }
        assert!(
            health
                .release_expired_holds(&mut md, deadline - 1)
                .is_empty()
        );
        assert!(md.feed_is_gapped(&inst));
        assert_eq!(health.next_hold_expiry_ns(), (!mixed).then_some(deadline));
        health.release_expired_holds(&mut md, deadline);
        assert_eq!(md.feed_is_valid(&inst), !mixed);
        assert_eq!(md.feed_is_gapped(&inst), mixed);
    }
}

#[test]
fn incremental_depth_gap_waits_for_a_full_book_before_releasing_the_hold() {
    for symbol in ["ASTER.BTCUSDTP", "KALSHI.TEST", "KALSHI.PERP.XRPUSDP"] {
        let id = InstrumentId::from(symbol);
        let mut md = MarketDataEngine::from_signal_configs(
            &[],
            [id.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut health = LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND);
        deliver_envelope(
            &mut health,
            &mut md,
            make_meta(symbol, SECOND, 0, "s"),
            Some(snapshot_packet(symbol, SECOND, 0.50, 0.60)),
            SECOND,
        );
        // Sequence 1 deleted the best bid. Later asks cannot repair it.
        for seq in [2, 3] {
            let ts = (seq + 1) * SECOND;
            let ask = MarketDataUpdate::book_update(
                symbol,
                monte_feed::BookUpdate::new(ts, monte_core::Side::Sell, 0.60, 0., seq as f64),
            );
            deliver_envelope(
                &mut health,
                &mut md,
                make_meta(symbol, ts, seq, "s"),
                Some(MarketDataPacket::single(ask)),
                ts,
            );
        }
        assert!(
            health
                .release_expired_holds(&mut md, 16 * SECOND)
                .is_empty()
        );
        assert!(!md.feed_is_valid(&id));

        let ts = 20 * SECOND;
        deliver_envelope(
            &mut health,
            &mut md,
            make_meta(symbol, ts, 4, "s"),
            Some(recorder_snapshot_packet(symbol, ts, 0.49, 0.60)),
            ts,
        );
        assert_eq!(health.release_expired_holds(&mut md, ts).len(), 1);
        assert!(md.feed_is_valid(&id));
        assert_eq!(
            md.feeds.get(&id).unwrap().buy_book().levels()[0].price,
            0.49
        );
    }
}

#[test]
fn gap_recovery_requires_sequence_progress_and_rejects_strictly_older_deltas() {
    let inst = InstrumentId::from("OKX.ETHUSDT");
    let mut md = MarketDataEngine::from_signal_configs(
        &[],
        [inst.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut health = LiveFeedHealth::new(FeedAgePolicy::default(), &BTreeMap::new(), 2 * SECOND);
    let base = 1000 * SECOND;
    let meta = |seq| make_meta(inst.as_str(), base, seq, "s");
    let delta = |ts| {
        Some(MarketDataPacket::book_update(
            inst.clone(),
            monte_feed::BookUpdate::new(ts, monte_core::Side::Buy, 10.0, 5.0, 7.0),
        ))
    };
    deliver_envelope(
        &mut health,
        &mut md,
        meta(0),
        Some(snapshot_packet(inst.as_str(), base, 10.0, 11.0)),
        base,
    );
    deliver_envelope(&mut health, &mut md, meta(1), delta(base), base);
    deliver_envelope(&mut health, &mut md, meta(3), None, base);
    let mut unsequenced = meta(4);
    unsequenced.publisher_sequence = None;
    for (envelope, packet) in [
        (meta(1), delta(base)), // Replay of the pre-gap delta at an equal timestamp.
        (meta(4), delta(base - 1)), // Forward sequence, older packet.
        (meta(4), delta(base)), // Duplicate of the current sequence.
        (meta(5), None),
        (unsequenced, delta(base)),
    ] {
        deliver_envelope(&mut health, &mut md, envelope, packet, base);
        assert_eq!(health.next_hold_expiry_ns(), None);
    }
    // Equal timestamps are allowed when the sequence advances.
    deliver_envelope(&mut health, &mut md, meta(6), delta(base), base);
    assert_eq!(health.next_hold_expiry_ns(), Some(base + 2 * SECOND));

    // A non-empty snapshot on the gap itself qualifies at the extended deadline.
    let ts = base + SECOND;
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(inst.as_str(), ts, 8, "s"),
        Some(snapshot_packet(inst.as_str(), ts, 10.0, 11.0)),
        ts,
    );
    assert_eq!(health.next_hold_expiry_ns(), Some(ts + 2 * SECOND));

    // A new gap cancels that eligibility. A clean restart can satisfy the new hold.
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(inst.as_str(), ts, 10, "s"),
        None,
        ts,
    );
    assert_eq!(health.next_hold_expiry_ns(), None);
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(inst.as_str(), ts, 0, "new"),
        delta(ts),
        ts,
    );
    assert_eq!(health.next_hold_expiry_ns(), Some(ts + 2 * SECOND));
}

#[test]
fn gap_hold_requires_book_update_not_trades_empty_or_gap_envelope_delta() {
    use monte_core::Side;
    use monte_feed::{BookUpdate, TradeUpdate};

    let inst = InstrumentId::from("OKX.ETHUSDT");
    let mut market_data = MarketDataEngine::from_signal_configs(
        &[],
        [inst.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let policy = FeedAgePolicy::new(30 * SECOND, BTreeMap::new());
    let mut health = LiveFeedHealth::new(policy, &BTreeMap::new(), 2 * SECOND);
    let base = 1_000 * SECOND;

    let deliver = |health: &mut LiveFeedHealth,
                   md: &mut MarketDataEngine,
                   seq: u64,
                   ts: u64,
                   pkt: Option<MarketDataPacket>| {
        deliver_envelope(health, md, make_meta("OKX.ETHUSDT", ts, seq, "s1"), pkt, ts);
    };

    // Seed at seq 0.
    deliver(
        &mut health,
        &mut market_data,
        0,
        base,
        Some(snapshot_packet("OKX.ETHUSDT", base, 10.0, 11.0)),
    );
    assert!(market_data.feed_is_valid(&inst));

    // Gap 0 -> 2 carrying an incremental level delta on the gap envelope itself.
    let t_gap = base + SECOND;
    let delta = |ts: u64| {
        MarketDataPacket::single(MarketDataUpdate::book_update(
            inst.clone(),
            BookUpdate::new(ts, Side::Buy, 10.0, 5.0, 7.0),
        ))
    };
    deliver(&mut health, &mut market_data, 2, t_gap, Some(delta(t_gap)));
    assert!(market_data.feed_is_gapped(&inst));
    assert_eq!(health.next_hold_expiry_ns(), None);

    // Trade-only and empty envelopes after the gap must not satisfy the hold.
    let t_trade = t_gap + SECOND;
    let trade = MarketDataPacket::single(MarketDataUpdate::trade_update(
        inst.as_str(),
        TradeUpdate::new(t_trade, Side::Buy, 11.0, 1.0),
    ));
    deliver(&mut health, &mut market_data, 3, t_trade, Some(trade));
    deliver(&mut health, &mut market_data, 4, t_trade + 1, None);
    assert_eq!(health.next_hold_expiry_ns(), None);
    assert!(
        health
            .release_expired_holds(&mut market_data, t_gap + 5 * SECOND)
            .is_empty()
    );
    assert!(market_data.feed_is_gapped(&inst));

    // A subsequent envelope's book delta satisfies the hold; next release clears it.
    let t_fix = t_gap + 6 * SECOND;
    deliver(&mut health, &mut market_data, 5, t_fix, Some(delta(t_fix)));
    assert_eq!(health.next_hold_expiry_ns(), Some(t_gap + 2 * SECOND));
    assert_eq!(
        health.release_expired_holds(&mut market_data, t_fix).len(),
        1
    );
    assert!(!market_data.feed_is_gapped(&inst));
    assert!(market_data.feed_is_valid(&inst));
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
    let mut health = LiveFeedHealth::new(FeedAgePolicy::default(), &BTreeMap::new(), 10 * SECOND);
    let base = 1_700_000_000 * SECOND;

    // Seed BTCUSDT at base.
    let seed = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base, 0, "sess-1"),
        packet: Some(snapshot_packet("BINANCE.BTCUSDT", base, 100.0, 102.0)),
    };
    health.observe_envelope(
        &mut market_data,
        seed.as_feed_health_ref(),
        seed.packet.as_ref(),
        base,
    );
    let PreparePacketOutcome::Processed {
        packet: Some(pkt), ..
    } = health.prepare_packet(
        &mut market_data,
        seed.packet.unwrap(),
        Some(seed.meta.as_feed_health_ref()),
        base,
    )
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
        packet: Some(snapshot_packet(
            "BINANCE.BTCUSDT",
            base - SECOND,
            90.0,
            91.0,
        )),
    };
    health.observe_envelope(
        &mut market_data,
        older_bbo.as_feed_health_ref(),
        older_bbo.packet.as_ref(),
        base + 10_000_000,
    );
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            older_bbo.packet.unwrap(),
            Some(older_bbo.meta.as_feed_health_ref()),
            base + 10_000_000,
        ),
        PreparePacketOutcome::DroppedOutOfOrder(_)
    ));

    // Strictly older incremental BookUpdate delta must NOT be dropped.
    let older_delta = ParsedEnvelope {
        meta: make_meta("BINANCE.BTCUSDT", base - 2 * SECOND, 2, "sess-1"),
        packet: Some(MarketDataPacket::single(MarketDataUpdate::book_update(
            "BINANCE.BTCUSDT",
            monte_feed::BookUpdate::new(base - 2 * SECOND, monte_core::Side::Buy, 99.5, 0.0, 1.0),
        ))),
    };
    health.observe_envelope(
        &mut market_data,
        older_delta.as_feed_health_ref(),
        older_delta.packet.as_ref(),
        base + 20_000_000,
    );
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            older_delta.packet.unwrap(),
            Some(older_delta.meta.as_feed_health_ref()),
            base + 20_000_000,
        ),
        PreparePacketOutcome::Processed {
            packet: Some(_),
            ..
        }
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
    health.observe_envelope(
        &mut market_data,
        empty_unseed.as_feed_health_ref(),
        empty_unseed.packet.as_ref(),
        base + 30_000_000,
    );
    assert!(matches!(
        health.prepare_packet(
            &mut market_data,
            empty_unseed.packet.unwrap(),
            Some(empty_unseed.meta.as_feed_health_ref()),
            base + 30_000_000,
        ),
        PreparePacketOutcome::Processed {
            packet: Some(_),
            ..
        }
    ));
}

#[test]
fn kraken_futures_restart_requires_a_book_even_at_sequence_zero() {
    let name = "KRAKEN.BTCUSDP";
    let id = InstrumentId::from(name);
    for (seq, snap) in [(0, false), (1, false), (0, true)] {
        let mut data = MarketDataEngine::from_signal_configs(
            &[],
            [id.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut health = LiveFeedHealth::new(
            FeedAgePolicy::default(),
            &BTreeMap::new(),
            DEFAULT_FEED_GAP_HOLD_NS,
        );
        let base = 1_790_000_000 * SECOND;
        for restart in [false, true] {
            let t = if restart { base + 32 * SECOND } else { base };
            if restart {
                health.hold_silent_feeds(&mut data, t);
                assert!(data.feed_is_stale(&id));
                assert!(!data.feed_is_valid(&id));
            }
            let packet = if !restart {
                snapshot_packet(name, t, 46000., 46001.)
            } else if snap {
                snapshot_packet(name, t, 46500., 46501.)
            } else {
                MarketDataPacket::trade_update(
                    id.clone(),
                    monte_feed::TradeUpdate::new(t, monte_core::Side::Buy, 46500., 0.2),
                )
            };
            let env = ParsedEnvelope {
                meta: make_meta(
                    name,
                    t,
                    if restart { seq } else { 0 },
                    if restart { "new" } else { "old" },
                ),
                packet: Some(packet),
            };
            health.observe_envelope(&mut data, env.as_feed_health_ref(), env.packet.as_ref(), t);
            let PreparePacketOutcome::Processed {
                packet: Some(pkt), ..
            } = health.prepare_packet(
                &mut data,
                env.packet.unwrap(),
                Some(env.meta.as_feed_health_ref()),
                t,
            )
            else {
                panic!()
            };
            data.on_packet(pkt);
            if restart {
                assert_eq!(data.feed_is_valid(&id), snap);
            }
        }
    }
}

#[test]
fn kraken_futures_restart_gap_outlives_the_timer_until_a_snapshot() {
    let name = "KRAKEN.BTCUSDP";
    let id = InstrumentId::from(name);
    let mut md =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let mut health = LiveFeedHealth::new(FeedAgePolicy::default(), &BTreeMap::new(), SECOND);
    let base = 1_790_000_000 * SECOND;
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(name, base, 0, "old"),
        Some(snapshot_packet(name, base, 10., 11.)),
        base,
    );
    for seq in 1..=2 {
        let ts = base + seq;
        let delta = MarketDataPacket::single(MarketDataUpdate::book_update(
            id.clone(),
            monte_feed::BookUpdate::new(ts, monte_core::Side::Buy, 10., 5., 7.),
        ));
        deliver_envelope(
            &mut health,
            &mut md,
            make_meta(name, ts, seq, "new"),
            Some(delta),
            ts,
        );
    }
    let ts = base + 2 * SECOND;
    assert!(health.release_expired_holds(&mut md, ts).is_empty());
    assert!(md.feed_is_gapped(&id));
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(name, ts, 3, "new"),
        Some(snapshot_packet(name, ts, 12., 13.)),
        ts,
    );
    health.release_expired_holds(&mut md, ts);
    assert!(md.feed_is_valid(&id));
}

#[test]
fn empty_bitget_envelopes_count_for_continuity_but_not_freshness() {
    let symbol = "BITGET.ETHUSDTP";
    let id = InstrumentId::from(symbol);
    let mut md =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let mut health = LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND);
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(symbol, SECOND, 0, "s"),
        Some(snapshot_packet(symbol, SECOND, 100.0, 101.0)),
        SECOND,
    );
    assert!(md.feed_is_valid(&id));
    for seq in 1..=3 {
        let now = seq * 10 * SECOND;
        let mut meta = make_meta(symbol, now, seq, "s");
        meta.source_sequence = Some(100);
        deliver_envelope(&mut health, &mut md, meta, None, now);
    }
    health.hold_silent_feeds(&mut md, 32 * SECOND);
    assert!(md.feed_is_stale(&id));

    // A real update recovers immediately because no publisher sequence was missed.
    let now = 33 * SECOND;
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(symbol, now, 4, "s"),
        Some(snapshot_packet(symbol, now, 101.0, 102.0)),
        now,
    );
    assert!(md.feed_is_valid(&id));
}

#[test]
fn trades_cannot_refresh_silent_depth_or_mask_an_old_join_image() {
    for symbol in [
        "ARCUS.BTCUSDGP",
        "ASTER.BTCUSDTP",
        "BULLET.BTCUSDCP",
        "KALSHI.TEST",
        "GUM.BTCUSDCP",
    ] {
        let id = InstrumentId::from(symbol);
        let setup = || {
            (
                MarketDataEngine::from_signal_configs(
                    &[],
                    [id.clone()],
                    &SignalRegistry::with_builtins(),
                )
                .unwrap(),
                LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND),
            )
        };
        let trade = |ts| {
            MarketDataPacket::trade_update(
                id.clone(),
                monte_feed::TradeUpdate::new(ts, monte_core::Side::Buy, 0.60, 1.0),
            )
        };
        let (mut md, mut h) = setup();
        deliver_envelope(
            &mut h,
            &mut md,
            make_meta(symbol, SECOND, 0, "s"),
            Some(snapshot_packet(symbol, SECOND, 0.50, 0.60)),
            SECOND,
        );
        deliver_envelope(
            &mut h,
            &mut md,
            make_meta(symbol, 25 * SECOND, 1, "s"),
            Some(trade(25 * SECOND)),
            25 * SECOND,
        );
        h.hold_silent_feeds(&mut md, 32 * SECOND);
        assert!(md.feed_is_stale(&id));
        deliver_envelope(
            &mut h,
            &mut md,
            make_meta(symbol, 33 * SECOND, 2, "s"),
            Some(trade(33 * SECOND)),
            33 * SECOND,
        );
        assert!(md.feed_is_stale(&id));
        deliver_envelope(
            &mut h,
            &mut md,
            make_meta(symbol, 34 * SECOND, 3, "s"),
            Some(snapshot_packet(symbol, 34 * SECOND, 0.50, 0.60)),
            34 * SECOND,
        );
        assert!(md.feed_is_valid(&id));
        // A subscriber joining mid-session may see only trades before
        // the publisher disappears. The first trade starts the timer.
        let (mut md, mut h) = setup();
        for (seq, ts) in [(101, SECOND), (102, 25 * SECOND)] {
            deliver_envelope(
                &mut h,
                &mut md,
                make_meta(symbol, ts, seq, "s"),
                Some(trade(ts)),
                ts,
            );
            assert_eq!(h.next_silence_check_ns(), Some(31 * SECOND + 1));
            assert!(!md.feed_is_stale(&id));
        }
        h.hold_silent_feeds(&mut md, 32 * SECOND);
        assert!(md.feed_is_stale(&id));
        deliver_envelope(
            &mut h,
            &mut md,
            make_meta(symbol, 33 * SECOND, 103, "s"),
            Some(snapshot_packet(symbol, 33 * SECOND, 0.50, 0.60)),
            33 * SECOND,
        );
        assert!(md.feed_is_valid(&id));

        let (mut md, mut h) = setup();
        deliver_envelope(
            &mut h,
            &mut md,
            make_meta(symbol, 59 * SECOND, 101, "s"),
            Some(trade(59 * SECOND)),
            59 * SECOND,
        );
        assert!(!md.feed_is_valid(&id));
        deliver_envelope(
            &mut h,
            &mut md,
            make_meta(symbol, SECOND, 102, "s"),
            Some(recorder_snapshot_packet(symbol, SECOND, 0.50, 0.60)),
            60 * SECOND,
        );
        assert!(md.feed_is_stale(&id));
        assert!(!md.feed_is_valid(&id));
    }
}

#[test]
fn aster_keeps_unchanged_depth_when_the_midpoint_moves() {
    let symbol = "ASTER.BTCUSDTP";
    let id = InstrumentId::from(symbol);
    let engine = || {
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::with_builtins())
            .unwrap()
    };
    let image = |ts, start| {
        BookSnapshot::new(
            ts,
            id.clone(),
            (start..=20)
                .map(|i| FeedBookLevel::aggregate(100.0 - f64::from(i) / 10., 1.))
                .collect::<Vec<_>>(),
            vec![FeedBookLevel::aggregate(100.1, 1.)],
        )
    };
    let mut live = engine();
    let mut replay = engine();
    let mut health = LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND);
    let mut send = |seq, update| {
        let ts = (seq + 1) * SECOND;
        deliver_envelope(
            &mut health,
            &mut live,
            make_meta(symbol, ts, seq, "s"),
            Some(MarketDataPacket::single(update)),
            ts,
        );
    };
    send(0, MarketDataUpdate::book_snapshot(image(SECOND, 0)));
    // The unchanged 98 bid moves from 205 to 195 bps from the midpoint.
    for (seq, price) in [(1, 100.), (2, 99.9)] {
        send(
            seq,
            MarketDataUpdate::book_update(
                symbol,
                monte_feed::BookUpdate::new(
                    (seq + 1) * SECOND,
                    monte_core::Side::Buy,
                    price,
                    1.,
                    0.,
                ),
            ),
        );
    }
    send(
        3,
        MarketDataUpdate::recorder_book_snapshot(image(3 * SECOND, 2)),
    );
    replay.on_book_snapshot(image(4 * SECOND, 2));
    for md in [&live, &replay] {
        assert!(md.feed_is_valid(&id));
        let bids = md.feeds.get(&id).unwrap().buy_book().levels();
        assert_eq!(bids.len(), 19);
        assert_eq!(bids.back().unwrap().price, 98.);
    }
}

#[test]
fn recorder_image_silence_deadline_uses_depth_time_on_join_and_gap_recovery() {
    for symbol in [
        "ARCUS.BTCUSDGP",
        "ASTER.BTCUSDTP",
        "BULK.BTCUSDCP",
        "BULLET.BTCUSDCP",
        "KALSHI.TEST",
        "KALSHI.PERP.XRPUSDP",
    ] {
        let id = InstrumentId::from(symbol);
        for (trade_first, recovering) in [(false, false), (true, false), (true, true)] {
            let mut md = MarketDataEngine::from_signal_configs(
                &[],
                [id.clone()],
                &SignalRegistry::with_builtins(),
            )
            .unwrap();
            let mut health = LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND);
            if recovering {
                // Miss sequence 100, then discover the gap on a trade.
                let ts = 30 * SECOND + SECOND / 2;
                deliver_envelope(
                    &mut health,
                    &mut md,
                    make_meta(symbol, ts, 99, "s"),
                    Some(snapshot_packet(symbol, ts, 0.49, 0.60)),
                    ts,
                );
                assert!(md.feed_is_valid(&id));
            }
            if trade_first {
                let ts = if recovering { 32 } else { 59 } * SECOND;
                let trade = MarketDataPacket::trade_update(
                    id.clone(),
                    monte_feed::TradeUpdate::new(ts, monte_core::Side::Buy, 0.60, 1.),
                );
                deliver_envelope(
                    &mut health,
                    &mut md,
                    make_meta(symbol, ts, 101, "s"),
                    Some(trade),
                    ts,
                );
            }
            assert_eq!(md.feed_is_gapped(&id), recovering);
            // The image has only one second of freshness left on arrival.
            let depth = 31 * SECOND;
            // These recorders publish their images as plain book snapshots.
            let image = if ["ARCUS.", "BULK.", "BULLET."]
                .iter()
                .any(|venue| symbol.starts_with(venue))
            {
                snapshot_packet(symbol, depth, 0.50, 0.60)
            } else {
                recorder_snapshot_packet(symbol, depth, 0.50, 0.60)
            };
            deliver_envelope(
                &mut health,
                &mut md,
                make_meta(symbol, depth, 102, "s"),
                Some(image),
                60 * SECOND,
            );
            health.release_expired_holds(&mut md, 60 * SECOND);
            assert!(md.feed_is_valid(&id));
            assert_eq!(health.next_silence_check_ns(), Some(61 * SECOND + 1));
            health.hold_silent_feeds(&mut md, 62 * SECOND);
            assert!(md.feed_is_stale(&id));
        }
    }
}

#[test]
fn overdue_trades_can_trip_the_stale_hold_but_only_depth_can_clear_it() {
    for symbol in [
        "ARCUS.BTCUSDGP",
        "ASTER.BTCUSDTP",
        "BULLET.BTCUSDCP",
        "KALSHI.TEST",
        "KALSHI.PERP.XRPUSDP",
        "GUM.BTCUSDCP",
    ] {
        let id = InstrumentId::from(symbol);
        let mut md = MarketDataEngine::from_signal_configs(
            &[],
            [id.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut health = LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND);
        for (seq, ts, now) in [(0, SECOND, SECOND), (1, 2 * SECOND, 31 * SECOND)] {
            deliver_envelope(
                &mut health,
                &mut md,
                make_meta(symbol, ts, seq, "s"),
                Some(snapshot_packet(symbol, ts, 0.50, 0.60)),
                now,
            );
        }
        assert!(md.feed_is_valid(&id));
        let deadline = health.next_silence_check_ns();
        for (seq, ts, now) in [(2, 3 * SECOND, 34 * SECOND), (3, 35 * SECOND, 35 * SECOND)] {
            let trade = MarketDataPacket::trade_update(
                id.clone(),
                monte_feed::TradeUpdate::new(ts, monte_core::Side::Buy, 0.60, 1.),
            );
            deliver_envelope(
                &mut health,
                &mut md,
                make_meta(symbol, ts, seq, "s"),
                Some(trade),
                now,
            );
            assert!(md.feed_is_stale(&id));
            assert_eq!(health.next_silence_check_ns(), deadline);
        }
        let ts = 36 * SECOND;
        deliver_envelope(
            &mut health,
            &mut md,
            make_meta(symbol, ts, 4, "s"),
            Some(snapshot_packet(symbol, ts, 0.50, 0.60)),
            ts,
        );
        assert!(md.feed_is_valid(&id));
    }
}

#[test]
fn scalar_only_channels_on_depth_venues_refresh_and_recover_after_silence() {
    for symbol in ["ASTER.BTCUSDTP", "KALSHI.TEST", "KALSHI.PERP.XRPUSDP"] {
        let id = InstrumentId::from(symbol);
        let config = serde_json::from_value(json!({
            "id": "ExternalScalar:fair", "type": "ExternalScalar",
            "instrument": symbol, "key": "fair"
        }))
        .unwrap();
        let mut md = MarketDataEngine::from_signal_configs(
            &[config],
            [id.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut health = LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND);
        for (seq, seconds) in [(0, 1), (1, 20), (2, 35), (3, 70)] {
            let ts = seconds * SECOND;
            health.hold_silent_feeds(&mut md, ts);
            assert_eq!(md.feed_is_stale(&id), seconds == 70);
            let scalar = MarketDataPacket::scalar_update(monte_feed::ScalarUpdate::new(
                ts,
                id.clone(),
                "fair",
                Some(10.5),
            ));
            deliver_envelope(
                &mut health,
                &mut md,
                make_meta(symbol, ts, seq, "s"),
                Some(scalar),
                ts,
            );
            assert!(md.feed_is_valid(&id));
            assert_eq!(health.next_silence_check_ns(), Some(ts + 30 * SECOND + 1));
        }
    }
}

#[test]
fn gum_markets_on_one_connection_have_independent_silence_deadlines() {
    let btc = "GUM.BTCUSDCP";
    let eth = "GUM.ETHUSDCP";
    let ids = [btc, eth].map(InstrumentId::from);
    let mut md =
        MarketDataEngine::from_signal_configs(&[], ids.clone(), &SignalRegistry::with_builtins())
            .unwrap();
    let mut health = LiveFeedHealth::new(Default::default(), &BTreeMap::new(), 10 * SECOND);
    for (symbol, seq, at) in [(btc, 0, 1), (eth, 0, 1), (eth, 1, 25)] {
        let ts = at * SECOND;
        deliver_envelope(
            &mut health,
            &mut md,
            make_meta(symbol, ts, seq, "shared"),
            Some(snapshot_packet(symbol, ts, 0.50, 0.60)),
            ts,
        );
    }
    health.hold_silent_feeds(&mut md, 32 * SECOND);
    assert!(md.feed_is_stale(&ids[0]));
    assert!(md.feed_is_valid(&ids[1]));
    deliver_envelope(
        &mut health,
        &mut md,
        make_meta(btc, 33 * SECOND, 1, "shared"),
        Some(snapshot_packet(btc, 33 * SECOND, 0.51, 0.61)),
        33 * SECOND,
    );
    assert!(ids.iter().all(|id| md.feed_is_valid(id)));
}

#[test]
fn bitget_gap_clears_depth_before_a_trade_can_make_the_recovery_image_look_old() {
    let id = InstrumentId::from("BITGET.ETHUSDTP");
    let mut md =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let mut health = LiveFeedHealth::new(
        FeedAgePolicy::new(30 * SECOND, BTreeMap::new()),
        &BTreeMap::new(),
        10 * SECOND,
    );
    let mut parser = monte_market_data::live_consume::MarketDataParser::default();
    let snapshot = |bids: serde_json::Value| {
        json!({
            "type":"BookSnapshot", "bids":bids, "asks":[{"price":101,"quantity":2}]
        })
    };
    let delta = |price, qty| {
        json!({
            "type":"BookDelta","side":"buy","price":price,"qty_after":qty
        })
    };
    let start = snapshot(json!([{"price":100,"quantity":1},{"price":99,"quantity":1}]));
    let trade = json!({"type":"Trade","price":101,"quantity":1,"side":"buy"});
    let image = snapshot(json!([{"price":99,"quantity":1}]));
    // Only publisher sequence 1 (a trade) was lost. The raw parser must
    // ignore the deletion until the image, which carries the depth receive
    // time from before the trade at 1002. A seeded feed rejects older images.
    for (publisher, received, now, mode, seq, update) in [
        (0, 1000, 1000, "start", 10, start),
        (2, 1001, 1001, "feed", 11, delta(100, 0)),
        (3, 1002, 1002, "", 0, trade),
        (4, 1001, 1003, "image_only", 11, image),
        (5, 1004, 1004, "feed", 12, delta(99, 2)),
    ] {
        let rows = if mode.is_empty() {
            json!([])
        } else {
            json!([{"book_mode":mode,"source_channel":"books50","source_sequence":seq,
                "previous_final_update_id":seq-1,"update_index":0,"update_count":1}])
        };
        let msg = json!({
            "exchange":"BITGET","instrument":"ETHUSDTP","channel":"default",
            "publisher_sequence":publisher,"publisher_session_id":"s1",
            "received_ts_ns":received*SECOND,"event_ts_ns":received*SECOND,
            "source":{"book_rows":rows},"updates":[update]
        });
        let env = parser.parse(msg.to_string().as_bytes()).unwrap().unwrap();
        deliver_envelope(&mut health, &mut md, env.meta, env.packet, now * SECOND);
        if publisher == 2 || publisher == 3 {
            assert!(md.feed_is_gapped(&id));
            assert!(!md.aggregate_books().contains_key(&id));
        }
    }
    health.release_expired_holds(&mut md, 1013 * SECOND);
    assert!(md.feed_is_valid(&id));
    let books = md.aggregate_books();
    assert_eq!(books[&id].bids.len(), 1);
    assert_eq!(books[&id].bids[0].price, 99.0);
    assert_eq!(books[&id].bids[0].quantity, 2.0);
}

#[test]
fn bitget_image_on_a_gap_repairs_depth_even_when_a_trade_was_newer() {
    let id = InstrumentId::from("BITGET.ETHUSDTP");
    for raw in [true, false] {
        let mut md = MarketDataEngine::from_signal_configs(
            &[],
            [id.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut health =
            LiveFeedHealth::new(FeedAgePolicy::default(), &BTreeMap::new(), 10 * SECOND);
        let mut parser = monte_market_data::live_consume::MarketDataParser::default();
        let snapshot = |bid, qty| {
            json!({
                "type":"BookSnapshot","bids":[{"price":bid,"quantity":qty}],
                "asks":[{"price":101,"quantity":1}]
            })
        };
        let trade = json!({"type":"Trade","price":101,"quantity":1,"side":"buy"});
        let change = if raw {
            snapshot(99, 2)
        } else {
            json!({"type":"BookDelta","price":99,"qty_after":2,"side":"buy"})
        };
        // Publisher sequence 3 invalidated books50. The surviving books1
        // image carries the last accepted depth time, before the trade.
        for (publisher, received, now, mode, channel, seq, update) in [
            (0, 1000, 1000, "start", "books1", 10, snapshot(99, 1)),
            (1, 1001, 1001, "feed", "books50", 11, snapshot(100, 1)),
            (2, 1002, 1002, "", "", 0, trade),
            (4, 1001, 1004, "image_only", "books1", 10, snapshot(99, 1)),
            (5, 1005, 1005, "feed", "books1", 15, change),
        ] {
            let mut msg = json!({
                "exchange":"BITGET","instrument":"ETHUSDTP","channel":"default",
                "publisher_sequence":publisher,"publisher_session_id":"s1",
                "received_ts_ns":received*SECOND,"event_ts_ns":received*SECOND,
                "updates":[update]
            });
            if raw && !mode.is_empty() {
                msg["source"] = json!({"book_rows":[{
                    "book_mode":mode,"source_channel":channel,"source_sequence":seq,
                    "update_index":0,"update_count":1
                }]});
            }
            let env = parser.parse(msg.to_string().as_bytes()).unwrap().unwrap();
            deliver_envelope(&mut health, &mut md, env.meta, env.packet, now * SECOND);
            if publisher == 4 {
                assert!(md.feed_is_gapped(&id));
                assert_eq!(health.next_hold_expiry_ns(), None);
                assert_eq!(health.silence().last_packet_ts_ns(&id), Some(1002 * SECOND));
                assert_eq!(md.aggregate_books()[&id].bids[0].price, 99.0);
            }
        }
        health.release_expired_holds(&mut md, 1015 * SECOND);
        assert!(md.feed_is_valid(&id));
        let books = md.aggregate_books();
        assert_eq!(books[&id].bids.len(), 1);
        assert_eq!(books[&id].bids[0].price, 99.0);
        assert_eq!(books[&id].bids[0].quantity, 2.0);
    }
}

#[test]
fn bitget_gap_does_not_allow_a_snapshot_to_rewind_depth() {
    let name = "BITGET.ETHUSDTP";
    let id = InstrumentId::from(name);
    let mut md =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let mut health = LiveFeedHealth::new(FeedAgePolicy::default(), &BTreeMap::new(), 10 * SECOND);
    for (seq, ts, bid) in [(0, 1000, 99.0), (2, 999, 100.0)] {
        deliver_envelope(
            &mut health,
            &mut md,
            make_meta(name, ts * SECOND, seq, "s1"),
            Some(snapshot_packet(name, ts * SECOND, bid, 101.0)),
            (1000 + seq) * SECOND,
        );
    }
    assert_eq!(md.aggregate_books()[&id].bids[0].price, 99.0);
    assert!(md.feed_is_gapped(&id));
    assert_eq!(health.next_hold_expiry_ns(), None);
}
