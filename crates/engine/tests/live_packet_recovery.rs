use monte_core::signal_envelope::SignalOutputValue;
use monte_core::{InstrumentId, MarketDataTrigger, Side};
use monte_engine::live_feed_health::{
    FeedAgeChange, FeedEnvelopeRef, LiveFeedHealth, PrepareDeferredOutcome, PreparePacketOutcome,
};
use monte_engine::{BookSnapshot, MarketDataEngine, MarketDataPacket, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, TradeUpdate};
use monte_signals::{SignalRegistry, SignalValue};
use std::sync::Arc;

const SECOND: u64 = 1_000_000_000;
const START: u64 = 1_000 * SECOND;

fn envelope<'a>(id: &'a InstrumentId, session: &'a str, seq: u64) -> FeedEnvelopeRef<'a> {
    FeedEnvelopeRef {
        instrument: id,
        publisher_sequence: Some(seq),
        publisher_session_id: Some(session),
        event_ts_ns: None,
    }
}

fn image(id: &InstrumentId, ts: u64) -> MarketDataPacket {
    let book = BookSnapshot::new(
        ts,
        id.clone(),
        [FeedBookLevel::aggregate(100.0, 5.0)],
        [FeedBookLevel::aggregate(102.0, 5.0)],
    );
    MarketDataPacket::single(MarketDataUpdate::recorder_book_snapshot(book))
}

fn setup(id: &InstrumentId) -> (MarketDataEngine, LiveFeedHealth) {
    let engine =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    let health = LiveFeedHealth::new(Default::default(), &Default::default(), 2 * SECOND);
    (engine, health)
}

fn deliver(
    md: &mut MarketDataEngine,
    h: &mut LiveFeedHealth,
    e: FeedEnvelopeRef<'_>,
    p: MarketDataPacket,
) {
    let now = p.timestamp();
    h.observe_envelope(md, e, Some(&p), now);
    let PreparePacketOutcome::Processed {
        packet: Some(kept), ..
    } = h.prepare_packet(md, p, Some(e), now)
    else {
        panic!("expected a kept packet")
    };
    md.on_packet(kept);
}

#[test]
fn deferring_a_recorder_image_preserves_the_order_guard() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    for ts in [START, START + 1, START - 1] {
        for deferred in [false, true] {
            let (mut md, mut h) = setup(&id);
            deliver(&mut md, &mut h, envelope(&id, "a", 0), image(&id, START));
            assert!(md.feed_is_valid(&id));

            let e = envelope(&id, "a", 2);
            let now = START + SECOND;
            let snapshot = image(&id, ts);
            h.observe_envelope(&mut md, e, Some(&snapshot), now);
            assert!(md.feed_is_gapped(&id));
            let packet = if deferred {
                let PrepareDeferredOutcome::DecodeNeeded { token, .. } =
                    h.prepare_deferred_preview(&mut md, &snapshot, Some(e), None, now)
                else {
                    panic!("expected a recovery image")
                };
                assert_eq!(h.next_hold_expiry_ns(), None);
                let decoded = image(&id, ts);
                h.complete_deferred_packet(&mut md, decoded, Some(e), token)
                    .packet
                    .expect("expected decoded image to be kept")
            } else {
                let PreparePacketOutcome::Processed {
                    packet: Some(kept), ..
                } = h.prepare_packet(&mut md, snapshot, Some(e), now)
                else {
                    panic!("expected a recovery image")
                };
                kept
            };
            md.on_packet(packet);
            h.release_expired_holds(&mut md, now + 3 * SECOND);
            assert_eq!(
                md.feed_is_valid(&id),
                ts >= START,
                "ts={ts}, deferred={deferred}"
            );
        }
    }
}

#[test]
fn a_repeated_image_cannot_disable_future_silence_checks() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    let (mut md, mut h) = setup(&id);
    deliver(
        &mut md,
        &mut h,
        FeedEnvelopeRef::direct(&id),
        image(&id, START),
    );
    assert!(md.feed_is_valid(&id));
    let now = START + 31 * SECOND;
    h.hold_silent_feeds(&mut md, now);
    assert!(md.feed_is_stale(&id));

    let repeated = image(&id, START);
    h.silence_mut().heard_direct(&md, &id, &repeated, now);
    if let PreparePacketOutcome::Processed {
        packet: Some(p), ..
    } = h.prepare_packet_with_stale_override(&mut md, repeated, None, Some(false), now)
    {
        md.on_packet(p);
    }
    assert!(
        h.next_silence_check_ns().is_some(),
        "re-armed silence deadline must be scheduled"
    );
    h.hold_silent_feeds(&mut md, now + 3600 * SECOND);
    assert!(
        !md.feed_is_valid(&id),
        "still valid after an hour of silence, next check {:?}",
        h.next_silence_check_ns()
    );
}

#[test]
fn a_preview_alone_cannot_release_a_restart_hold() {
    let id = InstrumentId::from("KRAKEN.BTCUSDP");
    let (mut md, mut h) = setup(&id);
    deliver(&mut md, &mut h, envelope(&id, "a", 0), image(&id, START));
    assert!(md.feed_is_valid(&id));
    let trade = MarketDataPacket::trade_update(
        id.clone(),
        TradeUpdate::new(START + 1, Side::Buy, 101.0, 0.1),
    );
    deliver(&mut md, &mut h, envelope(&id, "b", 0), trade);
    assert!(md.feed_is_gapped(&id));

    let e = envelope(&id, "b", 1);
    let preview = image(&id, START + 2);
    h.observe_envelope(&mut md, e, Some(&preview), START + 2);
    let PrepareDeferredOutcome::DecodeNeeded { token, .. } =
        h.prepare_deferred_preview(&mut md, &preview, Some(e), None, START + 2)
    else {
        panic!("expected preview to require full decode")
    };
    assert!(
        h.sequences().reseeding().contains(&id),
        "reseeding must remain set before full decode commits"
    );
    assert!(
        md.feed_is_gapped(&id),
        "full image has not been decoded yet"
    );

    // Committing the decoded image releases the restart hold cleanly.
    let decoded = image(&id, START + 2);
    let kept = h
        .complete_deferred_packet(&mut md, decoded, Some(e), token)
        .packet
        .expect("expected decoded image to be kept");
    md.on_packet(kept);
    assert!(!h.sequences().reseeding().contains(&id));
    assert!(!md.feed_is_gapped(&id));
    assert!(md.feed_is_valid(&id));
}

#[test]
fn a_failed_decode_keeps_the_stale_hold_until_an_image_completes() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    for stale_override in [None, Some(false)] {
        let (mut md, mut h) = setup(&id);
        deliver(&mut md, &mut h, envelope(&id, "a", 0), image(&id, START));
        let restart = START + 40 * SECOND;
        assert_eq!(h.hold_silent_feeds(&mut md, restart).len(), 1);

        // The recorder restarts; its first image previews but does not decode.
        let e = envelope(&id, "b", 0);
        let preview = image(&id, restart);
        h.observe_envelope(&mut md, e, Some(&preview), restart);
        let PrepareDeferredOutcome::DecodeNeeded { token, age_change } =
            h.prepare_deferred_preview(&mut md, &preview, Some(e), stale_override, restart)
        else {
            panic!("expected preview to require full decode")
        };
        assert_eq!(age_change, None);
        assert!(h.fail_deferred_packet(&mut md, Some(e), token, restart));
        assert!(md.feed_is_stale(&id));
        assert!(!md.feed_is_valid(&id), "the pre-outage book must stay held");

        // The next image decodes, and only its completion clears the hold.
        let now = restart + SECOND;
        let e = envelope(&id, "b", 1);
        let preview = image(&id, now);
        h.observe_envelope(&mut md, e, Some(&preview), now);
        let PrepareDeferredOutcome::DecodeNeeded { token, .. } =
            h.prepare_deferred_preview(&mut md, &preview, Some(e), stale_override, now)
        else {
            panic!("expected preview to require full decode")
        };
        assert!(md.feed_is_stale(&id));
        let done = h.complete_deferred_packet(&mut md, image(&id, now), Some(e), token);
        assert!(matches!(done.age_change, Some(FeedAgeChange::Fresh { .. })));
        md.on_packet(done.packet.expect("the image re-seeds the feed"));
        h.release_expired_holds(&mut md, restart + 2 * SECOND);
        assert!(md.feed_is_valid(&id));
    }
}

#[test]
fn a_failed_decode_is_a_lost_message_to_the_next_delta() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    let (mut md, mut h) = setup(&id);
    deliver(&mut md, &mut h, envelope(&id, "a", 0), image(&id, START));
    let restart = START + 40 * SECOND;
    h.hold_silent_feeds(&mut md, restart);

    let e = envelope(&id, "b", 0);
    let preview = image(&id, restart);
    h.observe_envelope(&mut md, e, Some(&preview), restart);
    let PrepareDeferredOutcome::DecodeNeeded { token, .. } =
        h.prepare_deferred_preview(&mut md, &preview, Some(e), None, restart)
    else {
        panic!("expected preview to require full decode")
    };
    h.fail_deferred_packet(&mut md, Some(e), token, restart);

    // Contiguous and fresh, so it clears the stale mark but not the gap hold.
    let delta = MarketDataPacket::book_update(
        id.clone(),
        BookUpdate::new(restart + 1, Side::Buy, 100.5, 0.0, 1.0),
    );
    deliver(&mut md, &mut h, envelope(&id, "b", 1), delta);
    assert!(!md.feed_is_stale(&id));
    assert!(md.feed_is_gapped(&id));
    assert!(!md.feed_is_valid(&id), "session b's book was never applied");
}

#[test]
fn a_deferred_stale_override_rearms_silence_only_on_completion() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    let (mut md, mut h) = setup(&id);
    deliver(
        &mut md,
        &mut h,
        FeedEnvelopeRef::direct(&id),
        image(&id, START),
    );
    let now = START + 31 * SECOND;
    h.hold_silent_feeds(&mut md, now);
    h.sequences_mut().mark_reseeding(id.clone());

    // A repeated timestamp does not itself end the silence.
    let repeated = image(&id, START);
    h.silence_mut().heard_direct(&md, &id, &repeated, now);
    let PrepareDeferredOutcome::DecodeNeeded { token, .. } =
        h.prepare_deferred_preview(&mut md, &repeated, None, Some(false), now)
    else {
        panic!("expected preview to require full decode")
    };
    assert_eq!(h.next_silence_check_ns(), None);
    assert!(md.feed_is_stale(&id));
    let done = h.complete_deferred_packet(&mut md, repeated, None, token);
    md.on_packet(done.packet.expect("the image re-seeds the feed"));
    assert!(md.feed_is_valid(&id));
    assert!(h.next_silence_check_ns().is_some());
}

#[test]
fn a_skipped_preview_still_clears_the_stale_hold() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    let (mut md, mut h) = setup(&id);
    deliver(&mut md, &mut h, envelope(&id, "a", 0), image(&id, START));
    let now = START + 40 * SECOND;
    h.hold_silent_feeds(&mut md, now);

    let e = envelope(&id, "a", 1);
    let preview = image(&id, now);
    h.observe_envelope(&mut md, e, Some(&preview), now);
    let outcome = h.prepare_deferred_preview(&mut md, &preview, Some(e), None, now);
    assert!(matches!(
        outcome,
        PrepareDeferredOutcome::Skip {
            age_change: Some(FeedAgeChange::Fresh { .. }),
            ..
        }
    ));
    assert!(md.feed_is_valid(&id));
}

#[test]
fn a_failed_first_image_holds_a_restarted_kraken_futures_feed() {
    let id = InstrumentId::from("KRAKEN.BTCUSDP");
    let (mut md, mut h) = setup(&id);
    deliver(&mut md, &mut h, envelope(&id, "a", 0), image(&id, START));
    assert!(md.feed_is_valid(&id));

    for (sequence, decodes) in [(0, false), (1, true)] {
        let now = START + (sequence + 1) * SECOND;
        let e = envelope(&id, "b", sequence);
        let preview = image(&id, now);
        h.observe_envelope(&mut md, e, Some(&preview), now);
        let PrepareDeferredOutcome::DecodeNeeded { token, .. } =
            h.prepare_deferred_preview(&mut md, &preview, Some(e), None, now)
        else {
            panic!("expected preview to require full decode")
        };
        assert!(md.feed_is_gapped(&id));
        assert!(!md.feed_is_valid(&id));
        if !decodes {
            h.fail_deferred_packet(&mut md, Some(e), token, now);
        } else {
            let done = h.complete_deferred_packet(&mut md, preview, Some(e), token);
            md.on_packet(done.packet.expect("the image re-seeds the feed"));
        }
    }
    h.release_expired_holds(&mut md, START + 4 * SECOND);
    assert!(!md.feed_is_gapped(&id));
    assert!(md.feed_is_valid(&id));
}

#[test]
fn a_kept_replay_image_preserves_the_archive_trigger() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    let (mut md, mut h) = setup(&id);
    let mut packet = image(&id, START);
    let trigger = Arc::new(MarketDataTrigger {
        exchange: "BINANCE".into(),
        instrument: id.clone(),
        channel: Some("default".into()),
        publisher_session_id: Some("a".into()),
        publisher_sequence: Some(12),
        source_sequence: Some(100),
    });
    packet.archived_trigger = Some(trigger.clone());
    h.silence_mut().heard_direct(&md, &id, &packet, START);
    let PreparePacketOutcome::Processed {
        packet: Some(kept), ..
    } = h.prepare_packet_with_stale_override(&mut md, packet, None, Some(false), START)
    else {
        panic!("expected a seed image")
    };
    assert_eq!(kept.archived_trigger, Some(trigger));
}

#[test]
fn signal_output_value_converts_from_signal_value_via_public_api() {
    assert_eq!(
        SignalOutputValue::from_signal_value(&SignalValue::Number(12.5)),
        Some(SignalOutputValue::Number(12.5))
    );
    assert_eq!(
        SignalOutputValue::from_signal_value(&SignalValue::Number(f64::NAN)),
        None
    );
    assert_eq!(
        SignalOutputValue::from_signal_value(&SignalValue::Integer(i128::from(u64::MAX) + 5)),
        Some(SignalOutputValue::Integer(i128::from(u64::MAX) + 5))
    );
    assert_eq!(
        SignalOutputValue::from_signal_value(&SignalValue::Text("ok".to_owned())),
        Some(SignalOutputValue::Text("ok".to_owned()))
    );
}
