//! The simulator on recorded latency; the curve itself is tested in
//! `crate::latency_trace`.

use super::*;
use crate::{LatencyLeg, LatencySample, LatencyTrace};
use std::sync::Arc;

/// Samples given as `(sent ms, latency ms)`.
fn trace(legs: &[(LatencyLeg, &[(u64, u64)])]) -> Arc<LatencyTrace> {
    Arc::new(
        legs.iter()
            .fold(LatencyTrace::default(), |trace, (leg, samples)| {
                trace
                    .with_leg(
                        *leg,
                        samples.iter().map(|(sent, latency)| LatencySample {
                            departed: sent * MS,
                            latency_ns: latency * MS,
                        }),
                    )
                    .unwrap()
            }),
    )
}

/// A simulator with a 10-lot bid at 99 and ask at 101, and fixed latencies of
/// 20 ms to submit, 20 ms to cancel, and 5 ms to respond.
fn simulator(instrument: &str, trace: Option<Arc<LatencyTrace>>) -> OrderBookExchangeSimulator {
    let mut simulator = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig::new(20, 20).on_venue_time(5),
    );
    if let Some(trace) = trace {
        simulator.set_latency_trace(trace);
    }
    simulator.on_book_snapshot(&BookSnapshot::new(
        0,
        instrument,
        vec![FeedBookLevel::aggregate(99.0, 10.0)],
        vec![FeedBookLevel::aggregate(101.0, 10.0)],
    ));
    simulator
}

fn request(instrument: &str, id: &str, sent: u64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: sent * MS,
        price: 99.5,
        post_only,
        ..submit_request(id, instrument, Side::Buy)
    }
}

fn received(events: &[OrderEvent]) -> Vec<(&str, u64)> {
    events
        .iter()
        .map(|event| (event.internal_order_id().as_str(), event.timestamp() / MS))
        .collect()
}

#[test]
fn each_leg_uses_its_samples_or_the_fixed_latency() {
    const BYBIT: &str = "BYBIT.BTCUSDTP";
    let recorded = trace(&[
        (LatencyLeg::AloSubmit, &[(0, 2), (100, 42)]),
        (LatencyLeg::Response, &[(0, 1), (100, 1)]),
    ]);
    let mut simulator = simulator(BYBIT, Some(recorded));
    // Halfway between a 2 ms and a 42 ms sample.
    simulator.submit(request(BYBIT, "alo", 50, true)).unwrap();
    // No samples for this leg, so the fixed 20 ms.
    simulator.submit(request(BYBIT, "gtc", 60, false)).unwrap();
    simulator.advance_to(200 * MS);
    let events = simulator.poll_events_until(200 * MS);
    assert_eq!(received(&events), [("alo", 73), ("gtc", 81)]);
    let cancel = simulator
        .cancel_generic(200 * MS, GenericCancel::new("alo", None))
        .unwrap();
    assert_eq!(cancel.visible_timestamp, 220 * MS);
}

#[test]
fn a_spike_lets_a_trade_reach_an_order_before_its_cancel() {
    const BYBIT: &str = "BYBIT.BTCUSDTP";
    let run = |trace| {
        let mut simulator = simulator(BYBIT, trace);
        simulator.submit(request(BYBIT, "quote", 0, true)).unwrap();
        simulator.advance_to(100 * MS);
        simulator
            .cancel_generic(100 * MS, GenericCancel::new("quote", None))
            .unwrap();
        simulator.advance_to(150 * MS);
        simulator.on_trade_update(
            &BYBIT.into(),
            &TradeUpdate::new(150 * MS, Side::Sell, 99.5, 1.0),
        );
        simulator.advance_to(500 * MS);
        simulator.poll_events_until(500 * MS)
    };
    let fixed = run(None);
    assert!(matches!(fixed[1], OrderEvent::CancelAccepted { .. }));
    let spiked = run(Some(trace(&[(
        LatencyLeg::Cancel,
        &[(0, 20), (100, 80), (200, 20)],
    )])));
    assert_eq!(received(&spiked), [("quote", 25), ("quote", 155)]);
    assert!(matches!(spiked[1], OrderEvent::Filled { .. }));
}

#[test]
fn responses_arrive_in_the_order_the_venue_sent_them() {
    const BYBIT: &str = "BYBIT.BTCUSDTP";
    let recorded = trace(&[
        (LatencyLeg::AloSubmit, &[(0, 0), (100, 0)]),
        (LatencyLeg::Response, &[(10, 100), (20, 1), (300, 1)]),
    ]);
    let mut simulator = simulator(BYBIT, Some(recorded));
    for (id, sent) in [("first", 10), ("second", 20)] {
        simulator.submit(request(BYBIT, id, sent, true)).unwrap();
    }
    simulator.advance_to(50 * MS);
    assert_eq!(simulator.next_work_timestamp(), Some(110 * MS));
    assert!(!simulator.has_events_until(110 * MS - 1));
    assert!(simulator.poll_events_until(110 * MS - 1).is_empty());
    let events = simulator.poll_events_until(110 * MS);
    assert_eq!(received(&events), [("first", 110), ("second", 110)]);
}

#[test]
fn lighter_samples_already_include_speed_bumps_and_keep_the_key_in_order() {
    const LIGHTER: &str = "LIGHTER.BTCUSDCP";
    let recorded = trace(&[
        (LatencyLeg::AloSubmit, &[(0, 7)]),
        (LatencyLeg::NonAloSubmit, &[(0, 160)]),
    ]);
    let mut simulator = simulator(LIGHTER, Some(recorded));
    simulator.submit(request(LIGHTER, "gtc", 0, false)).unwrap();
    simulator.submit(request(LIGHTER, "alo", 1, true)).unwrap();
    simulator.advance_to(500 * MS);
    let events = simulator.poll_events_until(500 * MS);
    assert_eq!(received(&events), [("gtc", 165), ("alo", 165)]);
}

#[test]
fn a_constant_trace_matches_the_same_fixed_latencies() {
    const BYBIT: &str = "BYBIT.BTCUSDTP";
    let constant = LatencyLeg::ALL.map(|leg| match leg {
        LatencyLeg::Response => (leg, [(30, 5), (70, 5)]),
        _ => (leg, [(30, 20), (70, 20)]),
    });
    let constant = trace(
        &constant
            .each_ref()
            .map(|(leg, samples)| (*leg, &samples[..])),
    );
    let run = |trace| {
        let mut simulator = simulator(BYBIT, trace);
        for (index, sent) in [0, 40, 41, 90].into_iter().enumerate() {
            let id = format!("order-{index}");
            simulator
                .submit(request(BYBIT, &id, sent, index % 2 == 0))
                .unwrap();
        }
        simulator.advance_to(100 * MS);
        simulator
            .replace(replace_on(BYBIT, 100 * MS, "order-0", "order-4", 99.0))
            .unwrap();
        simulator
            .cancel_generic(101 * MS, GenericCancel::new("order-1", None))
            .unwrap();
        simulator.advance_to(300 * MS);
        (
            simulator.order_log().to_vec(),
            simulator.poll_events_until(300 * MS),
        )
    };
    assert_eq!(run(Some(constant)), run(None));
}

#[test]
fn a_trace_needs_venue_time_and_a_configured_instrument() {
    let build = |config| {
        MultiInstrumentOrderBookExchangeSimulator::new([("BYBIT.BTCUSDTP".into(), config)]).unwrap()
    };
    let recorded = trace(&[(LatencyLeg::Cancel, &[(0, 1)])]);
    let fixed = OrderBookExchangeSimulatorConfig::new(0, 0);
    let error =
        |result: Result<_, monte_execution::ExecutionError>| result.err().unwrap().to_string();
    assert!(
        error(build(fixed).with_latency_trace(&"BYBIT.BTCUSDTP".into(), recorded.clone()))
            .contains("requires venue time")
    );
    let venue = || build(fixed.on_venue_time(0));
    assert!(
        error(venue().with_latency_trace(&"BYBIT.ETHUSDTP".into(), recorded.clone()))
            .contains("no simulator configured")
    );
    assert!(
        venue()
            .with_latency_trace(&"BYBIT.BTCUSDTP".into(), recorded)
            .is_ok()
    );
}

/// Activity is on the venue's clock: a request when it arrives, and a fill when
/// it happens, though the strategy hears of it 5 ms later.
#[test]
fn activity_has_when_requests_and_fills_reach_the_venue() {
    use crate::VenueActivityKind::{Cancel, Fill, Order};
    const BYBIT: &str = "BYBIT.BTCUSDTP";
    let mut simulator = simulator(BYBIT, None);
    simulator.log_activity(Arc::default());
    simulator.submit(request(BYBIT, "quote", 0, true)).unwrap();
    simulator.advance_to(100 * MS);
    simulator.on_trade_update(
        &BYBIT.into(),
        &TradeUpdate::new(100 * MS, Side::Sell, 99.5, 1.0),
    );
    // Sent after the fill, before its response arrives at 105 ms.
    simulator.submit(request(BYBIT, "next", 102, true)).unwrap();
    simulator.poll_events_until(110 * MS);
    simulator
        .cancel_generic(120 * MS, GenericCancel::new("next", None))
        .unwrap();
    let activity: Vec<_> = (simulator.activity(simulator.instrument()).iter())
        .map(|activity| (activity.at / MS, activity.kind))
        .collect();
    assert_eq!(
        activity,
        [
            (20, Order),
            (122, Order),
            (100, Fill { quote: 99.5 }),
            (140, Cancel)
        ]
    );
}
