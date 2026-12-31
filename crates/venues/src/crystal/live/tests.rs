use super::super::DEFAULT_ROUTER;
use super::super::tests::{
    OWNER, PRICE, QUOTE, full_fill, order_log, params, receipt, replace, submit,
};
use super::*;
use crate::evm::transport::mock::Shared;
use monte_core::{ActionLifecycleTimestamps, Side, VenueOrderId};
use monte_execution::{
    CANCEL_BATCH_ROLLBACK_REASON, CancelOrderRequest, ExecutionVenue, OrderEvent,
};
use std::thread;
use std::time::{Duration, Instant};

fn spawn(settings: CrystalLiveSettings) -> (CrystalLiveVenue, Shared) {
    let transport = Shared::default();
    let venue = CrystalExecutionVenue::new(
        transport.clone(),
        params(),
        DEFAULT_ROUTER.into(),
        OWNER.into(),
        false,
    )
    .unwrap();
    (
        spawn_crystal_live_venue(venue, settings).unwrap(),
        transport,
    )
}

fn fast() -> CrystalLiveSettings {
    CrystalLiveSettings {
        poll_interval: Duration::from_millis(5),
        max_consecutive_poll_failures: 3,
    }
}

/// Poll until `done` holds or a second passes, collecting events.
fn wait_for(
    venue: &mut CrystalLiveVenue,
    mut done: impl FnMut(&[OrderEvent], &mut CrystalLiveVenue) -> bool,
) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut events = Vec::new();
    while Instant::now() < deadline {
        events.extend(venue.poll());
        if done(&events, venue) {
            return events;
        }
        thread::sleep(Duration::from_millis(2));
    }
    panic!("timed out; events so far: {events:?}");
}

#[test]
fn submits_on_the_worker_and_delivers_confirmations() {
    let (mut venue, transport) = spawn(fast());
    venue.submit(submit(Side::Buy)).unwrap();
    wait_for(&mut venue, |_, _| {
        !transport.0.lock().unwrap().sent.is_empty()
    });
    transport
        .0
        .lock()
        .unwrap()
        .receipts
        .push_back(receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]));
    let events = wait_for(&mut venue, |events, _| !events.is_empty());
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Accepted { venue_order_id, .. }] if venue_order_id == &VenueOrderId::from("1")
    ));
    assert!(venue.check_health().is_ok());
}

/// Our own transaction is answered when its receipt arrives, however long
/// polling then takes to read its block. A fill in another user's
/// transaction is first seen by the poll.
#[test]
fn our_own_transactions_are_answered_when_their_receipts_arrive() {
    let (mut venue, transport) = spawn(fast());
    venue.submit(submit(Side::Buy)).unwrap();
    wait_for(&mut venue, |_, _| {
        !transport.0.lock().unwrap().sent.is_empty()
    });
    let polled_from = crate::worker::now_timestamp_ns();
    {
        let mut mock = transport.0.lock().unwrap();
        let ours = receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]);
        mock.answer_times.push((ours.transaction_hash.clone(), 7));
        mock.receipts.extend([ours, full_fill()]);
    }
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut answers = Vec::new();
    while answers.len() < 2 {
        assert!(Instant::now() < deadline, "timed out: {answers:?}");
        answers.extend(venue.poll_with_timing());
        thread::sleep(Duration::from_millis(2));
    }
    assert!(matches!(answers[0].event, OrderEvent::Accepted { .. }));
    assert_eq!(answers[0].timing.answer_observed_ts, Some(7));
    assert!(matches!(answers[1].event, OrderEvent::Filled { .. }));
    assert!(answers[1].timing.answer_observed_ts.unwrap() >= polled_from);
}

/// Nothing is broadcast when the venue refuses a request, so the order manager
/// gets a rejection and the strategy keeps running.
#[test]
fn a_request_refused_before_broadcast_is_rejected_not_fatal() {
    let (mut venue, transport) = spawn(fast());
    transport.0.lock().unwrap().fail_send = true;
    venue.submit(submit(Side::Buy)).unwrap();
    let events = wait_for(&mut venue, |events, _| !events.is_empty());
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Rejected { reason, transaction_hash: None, .. }] if reason == "preflight failed"
    ));

    // A cancel for an order that never went live is a cancel rejection.
    let request = submit(Side::Buy);
    venue
        .cancel(CancelOrderRequest {
            timestamp: 2,
            internal_order_id: request.internal_order_id,
            venue_order_id: None,
            actor_id: request.actor_id,
            instrument: request.instrument,
            side: Side::Buy,
        })
        .unwrap();
    let events = wait_for(&mut venue, |events, _| !events.is_empty());
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::CancelRejected { .. }]
    ));
    assert!(venue.check_health().is_ok());
}

/// A refused replace sent nothing, so the parent still rests: its cancel is
/// rolled back rather than failed, and the new order is rejected.
#[test]
fn a_replace_refused_before_broadcast_rejects_the_new_order() {
    let (mut venue, _transport) = spawn(fast());
    venue.replace(replace(0.021, 300.0)).unwrap();
    let events = wait_for(&mut venue, |events, _| events.len() >= 2);
    assert!(
        matches!(
            events.as_slice(),
            [
                OrderEvent::CancelRejected { internal_order_id: parent, reason: rollback, .. },
                OrderEvent::Rejected { internal_order_id: child, reason, .. },
            ] if parent.as_str() == "test-order"
                && rollback == CANCEL_BATCH_ROLLBACK_REASON
                && child.as_str() == "test-order-2"
                && reason == "unknown internal order ID"
        ),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
}

/// The worker can confirm the parent's fill before the strategy sees it; a
/// replace sent in that window reports the parent gone, not a rejection.
#[test]
fn a_replace_of_a_filled_parent_reports_the_parent_gone() {
    let (mut venue, transport) = spawn(fast());
    venue.submit(submit(Side::Buy)).unwrap();
    wait_for(&mut venue, |_, _| {
        !transport.0.lock().unwrap().sent.is_empty()
    });
    transport
        .0
        .lock()
        .unwrap()
        .receipts
        .extend([receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]), full_fill()]);
    wait_for(&mut venue, |events, _| events.len() >= 2);

    venue.replace(replace(0.021, 300.0)).unwrap();
    let events = wait_for(&mut venue, |events, _| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Rejected { internal_order_id, reason, .. }]
                if internal_order_id.as_str() == "test-order-2"
                    && reason == monte_execution::REPLACED_ORDER_GONE_REASON
        ),
        "{events:?}"
    );
    assert_eq!(transport.0.lock().unwrap().sent.len(), 1);
}

/// The transport rereads blocks after a failed poll, so a short outage loses
/// nothing; only a long run of failures stops the venue.
#[test]
fn poll_failures_are_retried_then_fatal() {
    let (mut venue, transport) = spawn(CrystalLiveSettings {
        poll_interval: Duration::from_millis(5),
        max_consecutive_poll_failures: 1_000,
    });
    venue.submit(submit(Side::Buy)).unwrap();
    wait_for(&mut venue, |_, _| {
        !transport.0.lock().unwrap().sent.is_empty()
    });
    {
        let mut mock = transport.0.lock().unwrap();
        mock.fail_poll = true;
        mock.receipts
            .push_back(receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]));
    }
    thread::sleep(Duration::from_millis(30));
    assert!(venue.check_health().is_ok());
    transport.0.lock().unwrap().fail_poll = false;
    let events = wait_for(&mut venue, |events, _| !events.is_empty());
    assert!(matches!(events.as_slice(), [OrderEvent::Accepted { .. }]));

    let (mut venue, transport) = spawn(fast());
    transport.0.lock().unwrap().fail_poll = true;
    wait_for(&mut venue, |_, venue| venue.check_health().is_err());
    let error = venue.check_health().unwrap_err();
    assert!(
        error.message().contains("failed 3 times in a row"),
        "{error}"
    );
    assert!(venue.submit(submit(Side::Buy)).is_err());
}

/// A returned send wakes the worker, so its receipt does not wait out the
/// poll interval.
#[test]
fn a_returned_send_is_applied_without_waiting_for_the_poll_interval() {
    let (mut venue, transport) = spawn(CrystalLiveSettings {
        poll_interval: Duration::from_secs(60),
        max_consecutive_poll_failures: 3,
    });
    venue.submit(submit(Side::Buy)).unwrap();
    wait_for(&mut venue, |_, _| {
        !transport.0.lock().unwrap().sent.is_empty()
    });
    let waker = {
        let mut mock = transport.0.lock().unwrap();
        mock.receipts
            .push_back(receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]));
        mock.waker.clone().unwrap()
    };
    waker();
    let events = wait_for(&mut venue, |events, _| !events.is_empty());
    assert!(matches!(events.as_slice(), [OrderEvent::Accepted { .. }]));
}

/// The strategy holds each action record until its request is timed, so every
/// request is: a sent one with its call times, a refused one with none.
#[test]
fn every_request_is_timed_for_its_action_record() {
    let (mut venue, transport) = spawn(fast());
    assert!(venue.defers_action_records_until_timing());
    let timings = |venue: &mut CrystalLiveVenue| {
        let mut timings = Vec::new();
        wait_for(venue, |_, venue| {
            timings.extend(venue.poll_action_lifecycle_timestamps());
            !timings.is_empty()
        });
        timings
    };

    venue.submit(submit(Side::Buy)).unwrap();
    let sent = timings(&mut venue);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].internal_order_id.as_str(), "test-order");
    assert_eq!(sent[0].timing.send_start_ts, Some(1));

    transport.0.lock().unwrap().fail_send = true;
    venue.replace(replace(0.021, 300.0)).unwrap();
    let refused = timings(&mut venue);
    // A replace's record is keyed by its new order.
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].internal_order_id.as_str(), "test-order-2");
    assert_eq!(refused[0].timing, ActionLifecycleTimestamps::default());
}

/// A fatal error sweeps the account's resting orders once, on the worker:
/// the strategy sends the venue nothing more, so nothing else would.
#[test]
fn a_fatal_error_sweeps_the_resting_orders_once() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let transport = Shared::default();
    let sweeps = Arc::new(AtomicUsize::new(0));
    let counted = sweeps.clone();
    let venue = CrystalExecutionVenue::new(
        transport.clone(),
        params(),
        DEFAULT_ROUTER.into(),
        OWNER.into(),
        false,
    )
    .unwrap()
    .with_fatal_sweep(Box::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        Ok(2)
    }));
    let mut venue = spawn_crystal_live_venue(venue, fast()).unwrap();
    transport.0.lock().unwrap().fail_poll = true;
    wait_for(&mut venue, |_, venue| venue.check_health().is_err());
    let deadline = Instant::now() + Duration::from_secs(1);
    while sweeps.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "no sweep");
        thread::sleep(Duration::from_millis(2));
    }
    // Later polls and requests do not sweep again.
    assert!(venue.submit(submit(Side::Buy)).is_err());
    thread::sleep(Duration::from_millis(50));
    assert_eq!(sweeps.load(Ordering::SeqCst), 1);
}
