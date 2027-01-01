//! Recovery scenarios for workers that preserve confirmed resting orders.
//! Every venue must avoid duplicate placements, account for fills once and
//! resolve outstanding exposure. The fake account derives its state from
//! wire requests and explicit fills, independently of worker events.
//!
//! These scenarios also expect a recovered order to remain cancellable and
//! a cancel during recovery to be refused locally. Workers that sweep orders
//! on reconnect can cover cancels in that sweep and need different assertions.

use crate::WorkerVenue;
use monte_core::Side;
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, OrderEvent, RejectReason, SubmitOrderRequest,
};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum CancelFault {
    // Sever the connection before or after applying the cancel.
    Before,
    After,
}

#[derive(Default, Debug)]
pub(crate) struct Account {
    pub placements: Vec<(String, String)>, // venue ID, client ID
    pub open: bool,
    pub hidden: bool,
    fail_next_read: bool,
    failed_reads: usize,
    fail_reads_until_cancel: bool,
    pub empty_reads: usize,
    withhold_history: bool,
    hidden_history_reads: usize,
    cancels: Vec<(String, String)>, // wire ID, expected ID at request time
    pub cancel_fault: Option<CancelFault>,
}

impl Account {
    // Scenarios have at most one live order. Every submit commits, but its
    // HTTP reply is a gateway error, including any accidental resubmission.
    pub fn place(&mut self, venue_id: String, client_id: String) -> Option<&(String, String)> {
        let fill_previous = self.open;
        self.placements.push((venue_id, client_id));
        self.open = true;
        // Execute the previous buy as the next placement reaches the venue.
        fill_previous.then(|| &self.placements[self.placements.len() - 2])
    }

    pub fn fail_read(&mut self) -> bool {
        if std::mem::take(&mut self.fail_next_read) || (self.fail_reads_until_cancel && self.open) {
            self.failed_reads += 1;
            return true;
        }
        false
    }

    pub fn hide_history(&mut self) -> bool {
        if self.withhold_history && !self.open {
            self.hidden_history_reads += 1;
            return true;
        }
        false
    }

    pub fn snapshot(&mut self) -> Option<&(String, String)> {
        if self.hidden && self.open {
            self.empty_reads += 1;
        }
        (self.open && !self.hidden).then(|| self.placements.last().unwrap())
    }

    pub fn cancel(&mut self, id: &str, by_client_id: bool) -> bool {
        let fault = self.cancel_fault.take();
        let (venue, client) = self.placements.last().unwrap();
        let expected = if by_client_id { client } else { venue };
        self.cancels.push((id.to_owned(), expected.clone()));
        if fault != Some(CancelFault::Before) && id == expected {
            self.open = false;
        }
        fault.is_some()
    }
}

pub(crate) trait Fixture: Sized {
    const REARM: bool;
    fn connect() -> (Self, WorkerVenue);
    fn disconnect(&self);
    fn order_update(&self, venue_id: &str, client_id: &str, canceled: bool);
    fn buy(id: &str) -> SubmitOrderRequest;
    fn account<R>(&self, f: impl FnOnce(&mut Account) -> R) -> R;
}

fn next(venue: &mut WorkerVenue) -> OrderEvent {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        venue.check_health().unwrap();
        let mut events = venue.poll();
        if !events.is_empty() {
            assert_eq!(events.len(), 1, "unexpected extra events: {events:?}");
            return events.pop().unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "worker did not resolve the request"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

// A worker can report an event before finishing its position check. Only a
// local refusal proves it is safe to retry. Never retry a lost wire reply.
fn when_ready(venue: &mut WorkerVenue, send: impl Fn(&mut WorkerVenue)) -> OrderEvent {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        send(venue);
        let event = next(venue);
        match event {
            OrderEvent::Rejected {
                reason: RejectReason::Reconnecting(_),
                ..
            }
            | OrderEvent::CancelRejected {
                reason: RejectReason::Reconnecting(_),
                ..
            } => {
                assert!(Instant::now() < deadline, "stuck recovering: {event:?}");
            }
            _ => return event,
        }
    }
}

fn accepted<F: Fixture>(fake: &F, event: OrderEvent, id: &str, count: usize) {
    let OrderEvent::Accepted {
        internal_order_id,
        venue_order_id,
        ..
    } = event
    else {
        panic!("expected acceptance of {id}: {event:?}");
    };
    assert_eq!(internal_order_id.as_str(), id);
    fake.account(|a| {
        assert_eq!(a.placements.len(), count, "{a:?}");
        assert!(a.open && !a.hidden, "{a:?}");
        assert_eq!(venue_order_id.as_str(), a.placements.last().unwrap().0);
    });
}

pub(crate) fn missed_fill<F: Fixture>() {
    let (fake, mut venue) = F::connect();
    let expected = F::buy("first");
    venue.submit(expected.clone()).unwrap();
    accepted(&fake, next(&mut venue), "first", 1);
    fake.account(|a| a.hidden = true);
    let fill = when_ready(&mut venue, |v| v.submit(F::buy("pending")).unwrap());
    assert!(
        matches!(&fill, OrderEvent::Filled {
        internal_order_id, side: Side::Buy, quantity, price, left_book: true, ..
    } if internal_order_id.as_str() == "first" && *quantity == expected.quantity && *price == expected.price),
        "{fill:?}"
    );
    venue.submit(F::buy("blocked")).unwrap();
    let refusal = next(&mut venue);
    assert!(
        matches!(&refusal, OrderEvent::Rejected {
        internal_order_id, reason: RejectReason::Reconnecting(_), ..
    } if internal_order_id.as_str() == "blocked"),
        "{refusal:?}"
    );
    fake.account(|a| {
        assert!(a.empty_reads > 0);
        assert_eq!(a.placements.len(), 2);
        a.hidden = false;
    });
    let acceptance = next(&mut venue);
    fake.account(|a| {
        crate::recovery::replay::missed_fill(a, &fill, &refusal, &acceptance, F::REARM)
    });
    accepted(&fake, acceptance, "pending", 2);
    // Force another history replay and prove the worker resumed.
    cancel(&fake, &mut venue, "pending", CancelFault::After);
    shutdown(venue);
    fake.account(|a| assert!(!a.open && a.placements.len() == 2, "{a:?}"));
}

fn cancel_request<F: Fixture>(id: &str, venue_id: String) -> CancelOrderRequest {
    let buy = F::buy(id);
    CancelOrderRequest {
        timestamp: 0,
        internal_order_id: buy.internal_order_id,
        actor_id: buy.actor_id,
        instrument: buy.instrument,
        venue_order_id: Some(venue_id.into()),
        side: buy.side,
    }
}

fn cancel<F: Fixture>(fake: &F, venue: &mut WorkerVenue, id: &str, fault: CancelFault) {
    let (venue_id, count) = fake.account(|a| {
        a.cancel_fault = Some(fault);
        (a.placements.last().unwrap().0.clone(), a.cancels.len())
    });
    let request = cancel_request::<F>(id, venue_id);
    let event = when_ready(venue, |v| v.cancel(request.clone()).unwrap());
    assert_eq!(event.internal_order_id().as_str(), id);
    match (fault, &event) {
        (CancelFault::Before, OrderEvent::CancelRejected { reason, .. }) => {
            // The worker retry bypasses OrderManager. These reasons would
            // leave the strategy waiting for a fill instead of able to retry.
            assert!(
                !matches!(
                    reason,
                    RejectReason::OrderAlreadyFilled | RejectReason::ModifyFillPending
                ),
                "still-open order {id} would enter PendingFill: {reason:?}"
            );
        }
        (CancelFault::After, OrderEvent::CancelAccepted { .. }) => {}
        _ => panic!("{fault:?}: {event:?}"),
    }
    let (wire, expected) = fake.account(|a| {
        assert_eq!(a.cancels.len(), count + 1, "{a:?}");
        assert_eq!(a.open, fault == CancelFault::Before);
        crate::recovery::replay::cancel(a, id, &event, F::REARM);
        a.cancels[count].clone()
    });
    assert_eq!(wire, expected, "wrong cancel target for {id} ({fault:?})");
}

pub(crate) fn delayed_history<F: Fixture>() {
    let (fake, mut venue) = F::connect();
    venue.submit(F::buy("resting")).unwrap();
    accepted(&fake, next(&mut venue), "resting", 1);
    let request = fake.account(|a| {
        a.withhold_history = true;
        a.cancel_fault = Some(CancelFault::After);
        cancel_request::<F>("resting", a.placements[0].0.clone())
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    venue.cancel(request.clone()).unwrap();
    while fake.account(|a| a.hidden_history_reads) < 2 {
        venue.check_health().unwrap();
        assert!(
            Instant::now() < deadline,
            "did not retry the missing terminal report"
        );
        for event in venue.poll() {
            // Acceptance can precede the final position check. Only a local
            // refusal allows us to retry sending this command.
            assert!(
                matches!(
                    event,
                    OrderEvent::CancelRejected {
                        reason: RejectReason::Reconnecting(_),
                        ..
                    }
                ),
                "absence settled a cancel: {event:?}"
            );
            venue.cancel(request.clone()).unwrap();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(venue.poll().is_empty());
    fake.account(|a| a.withhold_history = false);
    assert!(matches!(
        next(&mut venue),
        OrderEvent::CancelAccepted { .. }
    ));
    shutdown(venue);
}

pub(crate) fn lost_cancel<F: Fixture>() {
    let (fake, mut venue) = F::connect();
    venue.submit(F::buy("resting")).unwrap();
    accepted(&fake, next(&mut venue), "resting", 1);
    cancel(&fake, &mut venue, "resting", CancelFault::Before);
    cancel(&fake, &mut venue, "resting", CancelFault::After);
    shutdown(venue);
    fake.account(|a| {
        assert_eq!(a.placements.len(), 1);
        assert_eq!(a.cancels.len(), 2);
        assert_eq!(a.cancels[0], a.cancels[1]);
    });
}

fn shutdown(venue: WorkerVenue) {
    // Join before draining so a late duplicate cannot escape the assertions.
    let mut venue = venue.with_verified_shutdown();
    venue.verify_shutdown().unwrap();
    let extra = venue.poll();
    // A worker may report the one order its final sweep canceled.
    assert!(
        matches!(extra.as_slice(), [] | [OrderEvent::Expired { .. }]),
        "unexpected events: {extra:?}"
    );
}

pub(crate) fn failed_read<F: Fixture>() {
    let (fake, mut venue) = F::connect();
    fake.account(|a| a.fail_next_read = true);
    venue.submit(F::buy("retry")).unwrap();
    accepted(&fake, next(&mut venue), "retry", 1);
    shutdown(venue);
    fake.account(|a| {
        assert!(!a.fail_next_read && !a.open, "{a:?}");
        assert_eq!(a.placements.len(), 1);
    });
}

pub(crate) fn late_ack<F: Fixture>() {
    let (fake, mut venue) = F::connect();
    venue.submit(F::buy("old")).unwrap();
    accepted(&fake, next(&mut venue), "old", 1);
    cancel(&fake, &mut venue, "old", CancelFault::After);
    let event = when_ready(&mut venue, |v| v.submit(F::buy("current")).unwrap());
    accepted(&fake, event, "current", 2);

    // Send the stale acknowledgment and a real expiry on the same stream.
    // Observing the expiry proves the worker read past the stale message.
    let [old, current] = fake.account(|a| {
        a.open = false;
        [a.placements[0].clone(), a.placements[1].clone()]
    });
    fake.order_update(&old.0, &old.1, false);
    fake.order_update(&current.0, &current.1, true);
    let event = next(&mut venue);
    assert!(
        matches!(&event, OrderEvent::Expired { internal_order_id, .. }
        if internal_order_id.as_str() == "current"),
        "{event:?}"
    );
    shutdown(venue);
    fake.account(|a| assert_eq!(a.cancels.len(), 1, "{a:?}"));
}

pub(crate) fn shutdown_during_recovery<F: Fixture>() {
    let (fake, mut venue) = F::connect();
    venue.submit(F::buy("resting")).unwrap();
    accepted(&fake, next(&mut venue), "resting", 1);
    // Acceptance can precede the final position check and re-arm. A cancel
    // for an unknown order is answered locally. Wait for OrderNotLive so
    // the disconnect starts a new recovery instead of interrupting the first.
    assert_eq!(venue.poll_action_lifecycle_timestamps().len(), 1);
    let probe = cancel_request::<F>("probe", "unknown".into());
    let event = when_ready(&mut venue, |v| {
        v.cancel(probe.clone()).unwrap();
        assert_eq!(
            crate::worker::wait_for_timings(v, 1),
            [("probe".to_owned(), false)]
        );
    });
    assert!(
        matches!(
            &event,
            OrderEvent::CancelRejected {
                reason: RejectReason::OrderNotLive(_),
                ..
            }
        ),
        "{event:?}"
    );
    let venue_id = fake.account(|a| {
        a.fail_reads_until_cancel = true;
        a.placements[0].0.clone()
    });
    fake.disconnect();
    let deadline = Instant::now() + Duration::from_secs(5);
    while fake.account(|a| a.failed_reads) < 2 {
        venue.check_health().unwrap();
        assert!(Instant::now() < deadline, "no second recovery read");
        std::thread::sleep(Duration::from_millis(5));
    }

    // A local refusal must have its own timing record with no send timestamps.
    venue
        .cancel(cancel_request::<F>("resting", venue_id))
        .unwrap();
    let event = next(&mut venue);
    assert!(
        matches!(&event, OrderEvent::CancelRejected {
        internal_order_id, reason: RejectReason::Reconnecting(_), ..
    } if internal_order_id.as_str() == "resting"),
        "{event:?}"
    );
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("resting".to_owned(), false)]
    );
    fake.account(|a| assert!(a.open && a.cancels.is_empty(), "{a:?}"));
    shutdown(venue);
    fake.account(|a| assert!(!a.open && a.placements.len() == 1, "{a:?}"));
}

/// Run several order lifetimes on one session. A lost cancel before commit
/// keeps the same order live, while a loss after commit requires a new ID.
/// Shrinking the sequence preserves those preconditions.
pub(crate) fn cancel_sequence<F: Fixture>(committed: &[bool]) {
    let (fake, mut venue) = F::connect();
    let mut placements = 0;
    let mut resting = None;
    for &applied in committed {
        let id = resting.get_or_insert_with(|| {
            placements += 1;
            let id = format!("order-{placements}");
            let event = when_ready(&mut venue, |v| v.submit(F::buy(&id)).unwrap());
            accepted(&fake, event, &id, placements);
            id
        });
        let fault = if applied {
            CancelFault::After
        } else {
            CancelFault::Before
        };
        cancel(&fake, &mut venue, id, fault);
        if applied {
            resting = None;
        }
    }
    shutdown(venue);
    fake.account(|a| {
        assert_eq!(a.placements.len(), placements, "{a:?}");
        assert!(!a.open, "shutdown left an order resting: {a:?}");
    });
}

macro_rules! recovery_suite {
    ($fake:ty, preserve_resting) => {
        proptest::proptest! {
            // Each case boots real HTTP and WebSocket servers and a live worker.
            #![proptest_config(proptest::test_runner::Config::with_cases(8))]
            #[test]
            fn recovery_conformance_cancel_sequence(
                committed in proptest::collection::vec(proptest::bool::ANY, 1..=6)
            ) {
                crate::recovery_conformance::cancel_sequence::<$fake>(&committed);
            }
        }
        #[test]
        fn recovery_conformance_shutdown_during_recovery() {
            crate::recovery_conformance::shutdown_during_recovery::<$fake>();
        }
        #[test]
        fn recovery_conformance_late_ack_after_cancel() {
            crate::recovery_conformance::late_ack::<$fake>();
        }
        #[test]
        fn recovery_conformance_failed_read_then_shutdown() {
            crate::recovery_conformance::failed_read::<$fake>();
        }
        #[test]
        fn recovery_conformance_missed_fill_during_uncertain_submit() {
            crate::recovery_conformance::missed_fill::<$fake>();
        }
        #[test]
        fn recovery_conformance_lost_cancel_waits_for_terminal_history() {
            crate::recovery_conformance::delayed_history::<$fake>();
        }
        #[test]
        fn recovery_conformance_lost_cancel_before_and_after_commit() {
            crate::recovery_conformance::lost_cancel::<$fake>();
        }
    };
}
pub(crate) use recovery_suite;
