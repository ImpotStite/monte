//! Shadow conversion for KURU2 Relay recovery. The existing receipt decoder,
//! lost-intent resolver and shutdown sweep remain authoritative. A missing
//! occupant never proves that a signed intent failed or that a cancel landed.

use super::*;
use crate::kuru::KuruOrderEvent as Event;
use crate::kuru::v2::{Kuru2Context, ReconcileObservation, slots::MAX_SLOTS};
use crate::units::to_raw;
use monte_execution::RejectReason;

/// The adapter must supply the finalized block it pinned the account read to.
/// A block number from Multicall3 alone does not establish finality.
pub(super) struct Read<'a> {
    finalized_block: u64,
    finalized_seconds: u64,
    // Latest signed deadline for unresolved Relay intents, including all
    // signing keys on shutdown. This is chain time, not the reducer clock.
    deadline_seconds: Option<u64>,
    // Highest block contributing receipt or passive fill evidence.
    evidence_block: u64,
    // Only the lost-intent resolver can attest non-execution. A transport
    // error classified as NotSent alone is insufficient.
    never_ran: BTreeSet<Id>,
    account: &'a ReconcileObservation,
    context: &'a Kuru2Context,
    target_base: f64,
    size_decimals: u32,
    // All attributed events through this block, including passive fills.
    events: &'a [Event],
    history_complete: bool,
    sweep_verified: bool,
}

impl Read<'_> {
    fn units(&self, value: f64) -> Result<u64, &'static str> {
        to_raw(value, self.size_decimals)
            .ok()
            .and_then(|raw| raw.try_into().ok())
            .ok_or("inexact KURU2 size")
    }

    pub(super) fn snapshot(
        &self,
        manager: &RecoveryManager,
    ) -> Result<Option<Snapshot>, &'static str> {
        if self.finalized_block != self.account.block_number
            || self.finalized_block < self.evidence_block
            || self
                .deadline_seconds
                .is_some_and(|deadline| self.finalized_seconds <= deadline)
            || (manager.shutdown && (!self.sweep_verified || self.deadline_seconds.is_none()))
            || !self.history_complete
        {
            return Ok(None);
        }
        let local = self.context.slot_snapshot();
        let mut chain = [None; MAX_SLOTS as usize];
        let mut resting = BTreeSet::new();
        for entry in &self.account.occupied {
            let slot = chain
                .get_mut(usize::from(entry.slot))
                .ok_or("invalid KURU2 slot")?;
            if entry.order_id == 0
                || slot.replace(entry.order_id).is_some()
                || !resting.insert(VenueOrderId::from(entry.order_id.to_string()))
            {
                return Err("invalid KURU2 slot occupancy");
            }
        }
        if local
            .iter()
            .zip(chain)
            .any(|(slot, chain)| slot.in_flight != 0 || slot.order_id != chain)
        {
            return Ok(None);
        }

        let mut snapshot = Snapshot {
            history_complete: true,
            position: Some(
                i128::from(self.units(self.account.base_balance)?)
                    - i128::from(self.units(self.target_base)?),
            ),
            book_empty: Some(resting.is_empty()),
            ..Snapshot::default()
        };
        let mut accepted = BTreeMap::new();
        let mut totals = BTreeMap::new();
        for order in manager.ledger.orders.values() {
            if let Some(venue) = order.venue() {
                accepted.insert(order.id.clone(), venue.clone());
            }
            totals.insert(order.id.clone(), order.fills.executed());
        }
        let mut seen = manager.ledger.seen.clone();
        let mut closed = BTreeSet::new();
        for event in self.events {
            let id = event.internal_order_id();
            match event {
                Event::Accepted { venue_order_id, .. } => {
                    if accepted
                        .insert(id.clone(), venue_order_id.clone())
                        .is_some_and(|old| old != *venue_order_id)
                    {
                        return Err("conflicting KURU2 acceptance");
                    }
                }
                Event::Filled {
                    fill_id,
                    quantity,
                    side,
                    left_book,
                    ..
                } => {
                    let quantity = self.units(*quantity)?;
                    let prior = seen.get(fill_id);
                    if prior.is_some_and(|old| old.order != *id || old.quantity != quantity) {
                        return Err("conflicting KURU2 trade");
                    }
                    let Some(order) = manager.ledger.orders.get(id) else {
                        if prior.is_some() {
                            continue; // Historical replay outside the episode.
                        }
                        return Err("unattributed KURU2 fill");
                    };
                    if order.side != *side {
                        return Err("wrong KURU2 fill side");
                    }
                    let total = totals.get_mut(id).unwrap();
                    if prior.is_none() {
                        *total = total.checked_add(quantity).ok_or("KURU2 fill overflow")?;
                    }
                    if *left_book && *total != order.quantity {
                        return Err("KURU2 terminal fill disagrees with raw order size");
                    }
                    if prior.is_some() {
                        continue;
                    }
                    let fill = Fill {
                        order: id.clone(),
                        venue: accepted
                            .get(id)
                            .ok_or("missing KURU2 fill attribution")?
                            .clone(),
                        trade: fill_id.clone(),
                        quantity,
                    };
                    seen.insert(fill_id.clone(), fill.clone());
                    snapshot.fills.push(fill);
                }
                Event::Rejected { reason, .. } => {
                    // An ambiguous Relay error must go through lost_intent first.
                    match reason {
                        RejectReason::NotSent(_)
                            if self.deadline_seconds.is_some() && self.never_ran.contains(id) => {}
                        RejectReason::Reverted(_) | RejectReason::PostOnlyWouldCross(_) => {}
                        _ => continue,
                    }
                    snapshot.orders.push((id.clone(), Status::Rejected));
                }
                Event::Expired { .. } | Event::CancelAccepted { .. } => {
                    closed.insert(id.clone());
                }
                // A rolled-back cancel leaves its parent live. Require the
                // slot read to confirm this instead of trusting the error.
                Event::CancelRejected { .. } => {}
            }
        }
        for (id, venue) in accepted {
            if snapshot.orders.iter().any(|(other, _)| other == &id) {
                return Err("rejected KURU2 order also accepted");
            }
            let open = resting.remove(&venue);
            if closed.contains(&id) {
                if open {
                    return Ok(None);
                }
                if let Some(total) = totals.get(&id) {
                    snapshot
                        .orders
                        .push((id, Status::Closed(venue, Some(*total))));
                }
            } else if open {
                snapshot.orders.push((id, Status::Open(venue)));
            }
        }
        if !resting.is_empty() {
            return Err("unmanaged KURU2 slot");
        }
        Ok(Some(snapshot))
    }
}

impl RecoveryManager {
    fn kuru2_read(&mut self, now: Timestamp, token: u64, read: &Read<'_>) -> Vec<Action> {
        if token != self.sequence || self.done {
            return self.apply(now, Input::Tick);
        }
        self.apply(now, Input::Reply(token, Reply::Kuru2(read.snapshot(self))))
    }
}

use super::tests::{buy, connected};
use crate::kuru::v2::{Kuru2Gas, OccupiedSlot, slots::SlotBook};

fn observation(occupied: Vec<OccupiedSlot>) -> ReconcileObservation {
    ReconcileObservation {
        block_number: 20,
        base_balance: 100.0,
        occupied,
    }
}

fn read<'a>(
    context: &'a Kuru2Context,
    account: &'a ReconcileObservation,
    events: &'a [Event],
) -> Read<'a> {
    Read {
        finalized_block: 20,
        finalized_seconds: 101,
        deadline_seconds: Some(100),
        evidence_block: 19,
        never_ran: BTreeSet::new(),
        account,
        context,
        target_base: 100.0,
        size_decimals: 0,
        events,
        history_complete: true,
        sweep_verified: false,
    }
}

fn context(book: SlotBook) -> Kuru2Context {
    Kuru2Context::new(7, "market", 1, 1, Kuru2Gas::default(), book)
}

// Exercise actual decoded receipt events from the KURU2 protocol tests.
pub(crate) fn check_lost_intent(ctx: &Kuru2Context, events: &[Event], ran: bool) {
    let mut m = connected(Policy::Kuru2, vec![buy("lost")]);
    let occupied = if ran {
        vec![OccupiedSlot {
            slot: 0,
            order_id: 300,
        }]
    } else {
        vec![]
    };
    let account = observation(occupied);
    let mut evidence = read(ctx, &account, events);
    let expected = if ran {
        Action::Accepted("lost".into(), "300".into())
    } else {
        evidence.never_ran.insert("lost".into());
        Action::Rejected("lost".into())
    };
    assert_eq!(
        m.kuru2_read(2, 2, &evidence),
        [expected, Action::Request(3, Step::Drain)]
    );
}

pub(crate) fn check_partial_ioc(ctx: &Kuru2Context, events: &[Event]) {
    let mut order = buy("take");
    order.quantity = 2000;
    order.ioc = true;
    let mut manager = connected(Policy::Kuru2, vec![order]);
    let mut account = observation(vec![]);
    account.base_balance += 1000.0;
    let evidence = read(ctx, &account, events);
    let actions = manager.kuru2_read(2, 2, &evidence);
    assert!(
        matches!(actions.as_slice(), [
        Action::Accepted(_, _), Action::Filled(a), Action::Filled(b),
        Action::Expired(_), Action::Request(_, Step::Drain)
    ] if a.quantity == 600 && b.quantity == 400),
        "{actions:?}"
    );
    assert_eq!(manager.ledger.position, 1000);
    assert_eq!(
        manager.apply(3, Input::Reply(3, Reply::Drained)),
        [Action::Resume]
    );
}

pub(crate) fn check_batch(ctx: &Kuru2Context, events: &[Event], rolled_back: bool) {
    let mut parent = buy("cancel");
    parent.state = OrderState::Accepted("100".into());
    parent.cancel_pending = true;
    let (children, occupant) = if rolled_back {
        (["replaces", "new"], 100)
    } else {
        (["rests", "crosses"], 300)
    };
    let mut orders = vec![parent];
    orders.extend(children.map(buy));
    let mut manager = connected(Policy::Kuru2, orders);
    let account = observation(vec![OccupiedSlot {
        slot: 0,
        order_id: occupant,
    }]);
    let actions = manager.kuru2_read(2, 2, &read(ctx, &account, events));
    assert_eq!(
        actions.last(),
        Some(&Action::Request(3, Step::Drain)),
        "{actions:?}"
    );
    assert_eq!(
        manager
            .ledger
            .orders
            .values()
            .filter(|o| o.active())
            .count(),
        1
    );
    if rolled_back {
        assert_eq!(
            manager.apply(3, Input::Reply(3, Reply::Drained)),
            [
                Action::Cancel("cancel".into(), CancelOutcome::Retryable),
                Action::Resume
            ]
        );
        assert!(manager.ledger.orders[&Id::from("cancel")].active());
        assert!(
            children
                .iter()
                .all(|id| actions.contains(&Action::Rejected((*id).into())))
        );
    } else {
        assert!(actions.contains(&Action::Cancel("cancel".into(), CancelOutcome::Accepted)));
        assert!(actions.contains(&Action::Accepted("rests".into(), "300".into())));
        assert!(actions.contains(&Action::Rejected("crosses".into())));
    }
}

#[test]
fn recovery_waits_for_pinned_finality_and_never_infers_rejection_from_empty_slots() {
    let mut m = connected(Policy::Kuru2, vec![buy("a")]);
    let ctx = context(SlotBook::default());
    let account = observation(vec![]);
    let events = [Event::Rejected {
        timestamp: 1,
        internal_order_id: "a".into(),
        reason: RejectReason::NotSent("intent never ran".into()),
        transaction_hash: None,
    }];
    let mut evidence = read(&ctx, &account, &events);
    evidence.finalized_seconds = 100;
    assert_eq!(
        m.kuru2_read(2, 2, &evidence),
        [Action::Request(3, Step::Read)]
    );
    evidence.finalized_seconds = 101;
    evidence.finalized_block = 19;
    assert_eq!(
        m.kuru2_read(3, 3, &evidence),
        [Action::Request(4, Step::Read)]
    );
    evidence.finalized_block = 20;
    evidence.evidence_block = 21;
    assert_eq!(
        m.kuru2_read(4, 4, &evidence),
        [Action::Request(5, Step::Read)]
    );
    evidence.evidence_block = 20;
    evidence.events = &[];
    assert_eq!(
        m.kuru2_read(5, 5, &evidence),
        [Action::Request(6, Step::Read)]
    );
    evidence.events = &events;
    assert_eq!(
        m.kuru2_read(6, 6, &evidence),
        [Action::Request(7, Step::Read)]
    );
    evidence.never_ran.insert("a".into());
    assert_eq!(
        m.kuru2_read(7, 7, &evidence),
        [
            Action::Rejected("a".into()),
            Action::Request(8, Step::Drain)
        ]
    );
}

#[test]
fn recovery_blocks_on_pending_slot_legs_or_a_different_occupant() {
    let mut m = connected(Policy::Kuru2, vec![]);
    let mut book = SlotBook::default();
    let slot = book.reserve_for_place().unwrap();
    book.reserve_again(slot);
    book.settle(slot);
    let ctx = context(book);
    let account = observation(vec![]);
    assert_eq!(
        m.kuru2_read(2, 2, &read(&ctx, &account, &[])),
        [Action::Request(3, Step::Read)]
    );
    let ctx = context(SlotBook::with_occupants(&[(0, 42)]));
    let account = observation(vec![OccupiedSlot {
        slot: 0,
        order_id: 43,
    }]);
    assert_eq!(
        m.kuru2_read(3, 3, &read(&ctx, &account, &[])),
        [Action::Request(4, Step::Read)]
    );
    assert_eq!(
        m.apply(51, Input::Tick),
        [
            Action::StartKuru2Sweep,
            Action::Stop("recovery deadline exceeded")
        ]
    );
}

#[test]
fn recovery_shutdown_requires_sweep_confirmation_and_balance() {
    let mut m = connected(Policy::Kuru2, vec![]);
    assert_eq!(
        m.apply(2, Input::Shutdown),
        [Action::StartKuru2Sweep, Action::Request(3, Step::Read)]
    );
    let ctx = context(SlotBook::default());
    let account = observation(vec![]);
    let mut evidence = read(&ctx, &account, &[]);
    assert_eq!(
        m.kuru2_read(3, 3, &evidence),
        [Action::Request(4, Step::Read)]
    );
    evidence.sweep_verified = true;
    evidence.target_base = 99.0;
    assert_eq!(
        m.kuru2_read(4, 4, &evidence),
        [Action::Request(5, Step::Read)]
    );
    evidence.target_base = 100.0;
    assert_eq!(m.kuru2_read(5, 5, &evidence), [Action::ShutdownComplete]);
}

fn passive_fill(side: Side, left_book: bool) -> Event {
    Event::Filled {
        timestamp: 1,
        internal_order_id: "maker".into(),
        fill_id: crate::kuru::v2::fill_id(17),
        side,
        price: 1.0,
        quantity: 0.03,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book,
    }
}

#[test]
fn recovery_replays_passive_fills_once_across_balance_retries() {
    let ctx = context(SlotBook::with_occupants(&[(0, 42)]));
    let mut order = buy("maker");
    order.state = OrderState::Accepted("42".into());
    let mut m = connected(Policy::Kuru2, vec![order]);
    let fill = passive_fill(Side::Buy, false);
    let events = [fill.clone(), fill];
    let account = observation(vec![OccupiedSlot {
        slot: 0,
        order_id: 42,
    }]);
    let mut evidence = read(&ctx, &account, &events);
    evidence.size_decimals = 2;
    let first = m.kuru2_read(2, 2, &evidence);
    assert!(matches!(
        first.as_slice(),
        [Action::Filled(_), Action::Request(3, Step::Read)]
    ));
    let updated = ReconcileObservation {
        base_balance: 100.03,
        ..account.clone()
    };
    evidence.account = &updated;
    assert_eq!(
        m.kuru2_read(3, 3, &evidence),
        [Action::Request(4, Step::Drain)]
    );
    assert_eq!(m.ledger.position, 3);
}

#[test]
fn recovery_checks_side_and_terminal_evidence_on_replayed_trades() {
    let ctx = context(SlotBook::with_occupants(&[(0, 42)]));
    let account = observation(vec![OccupiedSlot {
        slot: 0,
        order_id: 42,
    }]);
    for conflicting in [
        passive_fill(Side::Sell, false),
        passive_fill(Side::Buy, true),
    ] {
        let mut order = buy("maker");
        order.state = OrderState::Accepted("42".into());
        let mut m = connected(Policy::Kuru2, vec![order]);
        let events = [passive_fill(Side::Buy, false), conflicting];
        let mut evidence = read(&ctx, &account, &events);
        evidence.size_decimals = 2;
        assert!(matches!(
            m.kuru2_read(2, 2, &evidence).last(),
            Some(Action::Stop(_))
        ));
        assert_eq!(m.ledger.position, 0);
    }
}
