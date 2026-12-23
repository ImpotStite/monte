//! Replay the preserve-resting fixtures offline. The fake account supplies
//! evidence. Worker events are used only on the comparison side.
use super::tests::{buy, connected, reply, snapshot};
use super::*;
use crate::recovery_conformance::Account;
use monte_execution::{OrderEvent, RejectReason};

// Keep observable actions in order, including any produced during the drain.
fn settle(m: &mut RecoveryManager, read: Snapshot, rearm: bool) -> Vec<Action> {
    let mut actions = reply(m, 5, Reply::Snapshot(read));
    if rearm {
        assert_eq!(actions.pop(), Some(Action::Request(m.sequence, Step::Arm)));
        actions.extend(reply(m, 6, Reply::Armed));
    }
    assert_eq!(
        actions.pop(),
        Some(Action::Request(m.sequence, Step::Drain))
    );
    actions.extend(reply(m, 7, Reply::Drained));
    assert_eq!(actions.pop(), Some(Action::Resume));
    actions
}

pub(crate) fn cancel(account: &Account, id: &str, event: &OrderEvent, rearm: bool) {
    let venue = VenueOrderId::from(account.placements.last().unwrap().0.clone());
    let mut order = buy(id);
    order.state = OrderState::Accepted(venue.clone());
    order.cancel_pending = true;
    let mut m = connected(Policy::Keep, vec![order]);
    m.config.rearm = rearm;
    // In these fixtures only an applied cancel can close the current order.
    let status = if account.open {
        Status::Open(venue)
    } else {
        Status::Closed(venue, Some(0))
    };
    let actions = settle(&mut m, snapshot(0, vec![(id, status)]), rearm);
    let outcome = match event {
        OrderEvent::CancelAccepted { .. } => CancelOutcome::Accepted,
        OrderEvent::CancelRejected {
            reason: RejectReason::OrderAlreadyFilled | RejectReason::ModifyFillPending,
            ..
        } => CancelOutcome::PendingFill,
        OrderEvent::CancelRejected { .. } => CancelOutcome::Retryable,
        _ => panic!("unexpected cancel event: {event:?}"),
    };
    assert_eq!(
        actions,
        [Action::Cancel(event.internal_order_id().clone(), outcome)]
    );
}

pub(crate) fn missed_fill(
    account: &Account,
    fill: &OrderEvent,
    refusal: &OrderEvent,
    acceptance: &OrderEvent,
    rearm: bool,
) {
    // One whole fixture order is ten model units. The harness separately
    // checks the wire quantity, price, side and terminal flag.
    let mut first = buy("first");
    let venue = VenueOrderId::from(account.placements[0].0.clone());
    first.state = OrderState::Accepted(venue.clone());
    let trade = Fill {
        order: first.id.clone(),
        venue,
        trade: "first-fill".into(),
        quantity: first.quantity,
    };
    let mut m = connected(Policy::Keep, vec![first, buy("pending")]);
    m.config.rearm = rearm;
    let mut hidden = snapshot(i128::from(trade.quantity), vec![]);
    hidden.fills.push(trade.clone());
    let mut actions = reply(&mut m, 2, Reply::Snapshot(hidden));
    assert_eq!(actions.pop(), Some(Action::Request(m.sequence, Step::Read)));
    actions.extend(m.apply(3, Input::Submit("blocked".into())));
    let current = Status::Open(account.placements[1].0.clone().into());
    let mut visible = snapshot(i128::from(trade.quantity), vec![("pending", current)]);
    visible.fills.push(trade.clone());
    actions.extend(settle(&mut m, visible, rearm));

    let OrderEvent::Accepted {
        internal_order_id,
        venue_order_id,
        ..
    } = acceptance
    else {
        panic!("unexpected acceptance: {acceptance:?}");
    };
    assert_eq!(
        actions,
        [
            Action::Filled(Fill {
                order: fill.internal_order_id().clone(),
                ..trade
            }),
            Action::RefuseSubmit(refusal.internal_order_id().clone()),
            Action::Accepted(internal_order_id.clone(), venue_order_id.clone()),
        ]
    );
}
