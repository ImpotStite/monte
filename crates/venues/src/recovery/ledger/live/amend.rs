//! In-place replacements keep one exchange order and cumulative fill history.
//! During the round trip both strategy IDs block recovery. The exchange's
//! decision determines which ID owns subsequent executions.
use super::{Execution, Id, LiveLedger, LiveOrder, OrderState};
use crate::worker::{Stamp, VenueEvent};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};

#[derive(Debug)]
pub(crate) struct Amend {
    pub(crate) child_id: Id,
    pub(crate) cancel_requested: bool,
}

impl Amend {
    pub(crate) fn new(child_id: Id) -> Self {
        Self {
            child_id,
            cancel_requested: false,
        }
    }
}

// Some adapters retain both strategy records after a replacement. Move
// cumulative exchange evidence only when ownership has been established.
impl LiveOrder {
    /// Apply a trade on the order as it was before an amendment still in
    /// flight. It belongs to this order whatever the answer.
    pub(crate) fn execute_before_amend(
        &mut self,
        client: &str,
        fill: Execution,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let total = self.amend_total.take();
        let applied = self.execute(client, fill, events);
        self.amend_total = total;
        applied
    }

    pub(crate) fn supersede(
        &mut self,
        child: &mut Self,
        total: u64,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if self.ending()
            || self.complete()
            || self.order.fills.missing()
            || child.accepted()
            || child.complete()
            || child.ending()
            || child.executed() > 0
            || total <= self.executed()
            || total < self.reported()
            || child.side() != self.side()
        {
            return Err(ExecutionError::new(
                "amendment conflicts with order history",
            ));
        }
        let history = self.order.fills;
        self.cancel();
        self.report("", self.executed(), Some(at), None, events)?;
        child.order.quantity = total;
        child.order.fills = history;
        child.venue = self.venue.clone();
        Ok(())
    }
}

impl LiveLedger {
    pub(crate) fn sent_amend(&mut self, parent: &mut LiveOrder, amend: &Amend, total: u64) {
        parent.amend_total = Some(total);
        self.sent.insert(amend.child_id.clone());
    }

    pub(crate) fn accept_amend(
        &mut self,
        parent: &mut LiveOrder,
        amend: &Amend,
        client: &str,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let total = parent
            .amend_total
            .ok_or_else(|| ExecutionError::new("unsent amendment accepted"))?;
        if parent.queued() || total <= parent.executed() || total < parent.reported() {
            return Err(ExecutionError::new(
                "amendment conflicts with order history",
            ));
        }
        parent.amend_total = None;
        self.sent.remove(parent.id());
        events.push(at.event(OrderEvent::CancelAccepted {
            timestamp: at.timestamp(),
            internal_order_id: parent.id().clone(),
            transaction_hash: None,
        }));
        parent.order.id = amend.child_id.clone();
        parent.order.quantity = total;
        parent.order.cancel_pending = amend.cancel_requested;
        parent.order.state = OrderState::Uncertain;
        parent.accept(client, at, events);
        Ok(())
    }

    pub(crate) fn reject_amend(
        &mut self,
        parent: &mut LiveOrder,
        amend: Amend,
        reason: RejectReason,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) {
        if parent.amend_total.take().is_some() {
            self.sent.remove(&amend.child_id);
        }
        let gone = matches!(
            reason,
            RejectReason::OrderNotLive(_) | RejectReason::ReplacedOrderGone
        );
        if !gone {
            events.push(at.event(OrderEvent::CancelRejected {
                timestamp: at.timestamp(),
                internal_order_id: parent.id().clone(),
                reason: RejectReason::BatchRolledBack,
                transaction_hash: None,
            }));
        }
        events.push(at.event(OrderEvent::Rejected {
            timestamp: at.timestamp(),
            internal_order_id: amend.child_id,
            reason: if gone {
                RejectReason::ReplacedOrderGone
            } else {
                reason
            },
            transaction_hash: None,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::super::Completion;
    use super::*;
    use monte_core::Side;

    #[test]
    fn a_refused_amend_releases_only_the_child() {
        let mut ledger = LiveLedger::default();
        let mut order = LiveOrder::new(
            Id::from("parent"),
            Side::Buy,
            10,
            false,
            Completion::FullExecution,
        );
        ledger.sent(&mut order);
        let at = Stamp::Local(1);
        let mut events = vec![];
        order
            .report("client", 5, None, Some(at), &mut events)
            .unwrap();
        let amend = Amend::new(Id::from("child"));
        ledger.sent_amend(&mut order, &amend, 4);
        events.clear();
        assert!(
            ledger
                .accept_amend(&mut order, &amend, "client", at, &mut events)
                .is_err()
        );
        assert!(events.is_empty());
        assert_eq!(ledger.sent.len(), 2);
        assert_eq!(order.id().as_str(), "parent");
        ledger.reject_amend(
            &mut order,
            amend,
            RejectReason::BatchRolledBack,
            at,
            &mut events,
        );
        assert_eq!(ledger.sent.len(), 1);
        assert!(ledger.sent.contains(order.id()));
        assert_eq!(order.reported(), 5);
        assert_eq!(order.quantity(), 10);
    }
}
