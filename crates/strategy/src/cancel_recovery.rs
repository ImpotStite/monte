use monte_actors::OrderIntent;
use monte_core::InternalOrderId;
use monte_execution::{OrderEvent, OrderManager, OrderStatus, RejectReason};
use std::collections::BTreeSet;

/// Cancel orders left live by atomic cancel/replace rollbacks before requoting.
///
/// The old order of a failed modify is left alone: the strategy asked to move
/// it, not to remove it, so its actor decides again whether to keep it.
#[derive(Default)]
pub(crate) struct CancelRecovery {
    orders: BTreeSet<InternalOrderId>,
}

impl CancelRecovery {
    pub(crate) fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    pub fn record_event(&mut self, event: &OrderEvent, manager: &OrderManager) {
        if let OrderEvent::CancelRejected {
            internal_order_id,
            reason,
            ..
        } = event
            && *reason == RejectReason::BatchRolledBack
            && !has_replace_in_flight(manager, internal_order_id)
        {
            self.orders.insert(internal_order_id.clone());
        }
    }

    pub fn filter_intents(
        &mut self,
        intents: Vec<OrderIntent>,
        manager: &OrderManager,
    ) -> Vec<OrderIntent> {
        self.orders
            .retain(|id| manager.live_order(id).is_some_and(|order| order.is_open()));
        if self.orders.is_empty() {
            return intents;
        }
        let orders: Vec<_> = self
            .orders
            .iter()
            .filter_map(|id| manager.live_order(id))
            .collect();
        let mut result: Vec<_> = orders
            .iter()
            .filter(|order| {
                order.is_cancelable_with(manager.cancel_identifier_for(&order.instrument))
            })
            .map(|order| OrderIntent::CancelOrder {
                actor_id: order.actor_id.clone(),
                instrument: order.instrument.clone(),
                internal_order_id: order.internal_order_id.clone(),
            })
            .collect();
        result.extend(intents.into_iter().filter(|intent| {
            match intent {
                OrderIntent::SubmitLimit {
                    instrument, side, ..
                }
                | OrderIntent::ModifyLimit {
                    instrument, side, ..
                } => !orders
                    .iter()
                    .any(|order| order.instrument == *instrument && order.side == *side),
                _ => true,
            }
        }));
        result
    }
}

/// Whether this rolled-back cancel is the parent's leg of a modify still
/// waiting on the venue: a new order naming the parent was sent and has not
/// been accepted, rejected, or withdrawn. A terminal order can stay in the
/// order manager (live, a `Filled` one always does; others are pruned after
/// a while), so a modify that already failed must not keep the parent out of
/// recovery when a later standalone cancel of it rolls back too.
fn has_replace_in_flight(manager: &OrderManager, internal_order_id: &InternalOrderId) -> bool {
    manager.unordered_values().any(|order| {
        order.parent_internal_order_id.as_ref() == Some(internal_order_id)
            && matches!(
                order.status,
                OrderStatus::PendingSubmit | OrderStatus::PendingSubmitAndCancel
            )
    })
}
