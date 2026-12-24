//! Pipelined modifies share a wire cloid. Each reply still belongs to
//! one local order, even if its modify ran before an earlier request.

use super::replies::StatusView;
use super::{
    Batch, CancelState, Cloid, HyperliquidOrders, MAX_BATCH_SIZE, MAX_POSTS_IN_FLIGHT,
    MODIFY_PLACEMENT_FAILED, MODIFY_TARGET_GONE, Post, cloid_text,
};
use crate::hyperliquid::wire::Wire;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{OrderType, TimeInForce, Timestamp};
use monte_execution::{ExecutionError, OrderEvent, RejectReason, ReplaceOrderRequest};

/// One explicit cancel covers every version of the wire cloid. Its
/// original local order can disappear before the reply arrives.
#[derive(Default)]
pub(super) enum GroupCancel {
    #[default]
    None,
    Queued,
    /// In flight or successful, awaiting the terminal update.
    Sent,
    /// The original target ended before the refusal. Wait for the survivor.
    Refused(RejectReason),
}

#[derive(Default)]
pub(super) struct ModifyGroup {
    /// Local keys still awaiting a reply, a terminal update or a final fill.
    pub(super) members: Vec<Cloid>,
    /// Updates that arrived before the post reply bound the venue oid.
    pub(super) waiting: Vec<serde_json::Value>,
    /// An explicit cancel applies to whichever version survives.
    pub(super) cancel: GroupCancel,
    /// Failed placements can have a history row even though their post
    /// errors gave us no oid to retire. Track their price and size.
    pub(super) rejected_without_oid: std::collections::HashSet<(String, u64)>,
    /// Recently ended oids that can reappear in historicalOrders.
    pub(super) retired: std::collections::VecDeque<u64>,
}

impl ModifyGroup {
    pub(super) fn retire_oid(&mut self, oid: u64) {
        // The venue returns at most 2,000 historical orders.
        if self.retired.len() == super::HISTORY_LIMIT {
            self.retired.pop_front();
        }
        self.retired.push_back(oid);
    }
}

impl HyperliquidOrders {
    /// Queue a modify that cancels `request.cancel`'s order and rests
    /// `request.submit` under the same cloid, or say why it cannot be sent.
    ///
    /// The parent's placement or modify must already have been posted
    /// (`placement_sent`): chaining onto an unsent order still sitting in
    /// `queued_places` or `queued_modifies` (for example while `in_flight` is
    /// full) would build an unbounded unsent queue.
    pub(crate) fn replace(
        &mut self,
        request: &ReplaceOrderRequest,
        now: Timestamp,
    ) -> Result<(), RejectReason> {
        let Some(&parent) = self.cloids.get(&request.cancel.internal_order_id) else {
            return Err(RejectReason::OrderNotLive(format!(
                "Hyperliquid order {} is not open",
                request.cancel.internal_order_id
            )));
        };
        let old = &self.orders[&parent];
        if old.tif == "Ioc" || old.cancel != CancelState::None || old.ending.is_some() {
            return Err(RejectReason::OrderNotLive(format!(
                "Hyperliquid order {} is leaving the book",
                old.core.id
            )));
        }
        if !old.placement_sent {
            return Err(RejectReason::OrderNotLive(format!(
                "Hyperliquid order {} has not been sent yet",
                old.core.id
            )));
        }
        if !matches!(
            (request.submit.order_type, request.submit.time_in_force),
            (OrderType::Limit, TimeInForce::Gtc)
        ) {
            return Err(RejectReason::InvalidOrder(
                "a Hyperliquid modify rests a limit order".to_owned(),
            ));
        }
        let wire = old.wire_cloid;
        let child = self.open_order(&request.submit, now)?;
        let group = self.groups.entry(wire).or_insert_with(|| ModifyGroup {
            members: vec![parent],
            ..Default::default()
        });
        let predecessors = group
            .members
            .iter()
            .copied()
            .filter(|key| *key == wire || self.orders[key].core.venue().is_some())
            .collect();
        group.members.push(child);
        let new = self.orders.get_mut(&child).unwrap();
        new.wire_cloid = wire;
        new.predecessors = predecessors;
        let old = self.orders.get_mut(&parent).unwrap();
        old.cancel = CancelState::Sent;
        old.replacing = true;
        self.queued_modifies.push((parent, child));
        Ok(())
    }

    /// Sign queued modifies into `batchModify` posts of at most
    /// [`MAX_BATCH_SIZE`] entries each, stopping once [`MAX_POSTS_IN_FLIGHT`]
    /// are outstanding and leaving any remainder queued.
    pub(super) fn modify_posts(
        &mut self,
        now: Timestamp,
        posts: &mut Vec<Post>,
    ) -> Result<(), String> {
        let mut modifies: Vec<(Cloid, Cloid)> = std::mem::take(&mut self.queued_modifies)
            .into_iter()
            .filter(|(_, child)| self.orders.contains_key(child))
            .collect();
        while !modifies.is_empty() && self.in_flight.len() < MAX_POSTS_IN_FLIGHT {
            let take = modifies.len().min(MAX_BATCH_SIZE);
            let chunk: Vec<(Cloid, Cloid)> = modifies.drain(..take).collect();
            let entries = chunk
                .iter()
                .map(|(_, child)| {
                    Wire::Map(vec![
                        ("oid", Wire::Str(cloid_text(self.orders[child].wire_cloid))),
                        ("order", self.order_wire(*child)),
                    ])
                })
                .collect();
            let action = Wire::Map(vec![
                ("type", Wire::StaticStr("batchModify")),
                ("modifies", Wire::Array(entries)),
            ]);
            for (parent, _) in &chunk {
                if let Some(order) = self.orders.get_mut(parent) {
                    order.cancel_early = order.placing;
                }
            }
            posts.push(self.post(action, Some(Batch::Modify(chunk)), now)?);
        }
        self.queued_modifies = modifies;
        Ok(())
    }

    /// One modify's status. Accepted, it answers the new order as a placement
    /// would, and the old order's update ends it as cancelled. Refused:
    ///
    /// - after the venue cancelled the old order (`Error placing new order
    ///   during modify`), only the new order is rejected;
    /// - because the venue holds no such old order: if its placement is still
    ///   unacknowledged, the modify may have overtaken it, so the modify rolls
    ///   back and the old order rests; if it was already acknowledged (or
    ///   ended), it filled or cancelled on the venue and its update is in
    ///   flight, so only the new order is rejected while the old order stays
    ///   pending cancel;
    /// - for anything else, such as a rate limit, the modify rolls back.
    pub(super) fn on_modify_status(
        &mut self,
        parent: Cloid,
        child: Cloid,
        status: StatusView<'_>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(new) = self.orders.get_mut(&child) else {
            return Ok(());
        };
        let wire = new.wire_cloid;
        let superseded = new.replacing;
        let predecessors = std::mem::take(&mut new.predecessors);
        let StatusView::Error(reason) = status else {
            // A successful modify necessarily displaced any order that
            // was already acknowledged before it went out.
            for key in predecessors {
                if let Some(order) = self.orders.get_mut(&key) {
                    order.replacing = false;
                }
            }
            return self.on_place_status(child, status, now, events);
        };
        let placement = reason.strip_prefix(MODIFY_PLACEMENT_FAILED);
        let gone = reason.contains(MODIFY_TARGET_GONE);
        // Only the initial placement creates the wire cloid. An unanswered
        // modify cannot explain a missing target on an established quote.
        let early = parent == wire
            && self
                .orders
                .get(&parent)
                .is_some_and(|o| o.placing || o.cancel_early);
        if placement.is_some() || (gone && !early) {
            // No order remains under the wire cloid. Its terminal update
            // can still be in transit.
            for key in &self.groups[&wire].members {
                self.orders.get_mut(key).unwrap().replacing = false;
            }
        } else if !superseded && self.groups[&wire].members.len() == 2 {
            // Only the last requested version can roll back directly. If a
            // newer version already came and went, let reconcile_modifies
            // recheck the surviving quote after removing this child.
            self.restore(parent, RejectReason::BatchRolledBack, now, events);
        }
        if let Some(placement) = placement {
            // Only an attempted placement can produce a rejected history
            // row. A rate-limited post leaves a later retry distinguishable.
            let order = &self.orders[&child];
            let group = self.groups.get_mut(&wire).unwrap();
            if order.oid.is_none() && group.rejected_without_oid.len() < super::HISTORY_LIMIT {
                group
                    .rejected_without_oid
                    .insert((order.price.clone(), order.core.quantity));
            }
            return self.reject(child, placement, Stamp::Local(now), events);
        }
        if gone {
            self.reject_with(child, RejectReason::ReplacedOrderGone, now, events)
        } else {
            self.reject(child, &reason, Stamp::Local(now), events)
        }
    }

    /// The venue refused the placement for `reason`, given directly.
    fn reject_with(
        &mut self,
        cloid: Cloid,
        reason: RejectReason,
        timestamp: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if !self.orders.contains_key(&cloid) {
            return Ok(());
        }
        let order = self.remove(cloid);
        events.push(VenueEvent::local(OrderEvent::Rejected {
            timestamp,
            internal_order_id: order.core.id,
            reason,
            transaction_hash: None,
        }));
        Ok(())
    }

    fn restore(
        &mut self,
        key: Cloid,
        reason: RejectReason,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(&key) else {
            return;
        };
        if !order.replacing || order.ending.is_some() {
            return;
        }
        let group = self.groups.get_mut(&order.wire_cloid).unwrap();
        order.cancel_early = false;
        let reason = match &group.cancel {
            // Keep the survivor pending until the shared cancel resolves.
            GroupCancel::Queued | GroupCancel::Sent => return,
            GroupCancel::Refused(reason) => reason.clone(),
            GroupCancel::None => reason,
        };
        group.cancel = GroupCancel::None;
        order.replacing = false;
        order.cancel = CancelState::None;
        events.push(VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: order.core.id.clone(),
            reason,
            transaction_hash: None,
        }));
    }

    /// A later request may leave the book first. Only restore a pending
    /// cancel when every other incarnation has ended or been refused.
    pub(super) fn reconcile_modifies(
        &mut self,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        while let Some(wire) = self.changed_groups.pop_first() {
            let Some(group) = self.groups.get_mut(&wire) else {
                continue;
            };
            for update in std::mem::take(&mut group.waiting) {
                self.on_order_update(&update, now, events)?;
            }
            let Some(group) = self.groups.get(&wire) else {
                continue;
            };
            // Retain canceled versions for late fills, but they cannot
            // survive. A full fill consumes the entire shared cloid.
            let mut possible = group.members.iter().copied().filter(|key| {
                let order = &self.orders[key].core;
                order
                    .fills
                    .total()
                    .is_none_or(|total| total == order.quantity)
            });
            if let Some(key) = possible.next()
                && possible.next().is_none()
                && self.orders[&key].core.venue().is_some()
            {
                self.restore(key, RejectReason::ModifyOvertaken, now, events);
            }
        }
        Ok(())
    }
}
