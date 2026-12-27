//! A batch of placements or modifies shares one action nonce. A successful
//! competing noop proves that batch never ran and never can. It says nothing
//! about the orders those modifies would have replaced.

use super::{Batch, Cloid, GroupPlan, HyperliquidOrders, cloid_text};
use monte_core::Timestamp;
use monte_execution::{OrderEvent, RejectReason};
use std::collections::HashSet;

impl HyperliquidOrders {
    pub(super) fn capture_lost_requests(&mut self) {
        for post in std::mem::take(&mut self.in_flight).into_values() {
            let keys = match post.batch {
                Batch::Place(keys) => keys,
                Batch::Modify(pairs) => pairs.into_iter().map(|(_, child)| child).collect(),
                Batch::Cancel(_) => continue,
            };
            if self.batch_unacknowledged(&keys) {
                self.pending_invalidations.push((post.nonce, keys));
            }
        }
    }

    // A terminal modify group keeps its fills parked until account confirmation.
    // Its REST-confirmed plan can explain those fills and observed IDs without
    // committing inventory or releasing any of the group's reservations.
    fn invalidation_blocked(&self, plan: Option<&GroupPlan>) -> bool {
        let unexplained_fill = !self.parked_fills.is_empty()
            && !plan.is_some_and(|group| group.covers_parked_fills(self));
        let unresolved_order = self.sweep_oids().any(|oid| {
            !self.recovery_book.observed(oid)
                || plan.and_then(|group| group.terminal(oid)).is_none()
        });
        unexplained_fill || unresolved_order || self.recovery_book.check_fills(plan).is_err()
    }

    fn batch_unacknowledged(&self, keys: &[Cloid]) -> bool {
        keys.iter().all(|key| {
            self.orders.get(key).is_some_and(|order| {
                order.placement_sent
                    && order.placing
                    && order.oid.is_none()
                    && order.core.venue().is_none()
                    && order.core.fills.executed() == 0
                    && !order.core.fills.missing()
                    && order.ending.is_none()
            })
        })
    }

    /// An update waiting for its `oid` to be bound may belong to any
    /// unanswered request under that wire cloid.
    fn updates_explained(&self, keys: &[Cloid], plan: Option<&GroupPlan>) -> bool {
        keys.iter()
            .filter_map(|key| self.groups.get(&self.orders.get(key)?.wire_cloid))
            .all(|group| {
                group.waiting.iter().all(|update| {
                    update["order"]["oid"].as_u64().is_some_and(|oid| {
                        group.retired.contains(&oid)
                            || plan.and_then(|p| p.terminal(oid)).is_some()
                    })
                })
            })
    }

    /// Requests sharing a wire cloid that a successful history read left
    /// unmatched. `orderStatus` cannot look these up: it returns only one of
    /// the orders under a cloid. Identified by local cloid, like the
    /// placements that `orderStatus` does not know.
    pub(crate) fn missing_from_history(&self, plan: &GroupPlan) -> HashSet<String> {
        self.pending_invalidations
            .iter()
            .flat_map(|(_, keys)| keys)
            .filter(|key| {
                self.orders
                    .get(key)
                    .is_some_and(|order| self.groups.contains_key(&order.wire_cloid))
                    && self.batch_unacknowledged(&[**key])
                    && !plan.covers(**key)
            })
            .map(|key| cloid_text(*key))
            .collect()
    }

    /// Attempt each batch at most once. A missing reply cannot authorize a
    /// retry that interprets "nonce already used" as proof of invalidation.
    pub(crate) fn take_invalidations(
        &mut self,
        unknown: &HashSet<String>,
        plan: Option<&GroupPlan>,
    ) -> Vec<(u64, Vec<Cloid>)> {
        if self.pending_invalidations.is_empty() || self.invalidation_blocked(plan) {
            return Vec::new();
        }
        let mut ready = Vec::new();
        for (nonce, keys) in std::mem::take(&mut self.pending_invalidations) {
            if !self.batch_unacknowledged(&keys) {
                continue;
            }
            if keys.iter().all(|key| unknown.contains(&cloid_text(*key)))
                && self.updates_explained(&keys, plan)
            {
                ready.push((nonce, keys));
            } else {
                self.pending_invalidations.push((nonce, keys));
            }
        }
        ready
    }

    pub(crate) fn noop_body(&mut self, nonce: u64) -> Result<String, String> {
        let mut body = String::new();
        self.signer.invalidate(nonce)?.write_payload_json(&mut body);
        Ok(body)
    }

    pub(crate) fn record_invalidation(&mut self, keys: Vec<Cloid>) {
        self.confirmed_invalidations.push(keys);
    }

    pub(crate) fn release_invalidations(
        &mut self,
        now: Timestamp,
        plan: Option<&GroupPlan>,
    ) -> Vec<OrderEvent> {
        if self.confirmed_invalidations.is_empty() || self.invalidation_blocked(plan) {
            return Vec::new();
        }
        let mut events = Vec::new();
        for keys in std::mem::take(&mut self.confirmed_invalidations) {
            if self.updates_explained(&keys, plan) {
                events.extend(self.confirm_invalidation(&keys, now));
            } else {
                self.confirmed_invalidations.push(keys);
            }
        }
        events
    }

    /// A protective sweep may have discovered conflicting evidence during I/O.
    fn confirm_invalidation(&mut self, keys: &[Cloid], now: Timestamp) -> Vec<OrderEvent> {
        if !self.batch_unacknowledged(keys) {
            return Vec::new();
        }
        keys.iter()
            .map(|key| OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: self.remove(*key).core.id,
                reason: RejectReason::Reconnecting(
                    "Hyperliquid invalidated the request's nonce during recovery".to_owned(),
                ),
                transaction_hash: None,
            })
            .collect()
    }
}
