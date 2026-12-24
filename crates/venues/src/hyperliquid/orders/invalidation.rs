//! A fresh placement batch shares one action nonce. A successful competing
//! noop can rule out the entire batch, never an individual modify version.

use super::{Batch, Cloid, GroupPlan, HyperliquidOrders, cloid_text};
use monte_core::Timestamp;
use monte_execution::{OrderEvent, RejectReason};
use std::collections::HashSet;

impl HyperliquidOrders {
    pub(super) fn capture_lost_placements(&mut self) {
        for post in std::mem::take(&mut self.in_flight).into_values() {
            if let Batch::Place(keys) = post.batch
                && self.batch_unacknowledged(&keys)
            {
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
                    && order.wire_cloid == *key
                    && !self.groups.contains_key(key)
            })
        })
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
            if keys.iter().all(|key| unknown.contains(&cloid_text(*key))) {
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
        std::mem::take(&mut self.confirmed_invalidations)
            .into_iter()
            .flat_map(|keys| self.confirm_invalidation(&keys, now))
            .collect()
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
                    "Hyperliquid invalidated placement nonce during recovery".to_owned(),
                ),
                transaction_hash: None,
            })
            .collect()
    }
}
