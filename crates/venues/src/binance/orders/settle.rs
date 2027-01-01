//! Reconnect settlement: applying REST trade history and order status reads to
//! reconcile any fills or cancellations missed while disconnected.

use super::{BinanceOrders, CancelState, EventResult, RestOrderStatus, RestTrade};
use crate::binance_compat::held::{HeldModify, needs_split};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::ExecutionError;

impl BinanceOrders {
    /// Apply trades fetched from `/api/v3/myTrades` or `/fapi/v1/userTrades`
    /// during reconnect recovery, deduplicating by trade ID.
    pub(crate) fn settle_trades(&mut self, trades: &[RestTrade], now_ns: Timestamp) -> EventResult {
        let mut events = self.settle_held_modifies(trades, now_ns)?;
        for trade in trades {
            if self
                .held_modifies
                .iter()
                .any(|held| held.status.order_id == trade.order_id)
            {
                continue;
            }
            if let Some(id) = trade.recovery_order("Binance", &self.seen_trades, &self.by_oid)? {
                events.extend(self.apply_fill(trade.fill(&id, now_ns))?);
            }
        }
        Ok(events)
    }

    /// Book the trades from before each held modify on its parent, then hand
    /// the order to the child. A modify whose trade history is still
    /// incomplete stays held, and recovery reads again.
    fn settle_held_modifies(&mut self, trades: &[RestTrade], now_ns: Timestamp) -> EventResult {
        let mut events = Vec::new();
        for held in std::mem::take(&mut self.held_modifies) {
            if self.in_flight_modify_child(&held.parent).as_ref() != Some(&held.child) {
                continue;
            }
            let Some(before_modify) = held.parent_trades(
                trades,
                &self.seen_trades,
                &self.orders[&held.parent],
                &self.orders[&held.child],
                &self.units,
            )?
            else {
                self.held_modifies.push(held);
                continue;
            };
            for trade in before_modify {
                events.extend(self.apply_fill(trade.fill(&held.parent, now_ns))?);
            }
            // Fills that already reach the new total left nothing for the
            // child. The next read settles the order as the parent.
            let total = held
                .orig_qty
                .unwrap_or(self.orders[&held.child].live.quantity());
            let parent = &self.orders[&held.parent].live;
            if parent.complete() || total <= parent.executed() {
                continue;
            }
            events.extend(self.transfer_modified_order(
                &held.parent,
                &held.child,
                Some(held.status.order_id),
                held.orig_qty,
                held.stamp,
            ));
            if let Some(child) = self.orders.get_mut(&held.child)
                && child.live.accepted()
            {
                child.observe_rest(&held.status)?;
            }
        }
        Ok(events)
    }

    /// Record the exchange `orderId` learned from REST order query so
    /// [`Self::settle_trades`] can match fills to it.
    pub(crate) fn record_rest_order_id(
        &mut self,
        internal_order_id: &InternalOrderId,
        order_id: u64,
    ) {
        self.by_oid.insert(order_id, internal_order_id.clone());
        if let Some(order) = self.orders.get_mut(internal_order_id) {
            order.order_id = Some(order_id);
        }
    }

    /// A USD-M modify keeps both venue IDs. Resolve a changed limit price
    /// or total quantity before replaying trades against the shared order ID.
    /// If missed fills could be worse than the child's limit, the handover
    /// waits for [`Self::settle_trades`] to book them on the parent.
    pub(crate) fn resolve_rest_status(
        &mut self,
        internal_order_id: &InternalOrderId,
        status: &RestOrderStatus,
        now_ns: Timestamp,
    ) -> Result<(InternalOrderId, Vec<VenueEvent>), ExecutionError> {
        self.record_rest_order_id(internal_order_id, status.order_id);
        self.held_modifies
            .retain(|held| held.parent != *internal_order_id);
        let orig_qty = status
            .orig_qty
            .as_deref()
            .and_then(|q| self.units.qty_from_str(q).ok());
        let price_ticks = status
            .price
            .as_deref()
            .and_then(|p| self.units.price_from_str(p).ok())
            .filter(|&p| p > 0);
        let applied = self.orders.get(internal_order_id).is_some_and(|parent| {
            orig_qty.is_some_and(|total| total != parent.live.quantity())
                || price_ticks.is_some_and(|ticks| {
                    parent
                        .price_ticks
                        .is_some_and(|parent_ticks| ticks != parent_ticks)
                })
        });
        let (owner, events) = match self.in_flight_modify_child(internal_order_id) {
            Some(child_id)
                if applied
                    && orig_qty.unwrap_or(self.orders[&child_id].live.quantity())
                        > self.orders[internal_order_id].live.executed() =>
            {
                let stamp = Stamp::from_ms(status.update_time_ms, now_ns);
                if needs_split(
                    &self.orders[internal_order_id],
                    &self.orders[&child_id],
                    status,
                ) {
                    self.held_modifies.push(HeldModify {
                        parent: internal_order_id.clone(),
                        child: child_id.clone(),
                        status: status.clone(),
                        orig_qty,
                        stamp,
                    });
                    return Ok((child_id, Vec::new()));
                }
                let events = self.transfer_modified_order(
                    internal_order_id,
                    &child_id,
                    Some(status.order_id),
                    orig_qty,
                    stamp,
                );
                if self.orders[&child_id].live.accepted() {
                    (child_id, events)
                } else {
                    (internal_order_id.clone(), events)
                }
            }
            _ => (internal_order_id.clone(), Vec::new()),
        };
        self.orders
            .get_mut(&owner)
            .ok_or_else(|| ExecutionError::new("unknown REST order"))?
            .observe_rest(status)?;
        Ok((owner, events))
    }

    /// Close one open order based on its REST status after cancel-all and trade settlement.
    pub(crate) fn settle_order(
        &mut self,
        internal_order_id: &InternalOrderId,
        info: &RestOrderStatus,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let pending = self
            .orders
            .get(internal_order_id)
            .is_some_and(|o| o.cancel != CancelState::None);
        if let Err(error) = super::Order::settle_order(
            &mut self.orders,
            internal_order_id,
            info,
            pending,
            Stamp::from_ms(info.update_time_ms, now_ns),
            Stamp::Local(now_ns),
            &mut events,
        ) {
            self.needs_recovery = Some(error.to_string());
        }
        events
    }
}
