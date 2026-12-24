//! Reconnect settlement: applying REST trade history and order status reads to
//! reconcile any fills or cancellations missed while disconnected.

use super::{BinanceOrders, CancelState, EventResult, RestOrderStatus, RestTrade};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::ExecutionError;

impl BinanceOrders {
    /// Apply trades fetched from `/api/v3/myTrades` or `/fapi/v1/userTrades`
    /// during reconnect recovery, deduplicating by trade ID.
    pub(crate) fn settle_trades(
        &mut self,
        trades: &[RestTrade],
        now_ns: Timestamp,
    ) -> EventResult {
        let mut events = Vec::new();
        for trade in trades {
            if let Some(id) = trade.recovery_order("Binance", &self.seen_trades, &self.by_oid)? {
                events.extend(self.apply_fill(trade.fill(&id, now_ns))?);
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

    /// Record what recovery's order query showed for `internal_order_id`,
    /// and return the order to settle it as. A USD-M parent whose in-place
    /// modify was in flight is the child's once the query shows Binance
    /// applied it: a total above the parent's could only come from the modify,
    /// and its fills, possibly past the parent's size, then go to the child.
    pub(crate) fn resolve_rest_status(
        &mut self,
        internal_order_id: &InternalOrderId,
        status: &RestOrderStatus,
        now_ns: Timestamp,
    ) -> Result<(InternalOrderId, Vec<VenueEvent>), ExecutionError> {
        self.record_rest_order_id(internal_order_id, status.order_id);
        let orig_qty = status
            .orig_qty
            .as_deref()
            .and_then(|q| self.units.qty_from_str(q).ok());
        let applied = orig_qty.is_some_and(|total| {
            self.orders
                .get(internal_order_id)
                .is_some_and(|parent| total > parent.live.quantity())
        });
        let (owner, events) = match self.in_flight_modify_child(internal_order_id) {
            Some(child_id) if applied => {
                let stamp = Stamp::from_ms(status.update_time_ms, now_ns);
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
