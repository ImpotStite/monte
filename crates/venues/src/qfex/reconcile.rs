//! QFEX fill handling, error-frame reconciliation, and reconnect settlement.

use super::orders::{PendingModify, QfexOrderTracker, TrackedOrder};
use super::wire::{
    QfexErrResponse, QfexFillResponse, QfexOrderResponse, QfexUserTrade, classify_err_response,
    parse_wire_side, stamped_event, unix_secs_to_ns,
};
use crate::worker::VenueEvent;
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason, Replacement};
use serde_json::Value;
use std::collections::HashSet;

impl QfexOrderTracker {
    /// Handle an incoming `fill_response` (or a trade from `get_user_trades`
    /// during reconnect recovery).
    ///
    /// Returns `Err(ExecutionError)` on a fatal condition: a liquidation fill,
    /// or a fill for an order this strategy did not place.
    pub fn on_fill(
        &mut self,
        fill: &QfexFillResponse,
        local_ts: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !self.seen_trade_ids.insert(fill.trade_id.clone()) {
            return Ok(Vec::new());
        }
        if fill.execution_type.as_deref() == Some("LIQUIDATION") {
            return Err(ExecutionError::new(format!(
                "QFEX liquidation fill observed: trade_id={} symbol={:?} qty={} price={}",
                fill.trade_id, fill.symbol, fill.quantity, fill.price
            )));
        }
        if let Some(sym) = fill.symbol.as_deref()
            && sym != self.rules.venue_symbol
        {
            return Err(ExecutionError::new(format!(
                "QFEX fill on another symbol {sym} (expected {}): trade_id={}",
                self.rules.venue_symbol, fill.trade_id
            )));
        }
        let Some(internal_id) =
            self.resolve_order_id(fill.order_id.as_deref(), fill.client_order_id.as_deref())
        else {
            return Err(ExecutionError::new(format!(
                "QFEX fill for unknown order: trade_id={} order_id={:?} client_order_id={:?}",
                fill.trade_id, fill.order_id, fill.client_order_id
            )));
        };

        let side = parse_wire_side(&fill.side).ok_or_else(|| {
            ExecutionError::new(format!(
                "QFEX fill {} has invalid side {:?}",
                fill.trade_id, fill.side
            ))
        })?;
        let fill_lots = self
            .rules
            .fill_quantity_to_lots(fill.quantity)
            .map_err(ExecutionError::new)?;

        let venue_ts = unix_secs_to_ns(fill.timestamp);
        let mut events = Vec::new();

        let order = self.orders.get_mut(&internal_id).expect("resolved order");
        if let Some(vid) = fill.order_id.as_deref().filter(|s| !s.is_empty())
            && order.venue_order_id.is_none()
        {
            order.venue_order_id = Some(vid.to_string());
            self.by_venue_id.insert(vid.to_string(), internal_id.clone());
        }
        if !order.acked && !order.terminal {
            order.acked = true;
            let vid = order
                .venue_order_id
                .clone()
                .unwrap_or_else(|| order.client_order_id.clone());
            events.push(stamped_event(
                venue_ts,
                local_ts,
                OrderEvent::Accepted {
                    timestamp: local_ts,
                    internal_order_id: internal_id.clone(),
                    venue_order_id: VenueOrderId::from(vid),
                    transaction_hash: None,
                },
            ));
        }

        order.filled_lots = order.filled_lots.saturating_add(fill_lots);
        let left_book = fill
            .remaining_quantity
            .map(|rem| rem <= 0.0)
            .unwrap_or_else(|| order.filled_lots >= order.qty_lots);
        if left_book {
            order.terminal = true;
        }

        let delta = i128::from(fill_lots) * match side {
            Side::Buy => 1,
            Side::Sell => -1,
        };
        self.position_lots += delta;

        let liquidity = match fill.aggressor_side.as_deref().and_then(parse_wire_side) {
            Some(agg) if agg == side => FillLiquidity::Aggressive,
            Some(_) => FillLiquidity::Passive,
            None if fill.order_type.as_deref() == Some("ALO") || order.order_type == "ALO" => {
                FillLiquidity::Passive
            }
            None => FillLiquidity::Unknown,
        };

        events.push(stamped_event(
            venue_ts,
            local_ts,
            OrderEvent::Filled {
                timestamp: local_ts,
                internal_order_id: internal_id,
                fill_id: fill.trade_id.clone(),
                liquidity,
                side,
                price: fill.price,
                quantity: fill.quantity,
                fee_quote: fill.fee,
                transaction_hash: None,
                left_book,
            },
        ));
        Ok(events)
    }

    /// Convert a `get_user_trades` record into a [`QfexFillResponse`] and
    /// apply it through [`Self::on_fill`].
    pub fn on_user_trade(
        &mut self,
        trade: &QfexUserTrade,
        local_ts: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let fill = QfexFillResponse {
            trade_id: trade.trade_id.clone(),
            order_id: trade.order_id.clone(),
            client_order_id: trade.client_order_id.clone(),
            symbol: trade.symbol.clone(),
            price: trade.price,
            quantity: trade.quantity,
            side: trade.side.clone(),
            aggressor_side: trade.aggressor_side.clone(),
            fee: trade.fee,
            order_type: trade.order_type.clone(),
            remaining_quantity: None,
            execution_type: trade.execution_type.clone(),
            timestamp: trade.timestamp,
        };
        self.on_fill(&fill, local_ts)
    }

    /// Handle an incoming `err` frame by correlating `incoming_message` back
    /// to the pending submit, modify, or cancel request.
    pub fn on_err_response(
        &mut self,
        err: &QfexErrResponse,
        local_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let parsed_string;
        let incoming = match err.incoming_message.as_ref() {
            Some(Value::String(s)) => {
                parsed_string = serde_json::from_str::<Value>(s).ok();
                match parsed_string.as_ref() {
                    Some(v) => v,
                    None => return Vec::new(),
                }
            }
            Some(v) => v,
            None => return Vec::new(),
        };
        let msg_type = incoming.get("type").and_then(Value::as_str);
        let params = incoming.get("params");
        let reason = classify_err_response(err);

        match msg_type {
            Some("add_order") => {
                let cloid = params
                    .and_then(|p| p.get("client_order_id"))
                    .and_then(Value::as_str);
                let Some(internal_id) = cloid.and_then(|c| self.by_cloid.get(c)).cloned() else {
                    return Vec::new();
                };
                if let Some(order) = self.orders.get_mut(&internal_id) {
                    if order.terminal {
                        return Vec::new();
                    }
                    order.terminal = true;
                }
                vec![VenueEvent::local(OrderEvent::Rejected {
                    timestamp: local_ts,
                    internal_order_id: internal_id,
                    reason,
                    transaction_hash: None,
                })]
            }
            Some("modify_order") => {
                let oid = params
                    .and_then(|p| p.get("order_id"))
                    .and_then(Value::as_str);
                let Some(pending) = oid.and_then(|id| self.pending_modifies.remove(id)) else {
                    return Vec::new();
                };
                let replacement = Replacement {
                    parent: pending.parent_internal_id,
                    child: pending.child_internal_id,
                };
                replacement
                    .rejected(local_ts, reason, None)
                    .into_iter()
                    .map(VenueEvent::local)
                    .collect()
            }
            Some("cancel_order") => {
                let id = params
                    .and_then(|p| p.get("order_id"))
                    .and_then(Value::as_str);
                let Some(internal_id) = id.and_then(|v| {
                    self.by_venue_id
                        .get(v)
                        .or_else(|| self.by_cloid.get(v))
                        .cloned()
                }) else {
                    return Vec::new();
                };
                if let Some(order) = self.orders.get_mut(&internal_id) {
                    if order.terminal {
                        return Vec::new();
                    }
                    order.cancel_requested = false;
                }
                vec![VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: local_ts,
                    internal_order_id: internal_id,
                    reason,
                    transaction_hash: None,
                })]
            }
            _ => Vec::new(),
        }
    }

    /// Mark pre-session `trade_id`s as already reflected in `starting_position`
    /// so the 60 s startup lookback cushion cannot trip unknown-order fatals on
    /// the first reconnect.
    pub fn seed_seen_trade_ids<I: IntoIterator<Item = String>>(&mut self, trade_ids: I) {
        self.seen_trade_ids.extend(trade_ids);
    }

    /// Before replaying `get_user_trades` during reconnect recovery, sync
    /// `venue_order_id` and `reduce_only` from `get_user_orders` so trades
    /// (which carry `order_id` without `client_order_id`) can resolve orders
    /// whose initial ACK or modify landed across the disconnect.
    pub fn sync_active_orders_before_trades(
        &mut self,
        active_orders: &[QfexOrderResponse],
        local_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();

        // First, resolve any pending modify whose replacement order is already
        // resting under a new `order_id` so subsequent `get_user_trades` fills
        // (which carry `order_id` without `client_order_id`) resolve cleanly
        // to the replacement child.
        let succeeded_keys: Vec<(String, String, Option<bool>)> = self
            .pending_modifies
            .iter()
            .filter_map(|(old_vid, pending)| {
                let new_active = active_orders.iter().find(|o| {
                    o.client_order_id.as_deref() == Some(pending.parent_client_order_id.as_str())
                        && o.order_id
                            .as_deref()
                            .filter(|s| !s.is_empty())
                            .is_some_and(|v| v != pending.old_venue_order_id)
                })?;
                let new_vid = new_active
                    .order_id
                    .as_deref()
                    .filter(|s| !s.is_empty())?
                    .to_owned();
                Some((old_vid.clone(), new_vid, new_active.reduce_only))
            })
            .collect();
        for (old_vid, new_vid, new_reduce_only) in succeeded_keys {
            if let Some(pending) = self.pending_modifies.remove(&old_vid) {
                if let Some(parent) = self.orders.get_mut(&pending.parent_internal_id) {
                    parent.terminal = true;
                }
                self.by_venue_id.remove(&pending.old_venue_order_id);
                let child = TrackedOrder {
                    internal_id: pending.child_internal_id.clone(),
                    client_order_id: pending.parent_client_order_id.clone(),
                    venue_order_id: Some(new_vid.clone()),
                    side: pending.side,
                    order_type: pending.order_type,
                    qty_lots: pending.new_qty_lots,
                    filled_lots: 0,
                    reduce_only: new_reduce_only.unwrap_or(pending.reduce_only),
                    cancel_requested: false,
                    acked: true,
                    terminal: false,
                };
                self.by_cloid.insert(
                    pending.parent_client_order_id.clone(),
                    pending.child_internal_id.clone(),
                );
                self.by_venue_id
                    .insert(new_vid.clone(), pending.child_internal_id.clone());
                self.orders.insert(pending.child_internal_id.clone(), child);
                let replacement = Replacement {
                    parent: pending.parent_internal_id,
                    child: pending.child_internal_id,
                };
                for ev in replacement.accepted(local_ts, VenueOrderId::from(new_vid), None) {
                    events.push(VenueEvent::local(ev));
                }
            }
        }

        for active in active_orders {
            let vid = active.order_id.as_deref().filter(|s| !s.is_empty());
            let cid = active.client_order_id.as_deref().filter(|s| !s.is_empty());
            if let Some(internal_id) = self.resolve_order_id(vid, cid)
                && let Some(order) = self.orders.get_mut(&internal_id)
            {
                if let Some(vid) = vid
                    && order.venue_order_id.is_none()
                {
                    order.venue_order_id = Some(vid.to_string());
                    self.by_venue_id.insert(vid.to_string(), internal_id.clone());
                }
                if let Some(ro) = active.reduce_only {
                    order.reduce_only = ro;
                }
                if !order.acked {
                    order.acked = true;
                    let vid = order
                        .venue_order_id
                        .clone()
                        .unwrap_or_else(|| order.client_order_id.clone());
                    events.push(VenueEvent::local(OrderEvent::Accepted {
                        timestamp: local_ts,
                        internal_order_id: internal_id,
                        venue_order_id: VenueOrderId::from(vid),
                        transaction_hash: None,
                    }));
                }
            }
        }
        events
    }

    /// During reconnect recovery, settle any tracked orders that are no longer
    /// present in QFEX's active order list (`all_orders_response.orders`), and
    /// reject any in-flight modifies whose outcome was lost across the disconnect.
    pub fn settle_after_reconnect(
        &mut self,
        active_orders: &[QfexOrderResponse],
        local_ts: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = self.sync_active_orders_before_trades(active_orders, local_ts);

        // Any pending modify whose old order is gone or still resting needs resolution.
        let active_vids: HashSet<&str> = active_orders
            .iter()
            .filter_map(|o| o.order_id.as_deref().filter(|s| !s.is_empty()))
            .collect();
        let active_cloids: HashSet<&str> = active_orders
            .iter()
            .filter_map(|o| o.client_order_id.as_deref().filter(|s| !s.is_empty()))
            .collect();

        // Resolve remaining pending modifies (succeeded ones were already
        // resolved in `sync_active_orders_before_trades`).
        let pending_list: Vec<PendingModify> =
            self.pending_modifies.drain().map(|(_, p)| p).collect();
        for pending in pending_list {
            let replacement = Replacement {
                parent: pending.parent_internal_id.clone(),
                child: pending.child_internal_id.clone(),
            };
            if active_vids.contains(pending.old_venue_order_id.as_str()) {
                // Old order is still resting -> modify did not take effect.
                for ev in replacement.rejected(
                    local_ts,
                    RejectReason::NotSent("connection lost before modify confirmed".to_string()),
                    None,
                ) {
                    events.push(VenueEvent::local(ev));
                }
            } else {
                // Neither old nor new order is active (filled or cancelled during disconnect).
                events.push(VenueEvent::local(replacement.parent_gone(local_ts, None)));
            }
        }

        // Any tracked non-terminal order absent from active_orders is now gone.
        let gone: Vec<InternalOrderId> = self
            .orders
            .values()
            .filter(|o| !o.terminal)
            .filter(|o| {
                let by_vid = o
                    .venue_order_id
                    .as_deref()
                    .is_some_and(|v| active_vids.contains(v));
                let by_cid = active_cloids.contains(o.client_order_id.as_str());
                !by_vid && !by_cid
            })
            .map(|o| o.internal_id.clone())
            .collect();

        for internal_id in gone {
            let order = self.orders.get_mut(&internal_id).expect("tracked");
            order.terminal = true;
            let event = if !order.acked {
                OrderEvent::Rejected {
                    timestamp: local_ts,
                    internal_order_id: internal_id,
                    reason: RejectReason::NotSent(
                        "order not present after reconnect".to_string(),
                    ),
                    transaction_hash: None,
                }
            } else if order.cancel_requested {
                OrderEvent::CancelAccepted {
                    timestamp: local_ts,
                    internal_order_id: internal_id,
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: local_ts,
                    internal_order_id: internal_id,
                    transaction_hash: None,
                }
            };
            events.push(VenueEvent::local(event));
        }

        events
    }

    /// Only infer a lost cancel after replaying responses buffered during recovery.
    pub(super) fn release_pending_cancels(&mut self, local_ts: Timestamp) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        for order in self.orders.values_mut() {
            if !order.terminal && order.cancel_requested {
                order.cancel_requested = false;
                events.push(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: local_ts,
                    internal_order_id: order.internal_id.clone(),
                    reason: RejectReason::NotSent("order still open after reconnect".to_owned()),
                    transaction_hash: None,
                }));
            }
        }

        events
    }

}
