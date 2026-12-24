//! QFEX fill handling, error-frame reconciliation, and recovery trade conversion.

use super::orders::QfexOrderTracker;
use super::wire::{
    QfexErrResponse, QfexFillResponse, QfexUserTrade, classify_err_response, parse_wire_side,
    stamped_event, unix_secs_to_ns,
};
use crate::recovery::{Action, Fill, OrderState};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{Side, Timestamp, VenueOrderId};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, Replacement};
use serde_json::Value;

impl QfexFillResponse {
    pub(super) fn validate_execution(&self) -> Result<(), ExecutionError> {
        if self.trade_id.is_empty()
            || !self.price.is_finite()
            || self.price <= 0.
            || !self.fee.is_finite()
        {
            return Err(ExecutionError::new("invalid QFEX trade"));
        }
        Ok(())
    }
}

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
        if self.seen_trade_ids.contains(&fill.trade_id) {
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

        let order = self.orders.get_mut(&internal_id).expect("resolved order");
        if side != order.core.side
            || fill
                .client_order_id
                .as_deref()
                .is_some_and(|id| !id.is_empty() && id != order.client_order_id)
        {
            return Err(ExecutionError::new("QFEX fill conflicts with order"));
        }
        fill.validate_execution()?;
        let venue = fill
            .order_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| order.core.venue().map(|v| v.as_str()))
            .ok_or_else(|| ExecutionError::new("missing QFEX trade order ID"))?;
        let execution = Fill {
            order: internal_id.clone(),
            venue: VenueOrderId::from(venue),
            trade: fill.trade_id.clone(),
            quantity: fill_lots,
        };
        let mut actions = Vec::new();
        let mut core = order.core.clone();
        // A partial IOC can have zero remaining without executing its full size.
        if let Some(left) = fill.remaining_quantity
            && !(left == 0. && core.ioc)
        {
            let remaining = self
                .rules
                .signed_position_to_lots(left)
                .map_err(ExecutionError::new)?;
            let total = u64::try_from(remaining)
                .ok()
                .and_then(|n| core.quantity.checked_sub(n))
                .ok_or_else(|| ExecutionError::new("invalid QFEX remaining quantity"))?;
            core.fills
                .observe(core.quantity, total, false)
                .map_err(ExecutionError::new)?;
        }
        core.execute_live(&execution, &mut actions)
            .map_err(ExecutionError::new)?;
        let full = core.fills.executed() == core.quantity;
        order.core = core;
        let terminal_at = order.terminal_at;
        self.by_venue_id
            .insert(execution.venue.as_str().to_owned(), internal_id.clone());
        let at = unix_secs_to_ns(fill.timestamp).map_or(Stamp::Local(local_ts), Stamp::Venue);
        let mut events = Vec::new();
        for action in actions {
            events.push(match action {
                Action::Filled(execution) => self.publish_trade(&execution, fill, full, local_ts),
                Action::Accepted(..) => action.order_event(at, || unreachable!())?,
                _ => action.order_event(terminal_at.unwrap_or(at), || unreachable!())?,
            });
        }
        Ok(events)
    }

    pub(super) fn publish_trade(
        &mut self,
        execution: &Fill,
        fill: &QfexFillResponse,
        left_book: bool,
        local_ts: Timestamp,
    ) -> VenueEvent {
        let order = &self.orders[&execution.order];
        let side = order.core.side;
        let fill_lots = execution.quantity;
        let venue_ts = unix_secs_to_ns(fill.timestamp);
        self.seen_trade_ids.insert(fill.trade_id.clone());
        let delta = i128::from(fill_lots)
            * match side {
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

        stamped_event(
            venue_ts,
            local_ts,
            OrderEvent::Filled {
                timestamp: local_ts,
                internal_order_id: execution.order.clone(),
                fill_id: fill.trade_id.clone(),
                liquidity,
                side,
                price: fill.price,
                quantity: fill.quantity,
                fee_quote: fill.fee,
                transaction_hash: None,
                left_book,
            },
        )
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
                    if !matches!(order.core.state, OrderState::Uncertain) {
                        return Vec::new();
                    }
                    order.core.state = OrderState::Rejected;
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
                if self
                    .orders
                    .get(&internal_id)
                    .is_some_and(|o| !o.core.active())
                {
                    return Vec::new();
                }
                let refused = self
                    .take_refused_cancel(&internal_id)
                    .unwrap_or(internal_id);
                vec![VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: local_ts,
                    internal_order_id: refused,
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
}

impl From<&QfexUserTrade> for QfexFillResponse {
    fn from(trade: &QfexUserTrade) -> Self {
        Self {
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
        }
    }
}
