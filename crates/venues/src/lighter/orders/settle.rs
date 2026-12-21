//! Settling open orders after a lost connection, when their transaction
//! outcomes, updates, and trades may never arrive: the order state's side of
//! recovery.

use super::{CancelState, ClientIndex, LighterOrders, fatal};
use crate::worker::VenueEvent;
use monte_core::Timestamp;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::Value;

impl LighterOrders {
    /// The connection is gone, or a batch's reply never came: what was queued
    /// never went out, and no outcome of a transaction sent may arrive.
    /// Placements still queued are rejected; queued cancels are left to
    /// recovery's cancel-all, which ends their orders as cancelled. Orders
    /// whose placement was sent stay open until the venue says what became
    /// of them. The nonce is read again before anything else is sent.
    pub(crate) fn lose_connection(&mut self, now: Timestamp) -> Vec<OrderEvent> {
        self.in_flight.clear();
        self.executing.clear();
        for key in &mut self.keys {
            key.next_nonce = None;
        }
        self.cover_queued_cancels();
        let mut events = Vec::new();
        let queued: Vec<_> = self
            .keys
            .iter_mut()
            .flat_map(|key| key.queued_places.drain(..))
            .collect();
        for index in queued {
            if self.orders.contains_key(&index) {
                let order = self.remove(index);
                events.push(OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: order.internal_order_id,
                    reason: RejectReason::Reconnecting(
                        "Lighter connection lost before the order was sent".to_owned(),
                    ),
                    transaction_hash: None,
                });
            }
        }
        events
    }

    /// Mark the queued cancels as sent without sending them: a cancel-all
    /// covers them. Orders the strategy did not ask to cancel still end as
    /// expired.
    pub(crate) fn cover_queued_cancels(&mut self) {
        self.queued_cancel_all = false;
        for index in self
            .keys
            .iter_mut()
            .flat_map(|key| key.queued_cancels.drain(..))
        {
            if let Some(order) = self.orders.get_mut(&index) {
                order.cancel = CancelState::Sent;
            }
        }
        for order in self.orders.values_mut() {
            if order.in_cancel_all && order.cancel == CancelState::Queued {
                order.cancel = CancelState::Sent;
            }
        }
    }

    /// Every open order, oldest first.
    pub(crate) fn open_orders(&self) -> Vec<ClientIndex> {
        let mut indexes: Vec<ClientIndex> = self.orders.keys().copied().collect();
        indexes.sort_unstable();
        indexes
    }

    /// When the oldest open order was submitted: no trade for an open order
    /// can be older.
    pub(crate) fn oldest_open_ms(&self) -> Option<u64> {
        self.orders.values().map(|order| order.submitted_ms).min()
    }

    /// Apply orders read from `accountActiveOrders` or
    /// `accountInactiveOrders`: each accepts or ends its order as an update
    /// would.
    pub(crate) fn apply_orders(
        &mut self,
        orders: &[Value],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        for order in orders {
            if order["market_index"].as_i64() == Some(self.units.market_index) {
                self.on_order(order, now, &mut events)?;
            }
        }
        Ok(events)
    }

    /// Seed `seen_trades` with trade IDs from before this session so reconnect
    /// recovery never mistakes a prior run's trade (within `TRADE_LOOKBACK_MS`
    /// of startup) for an unknown live fill.
    pub(crate) fn seed_seen_trades(&mut self, trades: &[Value]) {
        for trade in trades {
            if trade["market_id"].as_i64() == Some(self.units.market_index)
                && let Some(trade_id) = trade["trade_id"].as_i64()
            {
                self.seen_trades.insert(trade_id);
            }
        }
    }

    /// Count trades from the trade history. Ones already counted are skipped.
    pub(crate) fn apply_trades(
        &mut self,
        trades: &[Value],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        for trade in trades {
            self.apply_trade(trade, now, &mut events)?;
        }
        Ok(events)
    }

    /// The venue never showed this order after a lost connection: it never
    /// arrived, so it is rejected. One the venue acknowledged did arrive, and
    /// losing it is fatal.
    pub(crate) fn lose(
        &mut self,
        index: ClientIndex,
        now: Timestamp,
    ) -> Result<OrderEvent, ExecutionError> {
        let order = &self.orders[&index];
        if order.accepted {
            return Err(fatal(format!(
                "Lighter order {} is still unsettled after the cancel-all",
                order.internal_order_id
            )));
        }
        let order = self.remove(index);
        Ok(OrderEvent::Rejected {
            timestamp: now,
            internal_order_id: order.internal_order_id,
            reason: RejectReason::NotSent("Lighter never received the order".to_owned()),
            transaction_hash: None,
        })
    }

    /// This market's signed position in an `account` reply, in size units.
    /// No entry means no position.
    pub(crate) fn account_position(&self, reply: &Value) -> Result<i128, String> {
        account_position(reply, self.units.market_index, |text| {
            self.units.reported_signed_quantity(text)
        })
    }

    pub(crate) fn position_text(&self, position: i128) -> String {
        self.units.signed_quantity_text(position)
    }
}

/// Market `market_index`'s signed position in an `account` reply (`accounts`,
/// each with `positions` holding `market_id`, `sign`, and a `position`
/// magnitude), read by `size`.
pub(crate) fn account_position(
    reply: &Value,
    market_index: i64,
    size: impl Fn(&str) -> Result<i128, String>,
) -> Result<i128, String> {
    let account = reply["accounts"]
        .as_array()
        .and_then(|accounts| accounts.first())
        .ok_or_else(|| format!("Lighter account reply without an account: {reply}"))?;
    let positions = account["positions"]
        .as_array()
        .ok_or_else(|| format!("Lighter account without positions: {reply}"))?;
    let mut total = 0;
    for position in positions {
        if position["market_id"].as_i64() != Some(market_index) {
            continue;
        }
        let magnitude = position["position"]
            .as_str()
            .ok_or_else(|| format!("Lighter position without a size: {position}"))
            .and_then(&size)?;
        let sign = position["sign"].as_i64().unwrap_or(1);
        total += if sign < 0 {
            -magnitude.abs()
        } else {
            magnitude.abs()
        };
    }
    Ok(total)
}
