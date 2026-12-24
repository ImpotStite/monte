//! Reading what the venue says about our transactions and orders: each
//! transaction's outcome, each order's status, and each trade.

use super::{
    CancelState, Carried, ClientIndex, EndKind, Ending, FEE_RATE_SCALE, LighterOrders, fatal,
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{Side, Timestamp};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::collections::HashMap;

/// The facts behind a published fill, independent of the transport and timestamp.
#[derive(Clone, Copy)]
pub(super) struct Execution {
    pub(super) index: ClientIndex,
    pub(super) order_id: Option<i64>,
    pub(super) side: Side,
    pub(super) lots: u64,
    price: f64,
    maker: Option<bool>,
    fee_rate: Option<i64>,
}

/// Replays can add identity evidence even after the fill was published.
pub(super) enum CheckedTrade {
    New(i64, Execution),
    Replay(Execution),
}

impl Execution {
    pub(super) fn merge_replay(&mut self, other: &Self) -> Result<(), ExecutionError> {
        if self.index != other.index
            || self.side != other.side
            || self.lots != other.lots
            || self.price != other.price
            || self
                .order_id
                .zip(other.order_id)
                .is_some_and(|(a, b)| a != b)
            || self.maker.zip(other.maker).is_some_and(|(a, b)| a != b)
            || self
                .fee_rate
                .zip(other.fee_rate)
                .is_some_and(|(a, b)| a != b)
        {
            return Err(ExecutionError::new("conflicting trade ID on Lighter"));
        }
        // A sparse first observation cannot mask conflicts between later ones.
        self.order_id = self.order_id.or(other.order_id);
        self.maker = self.maker.or(other.maker);
        self.fee_rate = self.fee_rate.or(other.fee_rate);
        Ok(())
    }
}

/// A margin check can cancel the remainder after a trade. A positive
/// cumulative size proves acceptance even if the trades have yet to arrive.
pub(super) fn placement_rejected(status: &str, accepted: bool, cumulative: Option<u64>) -> bool {
    !accepted
        && cumulative.unwrap_or(0) == 0
        && matches!(
            status,
            "canceled-post-only"
                | "canceled-margin-not-allowed"
                | "canceled-invalid-balance"
                | "canceled-position-not-allowed"
                | "canceled-reduce-only"
        )
}

impl LighterOrders {
    /// Apply one raw WebSocket channel frame without constructing a
    /// `serde_json::Value` tree. An error is fatal: the venue did something
    /// this state cannot account for, such as filling an order this strategy
    /// did not place.
    pub(crate) fn on_ws_frame(
        &mut self,
        kind: &str,
        channel: &str,
        orders: Option<&RawValue>,
        trades: Option<&RawValue>,
        txs: Option<&RawValue>,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        if channel.starts_with("account_orders") {
            if let Some(raw_orders) = orders
                && let Ok(by_market) =
                    serde_json::from_str::<HashMap<Cow<'_, str>, &RawValue>>(raw_orders.get())
            {
                let market = self.units.market_index.to_string();
                if let Some(market_raw) = by_market.get(market.as_str())
                    && let Ok(list) = serde_json::from_str::<Vec<&RawValue>>(market_raw.get())
                {
                    for raw in list {
                        let order: WsOrder<'_> =
                            serde_json::from_str(raw.get()).map_err(|error| {
                                fatal(format!(
                                    "Lighter order update invalid JSON ({error}): {raw}"
                                ))
                            })?;
                        let view = OrderView {
                            client_order_index: order.client_order_index,
                            status: order.status.as_deref().unwrap_or_default(),
                            transaction_time: order.transaction_time,
                            order_index: order.order_index,
                            filled_base_amount: order.filled_base_amount.as_deref(),
                            initial_base_amount: order.initial_base_amount.as_deref(),
                            raw: &raw,
                        };
                        self.on_order_view(&view, now, &mut events)?;
                    }
                }
            }
        } else if channel.starts_with("account_all_trades") {
            // The snapshot on subscribing repeats trades from before this
            // session; recovery reads the ones it missed itself.
            if kind.starts_with("update/")
                && let Some(raw_trades) = trades
                && let Ok(by_market) =
                    serde_json::from_str::<HashMap<Cow<'_, str>, &RawValue>>(raw_trades.get())
            {
                let market = self.units.market_index.to_string();
                if let Some(market_raw) = by_market.get(market.as_str())
                    && let Ok(list) = serde_json::from_str::<Vec<&RawValue>>(market_raw.get())
                {
                    for raw in list {
                        let trade: WsTrade<'_> =
                            serde_json::from_str(raw.get()).map_err(|error| {
                                fatal(format!("Lighter trade invalid JSON ({error}): {raw}"))
                            })?;
                        let view = TradeView {
                            market_id: trade.market_id,
                            bid_account_id: trade.bid_account_id,
                            ask_account_id: trade.ask_account_id,
                            is_maker_ask: trade.is_maker_ask,
                            kind: trade.kind.as_deref().unwrap_or("trade"),
                            trade_id: trade.trade_id,
                            bid_client_id: trade.bid_client_id,
                            ask_client_id: trade.ask_client_id,
                            bid_id: trade.bid_id,
                            ask_id: trade.ask_id,
                            timestamp: trade.timestamp,
                            size: trade.size.as_deref().unwrap_or_default(),
                            price: trade.price.as_deref(),
                            maker_fee: trade.maker_fee,
                            taker_fee: trade.taker_fee,
                            raw: &raw,
                        };
                        self.apply_trade_view(&view, now, &mut events)?;
                    }
                }
            }
        } else if channel.starts_with("account_tx")
            && let Some(raw_txs) = txs
            && let Ok(list) = serde_json::from_str::<Vec<&RawValue>>(raw_txs.get())
        {
            for raw in list {
                let tx: WsTx<'_> = serde_json::from_str(raw.get()).map_err(|error| {
                    fatal(format!("Lighter account_tx invalid JSON ({error}): {raw}"))
                })?;
                let view = TxView {
                    hash: tx.hash.as_deref(),
                    status: tx.status,
                    event_info: tx.event_info.as_deref(),
                    raw: &raw,
                };
                self.on_tx_view(&view, now, &mut events);
            }
        }
        Ok(events)
    }

    /// Apply one message from the websocket. An error is fatal: the venue did
    /// something this state cannot account for, such as filling an order this
    /// strategy did not place.
    #[cfg(test)]
    pub(crate) fn on_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        let kind = message["type"].as_str().unwrap_or_default();
        let channel = message["channel"].as_str().unwrap_or_default();
        if channel.starts_with("account_orders") {
            let market = self.units.market_index.to_string();
            for order in message["orders"][market.as_str()]
                .as_array()
                .into_iter()
                .flatten()
            {
                self.on_order(order, now, &mut events)?;
            }
        } else if channel.starts_with("account_all_trades") {
            // The snapshot on subscribing repeats trades from before this
            // session; recovery reads the ones it missed itself.
            if kind.starts_with("update/") {
                let market = self.units.market_index.to_string();
                for trade in message["trades"][market.as_str()]
                    .as_array()
                    .into_iter()
                    .flatten()
                {
                    self.apply_trade(trade, now, &mut events)?;
                }
            }
        } else if channel.starts_with("account_tx") {
            for tx in message["txs"].as_array().into_iter().flatten() {
                self.on_tx(tx, now, &mut events);
            }
        }
        Ok(events)
    }

    /// One transaction's outcome from `account_tx`.
    #[cfg(test)]
    pub(super) fn on_tx(&mut self, tx: &Value, now: Timestamp, events: &mut Vec<VenueEvent>) {
        let view = TxView {
            hash: tx["hash"].as_str(),
            status: tx["status"].as_i64(),
            event_info: tx["event_info"].as_str(),
            raw: tx,
        };
        self.on_tx_view(&view, now, events);
    }

    fn on_tx_view(&mut self, tx: &TxView<'_>, now: Timestamp, events: &mut Vec<VenueEvent>) {
        let Some(hash) = tx.hash else {
            return;
        };
        let hash = hash.trim_start_matches("0x");
        if let Some(status) = tx.status {
            self.finish_sweep(hash, status);
        }
        match tx.status {
            // Failed before it was applied: no nonce consumed, and every
            // later transaction already sent fails too.
            Some(0) => {
                let Some((key, entry)) = self.take_tracked_tx(hash) else {
                    return;
                };
                self.keys[key].next_nonce = None;
                let reason = RejectReason::VenueError(format!(
                    "Lighter dropped the transaction: {}",
                    tx.raw
                ));
                self.refuse(entry, reason, now, events);
            }
            Some(2) => {
                let Some((_, entry)) = self.take_tracked_tx(hash) else {
                    return;
                };
                let error = application_error(tx.event_info);
                let Some(error) = error.as_deref().filter(|e| !e.is_empty()) else {
                    if let Carried::Place(index) = entry
                        && let Some(p) = self.orders.get_mut(&index).and_then(|o| o.placement.as_mut())
                    {
                        p.outcome = Some(if error.is_some() {
                            super::recovery::Outcome::Success
                        } else {
                            super::recovery::Outcome::AppliedUnknown
                        });
                    }
                    return;
                };
                match entry {
                    // The order is gone already: a fill or another cancel
                    // ended it, and its own update says how.
                    Carried::Cancel(_) if is_order_gone(error) => {}
                    _ => self.refuse(entry, applied_error_reason(error), now, events),
                }
            }
            // Pending: wait for the outcome.
            _ => {}
        }
    }

    #[cfg(test)]
    pub(super) fn on_order(
        &mut self,
        update: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let view = OrderView {
            client_order_index: update["client_order_index"].as_i64(),
            status: update["status"].as_str().unwrap_or_default(),
            transaction_time: update["transaction_time"].as_u64(),
            order_index: update["order_index"].as_i64(),
            filled_base_amount: update["filled_base_amount"].as_str(),
            initial_base_amount: update["initial_base_amount"].as_str(),
            raw: update,
        };
        self.on_order_view(&view, now, events)
    }

    fn on_order_view(
        &mut self,
        update: &OrderView<'_>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(index) = update.client_order_index else {
            return Ok(());
        };
        if !self.orders.contains_key(&index) {
            // Another run's order, or one of ours that has ended.
            return Ok(());
        }
        // The venue's time, in microseconds; an update without it is
        // stamped on our clock and carries no venue time.
        let at = Stamp::from_us(update.transaction_time, now);
        let order_index = update.order_index;
        let kind = match update.status {
            "open" => return self.acknowledge(index, order_index, at, events),
            "filled" => EndKind::Filled,
            "canceled-liquidation" => {
                return Err(fatal(format!(
                    "Lighter cancelled an order in a liquidation: {}",
                    update.raw
                )));
            }
            status if status == "canceled" || status.starts_with("canceled-") => EndKind::Cancelled,
            // In progress, pending, or a trigger state: nothing yet.
            _ => return Ok(()),
        };
        let cumulative = update
            .filled_base_amount
            .map(|text| self.units.reported_quantity(text))
            .transpose()
            .map_err(|error| fatal(format!("Lighter order update {error}: {}", update.raw)))?;
        let order = &self.orders[&index];
        if placement_rejected(update.status, order.accepted || order.filled > 0, cumulative) {
            return self.reject_order(index, update.status, at, events);
        }
        let filled = cumulative.ok_or_else(|| {
            fatal(format!("Lighter order update no filled_base_amount: {}", update.raw))
        })?;
        let initial = update
            .initial_base_amount
            .and_then(|text| self.units.reported_quantity(text).ok());
        let quantity = order.quantity;
        if initial.is_some_and(|initial| initial != quantity) || filled > quantity {
            return Err(fatal(format!(
                "Lighter order update does not match the order's size {}: {}",
                self.units.signed_quantity_text(i128::from(quantity)),
                update.raw
            )));
        }
        self.acknowledge(index, order_index, at, events)?;
        if let Some(order) = self.orders.get_mut(&index) {
            order.ending = Some(Ending {
                kind,
                venue_filled: filled,
                at,
            });
        }
        self.try_finish(index, events)
    }

    /// The venue has the order: accept it once, and remember its order index.
    pub(super) fn acknowledge(
        &mut self,
        index: ClientIndex,
        order_index: Option<i64>,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get_mut(&index) else {
            return Ok(());
        };
        match (order.order_index, order_index) {
            (None, Some(venue)) => order.order_index = Some(venue),
            (Some(known), Some(venue)) if known != venue => {
                return Err(fatal(format!(
                    "Lighter reported order {} as order index {venue} after {known}",
                    order.internal_order_id
                )));
            }
            _ => {}
        }
        if !order.accepted {
            order.accepted = true;
            events.push(
                at.event(OrderEvent::Accepted {
                    timestamp: at.timestamp(),
                    internal_order_id: order.internal_order_id.clone(),
                    venue_order_id: order
                        .order_index
                        .map_or_else(|| index.to_string(), |venue| venue.to_string())
                        .into(),
                    transaction_hash: None,
                }),
            );
        }
        Ok(())
    }

    pub(super) fn reject_order(
        &mut self,
        index: ClientIndex,
        status: &str,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let reason = if status == "canceled-post-only" {
            RejectReason::PostOnlyWouldCross("post-only order would have crossed".to_owned())
        } else {
            // Margin, balance, or a position rule.
            RejectReason::VenueError(format!("Lighter: {status}"))
        };
        self.reject_at(index, reason, at, events);
        Ok(())
    }

    pub(super) fn reject_at(
        &mut self,
        index: ClientIndex,
        reason: RejectReason,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) {
        let order = self.remove(index);
        events.push(at.event(OrderEvent::Rejected {
            timestamp: at.timestamp(),
            internal_order_id: order.internal_order_id,
            reason,
            transaction_hash: None,
        }));
    }

    /// End an order the venue has ended, once its trades add up to what the
    /// venue says it filled.
    pub(super) fn try_finish(
        &mut self,
        index: ClientIndex,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get(&index) else {
            return Ok(());
        };
        let Some(ending) = order.ending else {
            return Ok(());
        };
        if order.filled < ending.venue_filled {
            return Ok(());
        }
        if order.filled > ending.venue_filled {
            return Err(fatal(format!(
                "Lighter says order {} filled {}, but its trades add up to {}",
                order.internal_order_id,
                self.units
                    .signed_quantity_text(i128::from(ending.venue_filled)),
                self.units.signed_quantity_text(i128::from(order.filled))
            )));
        }
        let requested = order.cancel != CancelState::None;
        let order = self.remove(index);
        match ending.kind {
            EndKind::Filled if order.filled == order.quantity => {}
            EndKind::Filled => {
                return Err(fatal(format!(
                    "Lighter says order {} filled, but only {} of {} did",
                    order.internal_order_id,
                    self.units.signed_quantity_text(i128::from(order.filled)),
                    self.units.signed_quantity_text(i128::from(order.quantity))
                )));
            }
            // Anything we did not ask for, such as an IOC's remainder or
            // self-trade prevention, left the book on the venue's own.
            EndKind::Cancelled => events.push(ending.at.event(if requested {
                OrderEvent::CancelAccepted {
                    timestamp: ending.at.timestamp(),
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: ending.at.timestamp(),
                    internal_order_id: order.internal_order_id,
                    transaction_hash: None,
                }
            })),
        }
        Ok(())
    }

    pub(super) fn check_trade(
        &mut self,
        trade: &Value,
    ) -> Result<Option<CheckedTrade>, ExecutionError> {
        let view = TradeView::from_value(trade);
        self.check_trade_view(&view)
    }

    #[cfg(test)]
    pub(super) fn apply_trade(
        &mut self,
        trade: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        self.apply_trade_view(&TradeView::from_value(trade), now, events)
    }

    fn apply_trade_view(
        &mut self,
        trade: &TradeView<'_>,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        // Live updates may include other accounts. Recovery history is
        // account-scoped, so an unowned trade there must fail validation.
        let account = Some(self.keys[0].context.account_index);
        if trade.bid_account_id != account
            && trade.ask_account_id != account
            && !trade
                .trade_id
                .is_some_and(|id| self.seen_trades.contains_key(&id))
        {
            return Ok(());
        }
        let at = Stamp::from_ms(trade.timestamp, now);
        match self.check_trade_view(trade)? {
            Some(CheckedTrade::New(id, execution)) => self.execute(id, execution, at, events),
            Some(CheckedTrade::Replay(execution)) => {
                self.acknowledge(execution.index, execution.order_id, at, events)
            }
            None => Ok(()),
        }
    }

    fn check_trade_view(
        &mut self,
        trade: &TradeView<'_>,
    ) -> Result<Option<CheckedTrade>, ExecutionError> {
        if trade.market_id != Some(self.units.market_index) {
            return Ok(None);
        }
        let previous = trade.trade_id.and_then(|id| self.seen_trades.get_mut(&id));
        if matches!(previous, Some(None)) {
            return Ok(None);
        }
        let account = self.keys[0].context.account_index;
        let bid = trade.bid_account_id == Some(account);
        let ask = trade.ask_account_id == Some(account);
        let side = match (bid, ask) {
            (false, false) => return Err(ExecutionError::new("invalid Lighter trade ownership")),
            (true, true) => {
                return Err(fatal(format!(
                    "Lighter matched the account with itself: {}",
                    trade.raw
                )));
            }
            (true, false) => Side::Buy,
            (false, true) => Side::Sell,
        };
        // Whether we were the maker; unknown when the venue leaves it out.
        let maker = trade.is_maker_ask.map(|maker_ask| maker_ask == ask);
        // A liquidation's orders are the liquidated account's, and they take.
        // One that fills our resting order liquidates someone else: it is an
        // ordinary fill, still checked below against the orders this run
        // placed. Taking in one, or any deleverage, is fatal.
        let ordinary =
            trade.kind == "trade" || (trade.kind == "liquidation" && maker == Some(true));
        if !ordinary {
            return Err(fatal(format!(
                "Lighter {} of the account: {}",
                trade.kind, trade.raw
            )));
        }
        let Some(trade_id) = trade.trade_id else {
            return Err(fatal(format!(
                "Lighter trade without trade_id: {}",
                trade.raw
            )));
        };
        let (client_id, order_id) = match side {
            Side::Buy => (trade.bid_client_id, trade.bid_id),
            Side::Sell => (trade.ask_client_id, trade.ask_id),
        };
        let index = client_id.ok_or_else(|| ExecutionError::new("missing Lighter client index"))?;
        let lots = self
            .units
            .reported_quantity(trade.size)
            .map_err(|error| fatal(format!("Lighter trade {error}: {}", trade.raw)))?;
        if lots == 0 {
            return Err(ExecutionError::new("zero Lighter trade quantity"));
        }
        let execution = Execution {
            index,
            order_id,
            side,
            lots,
            maker,
            price: decimal_opt(trade.price, "price", trade.raw)?,
            fee_rate: match maker {
                Some(true) => trade.maker_fee,
                Some(false) => trade.taker_fee,
                None => None,
            },
        };
        if let Some(Some(old)) = previous {
            old.merge_replay(&execution)?;
            return Ok(Some(CheckedTrade::Replay(*old)));
        }
        Ok(Some(CheckedTrade::New(trade_id, execution)))
    }

    pub(super) fn execute(
        &mut self,
        trade_id: i64,
        execution: Execution,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Execution {
            index,
            order_id,
            side,
            lots,
            maker,
            price,
            fee_rate,
        } = execution;
        let order = self.orders.get(&index).ok_or_else(|| {
            fatal(format!(
                "Lighter filled an order this strategy did not place: {index}"
            ))
        })?;
        if side != order.side {
            return Err(fatal(format!(
                "Lighter trade side does not match order {}",
                order.internal_order_id
            )));
        }
        if lots > order.quantity - order.filled {
            return Err(fatal(format!(
                "Lighter filled order {} past its size",
                order.internal_order_id
            )));
        }
        self.acknowledge(index, order_id, at, events)?;
        let order = self
            .orders
            .get_mut(&index)
            .expect("indexed orders are open");
        order.filled += lots;
        self.seen_trades.insert(
            trade_id,
            Some(Execution {
                order_id: order.order_index,
                ..execution
            }),
        );
        self.position += match side {
            Side::Buy => i128::from(lots),
            Side::Sell => -i128::from(lots),
        };
        let quantity = self.units.quantity_value(lots);
        let fee_rate = fee_rate.unwrap_or(0);
        events.push(at.event(OrderEvent::Filled {
            timestamp: at.timestamp(),
            internal_order_id: order.internal_order_id.clone(),
            fill_id: trade_id.to_string(),
            liquidity: match maker {
                Some(true) => FillLiquidity::Passive,
                Some(false) => FillLiquidity::Aggressive,
                None => FillLiquidity::Unknown,
            },
            side,
            price,
            quantity,
            fee_quote: fee_rate as f64 / FEE_RATE_SCALE * price * quantity,
            transaction_hash: None,
            left_book: false,
        }));
        if order.filled == order.quantity {
            self.remove(index);
            return Ok(());
        }
        self.try_finish(index, events)
    }
}

#[derive(Deserialize)]
struct WsOrder<'a> {
    #[serde(default)]
    client_order_index: Option<i64>,
    #[serde(default)]
    status: Option<Cow<'a, str>>,
    #[serde(default)]
    transaction_time: Option<u64>,
    #[serde(default)]
    order_index: Option<i64>,
    #[serde(default)]
    filled_base_amount: Option<Cow<'a, str>>,
    #[serde(default)]
    initial_base_amount: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct WsTrade<'a> {
    #[serde(default)]
    market_id: Option<i64>,
    #[serde(default)]
    bid_account_id: Option<i64>,
    #[serde(default)]
    ask_account_id: Option<i64>,
    #[serde(default)]
    is_maker_ask: Option<bool>,
    #[serde(rename = "type", default)]
    kind: Option<Cow<'a, str>>,
    #[serde(default)]
    trade_id: Option<i64>,
    #[serde(default)]
    bid_client_id: Option<i64>,
    #[serde(default)]
    ask_client_id: Option<i64>,
    #[serde(default)]
    bid_id: Option<i64>,
    #[serde(default)]
    ask_id: Option<i64>,
    #[serde(default)]
    timestamp: Option<u64>,
    #[serde(default)]
    size: Option<Cow<'a, str>>,
    #[serde(default)]
    price: Option<Cow<'a, str>>,
    #[serde(default)]
    maker_fee: Option<i64>,
    #[serde(default)]
    taker_fee: Option<i64>,
}

#[derive(Deserialize)]
struct WsTx<'a> {
    #[serde(default)]
    hash: Option<Cow<'a, str>>,
    #[serde(default)]
    status: Option<i64>,
    #[serde(default)]
    event_info: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct WsEventInfo<'a> {
    #[serde(default)]
    ae: Option<Cow<'a, str>>,
}

struct TxView<'a> {
    hash: Option<&'a str>,
    status: Option<i64>,
    event_info: Option<&'a str>,
    raw: &'a dyn std::fmt::Display,
}

struct OrderView<'a> {
    client_order_index: Option<i64>,
    status: &'a str,
    transaction_time: Option<u64>,
    order_index: Option<i64>,
    filled_base_amount: Option<&'a str>,
    initial_base_amount: Option<&'a str>,
    raw: &'a dyn std::fmt::Display,
}

struct TradeView<'a> {
    market_id: Option<i64>,
    bid_account_id: Option<i64>,
    ask_account_id: Option<i64>,
    is_maker_ask: Option<bool>,
    kind: &'a str,
    trade_id: Option<i64>,
    bid_client_id: Option<i64>,
    ask_client_id: Option<i64>,
    bid_id: Option<i64>,
    ask_id: Option<i64>,
    timestamp: Option<u64>,
    size: &'a str,
    price: Option<&'a str>,
    maker_fee: Option<i64>,
    taker_fee: Option<i64>,
    raw: &'a dyn std::fmt::Display,
}

impl<'a> TradeView<'a> {
    fn from_value(trade: &'a Value) -> Self {
        Self {
            market_id: trade["market_id"].as_i64(),
            bid_account_id: trade["bid_account_id"].as_i64(),
            ask_account_id: trade["ask_account_id"].as_i64(),
            is_maker_ask: trade["is_maker_ask"].as_bool(),
            kind: trade["type"].as_str().unwrap_or("trade"),
            trade_id: trade["trade_id"].as_i64(),
            bid_client_id: trade["bid_client_id"].as_i64(),
            ask_client_id: trade["ask_client_id"].as_i64(),
            bid_id: trade["bid_id"].as_i64(),
            ask_id: trade["ask_id"].as_i64(),
            timestamp: trade["timestamp"].as_u64(),
            size: trade["size"].as_str().unwrap_or_default(),
            price: trade["price"].as_str(),
            maker_fee: trade["maker_fee"].as_i64(),
            taker_fee: trade["taker_fee"].as_i64(),
            raw: trade,
        }
    }
}

/// An explicit empty error confirms success. Missing details only prove
/// nonce consumption and can be refined by a later transaction report.
pub(super) fn application_error(info: Option<&str>) -> Option<Cow<'_, str>> {
    serde_json::from_str::<WsEventInfo<'_>>(info?).ok()?.ae
}

/// Why the sequencer applied a transaction as a no-op, by its error text.
pub(super) fn applied_error_reason(error: &str) -> RejectReason {
    let text = format!("Lighter: {error}");
    let lower = error.to_ascii_lowercase();
    if lower.contains("invalid price") {
        RejectReason::InvalidPrice(text)
    } else if lower.contains("base amount") || lower.contains("order base or quote amount") {
        RejectReason::InvalidSize(text)
    } else if lower.contains("client order index") {
        RejectReason::InvalidOrder(text)
    } else {
        RejectReason::VenueError(text)
    }
}

/// Whether a cancel's error says its order already left the book.
fn is_order_gone(error: &str) -> bool {
    let lower = error.to_ascii_lowercase();
    lower.contains("not an active") || lower.contains("order is inactive")
}

fn decimal_opt(
    text: Option<&str>,
    field: &str,
    raw: &dyn std::fmt::Display,
) -> Result<f64, ExecutionError> {
    text.and_then(|text| text.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .ok_or_else(|| fatal(format!("Lighter trade has no valid {field}: {raw}")))
}
