//! Pure order-state machine for Travix order entry: local validation,
//! tracking, WebSocket update handling, fill/fee reconciliation, and
//! reconnect recovery.

use super::rest::{
    OpenOrderRecord, OrderAck, PlaceOrderBody, UserTradeRecord, value_to_i64, value_to_string,
};
use super::units::MarketUnits;
use crate::recovery::{Action, Fill, Order, driver::size};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{
    InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};

pub(super) mod recovery;

const MAX_REMEMBERED_SETTLED: usize = 2048;

#[derive(Clone, Debug)]
pub(crate) struct TrackedOrder {
    core: Order,
    pub(crate) client_order_id: String,
    pub(crate) venue_order_id: Option<String>,
    pub(crate) post_only: bool,
    terminal_at: Option<Stamp>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct WsOrderResult {
    pub(crate) events: Vec<VenueEvent>,
    /// True when the WS update indicates a partial or full fill and the worker
    /// should query `GET /api/v1/order/trades` for exact fill IDs and fees.
    pub(crate) needs_trade_sync: bool,
    /// The stream confirmed closure but only history can supply the final size.
    pub(crate) needs_recovery: bool,
}

impl TrackedOrder {
    fn observe_fills(&mut self, update: &WsOrderUpdate, step: f64) -> Result<bool, ExecutionError> {
        let status = update.normalized_status();
        let terminal = matches!(
            status,
            Some(OrderStatusCode::Filled | OrderStatusCode::Canceled)
        );
        let steps = if status == Some(OrderStatusCode::Filled) {
            Some(self.core.quantity)
        } else {
            update
                .filled_qty()?
                .map(|qty| size(qty, step))
                .transpose()?
        };
        if let Some(steps) = steps {
            self.core
                .fills
                .observe(self.core.quantity, steps, terminal)
                .map_err(ExecutionError::new)?;
        }
        Ok(self.core.fills.missing())
    }

    fn needs_accounting(&self) -> bool {
        !self.core.accounted()
    }
}

pub(crate) struct TravixOrders {
    instrument: InstrumentId,
    venue_symbol: String,
    pair_id: i64,
    units: MarketUnits,
    leverage: u32,
    margin_type: u8,
    session_tag: u64,
    next_client_seq: u64,
    expected_position: f64,
    active: HashMap<InternalOrderId, TrackedOrder>,
    by_venue_id: HashMap<String, InternalOrderId>,
    by_client_id: HashMap<String, InternalOrderId>,
    /// Recently settled venue orders keyed by venue_order_id so late fills
    /// arriving after cancel/expiry still emit `OrderEvent::Filled` and update
    /// `expected_position`.
    settled_orders: HashMap<String, TrackedOrder>,
    settled_order_queue: VecDeque<String>,
    /// [`UserTradeRecord::dedupe_key`] of every trade already processed
    /// (including pre-existing trades at startup).
    seen_trades: HashSet<String>,
    /// Trades on an unknown order that a submit still awaiting its reply may
    /// explain, with the submits outstanding when each was first read.
    unowned_trades: HashMap<String, Vec<InternalOrderId>>,
}

impl TravixOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        venue_symbol: String,
        pair_id: i64,
        units: MarketUnits,
        leverage: u32,
        margin_type: u8,
        session_tag: u64,
        starting_position: f64,
        preexisting_trades: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            instrument,
            venue_symbol,
            pair_id,
            units,
            leverage,
            margin_type,
            session_tag,
            next_client_seq: 1,
            expected_position: starting_position,
            active: HashMap::new(),
            by_venue_id: HashMap::new(),
            by_client_id: HashMap::new(),
            settled_orders: HashMap::new(),
            settled_order_queue: VecDeque::new(),
            seen_trades: preexisting_trades.into_iter().collect(),
            unowned_trades: HashMap::new(),
        }
    }

    pub(crate) fn pair_id(&self) -> i64 {
        self.pair_id
    }

    pub(crate) fn venue_symbol(&self) -> &str {
        &self.venue_symbol
    }

    /// Venue order IDs of all active orders that have an exchange-assigned ID,
    /// for shutdown/fatal cancellation.
    pub(crate) fn active_venue_order_ids(&self) -> Vec<(InternalOrderId, String)> {
        self.active
            .values()
            .filter_map(|o| {
                o.venue_order_id
                    .as_ref()
                    .map(|vid| (o.core.id.clone(), vid.clone()))
            })
            .collect()
    }

    pub(crate) fn prepare_submit(
        &mut self,
        request: &SubmitOrderRequest,
    ) -> Result<PlaceOrderBody, RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "instrument {} does not match Travix venue instrument {}",
                request.instrument, self.instrument
            )));
        }
        if request.order_type != OrderType::Limit && request.time_in_force != TimeInForce::Ioc {
            return Err(RejectReason::InvalidOrder(format!(
                "Travix adapter supports Limit orders only, got {:?}",
                request.order_type
            )));
        }
        if request.post_only && request.time_in_force == TimeInForce::Ioc {
            return Err(RejectReason::InvalidOrder(
                "Travix does not allow post_only with IOC".to_string(),
            ));
        }
        if self.active.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate internal_order_id {}",
                request.internal_order_id
            )));
        }

        let price_str = self.units.format_price(request.price)?;
        let qty_str = self.units.format_quantity(request.quantity)?;
        self.units
            .check_min_notional(request.price, request.quantity)?;

        let seq = self.next_client_seq;
        self.next_client_seq += 1;
        let client_order_id = format!("monte-{:x}-{seq}", self.session_tag);
        let idempotency_key = client_order_id.clone();

        let side_code = match request.side {
            Side::Buy => 1,
            Side::Sell => 2,
        };
        let time_in_force = if request.post_only {
            4 // Post-Only
        } else {
            match request.time_in_force {
                TimeInForce::Gtc => 1,
                TimeInForce::Ioc => 2,
            }
        };

        let tracked = TrackedOrder {
            core: Order::submitted(request, self.units.quantity_step.value())?,
            client_order_id: client_order_id.clone(),
            venue_order_id: None,
            post_only: request.post_only,
            terminal_at: None,
        };
        self.by_client_id
            .insert(client_order_id.clone(), request.internal_order_id.clone());
        self.active
            .insert(request.internal_order_id.clone(), tracked);

        Ok(PlaceOrderBody {
            pair_name: self.venue_symbol.clone(),
            side: side_code,
            is_market: false,
            price: price_str,
            quantity: qty_str,
            lever: self.leverage,
            margin_type: self.margin_type,
            time_in_force,
            idempotency_key,
            client_order_id,
            reduce_only: false,
        })
    }

    pub(crate) fn on_submit_ack(
        &mut self,
        internal_order_id: &InternalOrderId,
        ack: &OrderAck,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(order) = self.active.get_mut(internal_order_id) else {
            return Ok(Vec::new());
        };
        let venue_id = if !ack.order_id.is_empty() {
            ack.order_id.clone()
        } else if let Some(existing) = order.venue_order_id.clone() {
            existing
        } else {
            order.client_order_id.clone()
        };
        // The private stream can name the order before this reply does.
        if order
            .venue_order_id
            .as_ref()
            .is_some_and(|old| *old != venue_id)
        {
            return Err(ExecutionError::new("conflicting Travix order identity"));
        }
        order.venue_order_id = Some(venue_id.clone());
        self.by_venue_id
            .insert(venue_id.clone(), internal_order_id.clone());

        let mut actions = vec![];
        order
            .core
            .accept(&venue_id.into(), &mut actions)
            .map_err(ExecutionError::new)?;
        actions
            .into_iter()
            .map(|a| a.order_event(Stamp::Local(now), retry_reason))
            .collect()
    }

    /// `Err` if the venue has already reported the refused order, so only a
    /// fresh read can say what happened to it.
    pub(crate) fn on_submit_reject(
        &mut self,
        internal_order_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, String> {
        let Some(order) = self.active.get_mut(internal_order_id) else {
            // The private stream already ended this order.
            return Ok(Vec::new());
        };
        if order.venue_order_id.is_some() {
            return Err(format!(
                "Travix refused a submit it had reported ({reason})"
            ));
        }
        order.core.state = crate::recovery::OrderState::Rejected;
        self.remove_order(internal_order_id);
        Ok(vec![VenueEvent::local(OrderEvent::Rejected {
            timestamp: now,
            internal_order_id: internal_order_id.clone(),
            reason,
            transaction_hash: None,
        })])
    }

    pub(crate) fn prepare_cancel(
        &mut self,
        request: &CancelOrderRequest,
    ) -> Result<(String, i64), RejectReason> {
        let Some(order) = self.active.get_mut(&request.internal_order_id) else {
            return Err(RejectReason::OrderNotLive(format!(
                "order {} is not active on Travix",
                request.internal_order_id
            )));
        };
        let Some(venue_id) = order.venue_order_id.clone() else {
            return Err(RejectReason::InvalidOrder(format!(
                "order {} has no Travix order_id yet (cancel before ack unsupported)",
                request.internal_order_id
            )));
        };
        order.core.cancel_pending = true;
        Ok((venue_id, self.pair_id))
    }

    pub(crate) fn on_cancel_reject(
        &mut self,
        internal_order_id: &InternalOrderId,
        reason: RejectReason,
        now: Timestamp,
    ) -> Vec<VenueEvent> {
        // The private stream can end the order before this reply. That report
        // answers the cancel, now or once the last fill is read.
        let Some(order) = self
            .active
            .get_mut(internal_order_id)
            .filter(|o| o.core.active())
        else {
            return Vec::new();
        };
        order.core.cancel_pending = false;
        vec![VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: internal_order_id.clone(),
            reason,
            transaction_hash: None,
        })]
    }

    fn matches_market(&self, update: &WsOrderUpdate) -> bool {
        update.pair_id.is_none_or(|pair| pair == self.pair_id)
            && update
                .pair_name
                .as_deref()
                .is_none_or(|name| name.is_empty() || name.eq_ignore_ascii_case(&self.venue_symbol))
    }

    // REST and the socket may each supply the first venue ID after a lost ack.
    // Validate both directions before recording it for client-less fills.
    fn bind(
        &mut self,
        venue: &str,
        client: Option<&str>,
    ) -> Result<Option<&mut TrackedOrder>, ExecutionError> {
        let client = client.filter(|id| !id.is_empty());
        let by_client = client.and_then(|id| self.by_client_id.get(id));
        if let Some(order) = self.settled_orders.get_mut(venue) {
            if client.is_some_and(|cid| cid != order.client_order_id) {
                return Err(ExecutionError::new(
                    "conflicting Travix settled order identity",
                ));
            }
            return Ok(Some(order));
        }
        let Some(id) = self.by_venue_id.get(venue).or(by_client).cloned() else {
            return Ok(None);
        };
        let order = self.active.get_mut(&id).expect("indexed active order");
        if venue.is_empty()
            || client.is_some_and(|cid| cid != order.client_order_id)
            || order
                .venue_order_id
                .as_deref()
                .is_some_and(|old| old != venue)
        {
            return Err(ExecutionError::new("conflicting Travix order identity"));
        }
        if order.venue_order_id.is_none() {
            order.venue_order_id = Some(venue.to_owned());
            self.by_venue_id.insert(venue.to_owned(), id);
        }
        Ok(Some(order))
    }

    pub(crate) fn on_ws_order_update(
        &mut self,
        update: &WsOrderUpdate,
        now: Timestamp,
    ) -> Result<WsOrderResult, ExecutionError> {
        if !self.matches_market(update) {
            return Ok(WsOrderResult::default());
        }

        let venue_id = update.order_id_str();
        let client_id = update.client_order_id.as_deref().unwrap_or("");
        let internal_id = self
            .bind(&venue_id, Some(client_id))?
            .map(|order| order.core.id.clone())
            .filter(|id| self.active.contains_key(id));

        let status = update.normalized_status();
        let Some(internal_id) = internal_id else {
            if let Some(order) = self.settled_orders.get_mut(&venue_id) {
                return Ok(WsOrderResult {
                    needs_trade_sync: order
                        .observe_fills(update, self.units.quantity_step.value())?,
                    ..Default::default()
                });
            }
            if matches!(
                status,
                Some(OrderStatusCode::Partial | OrderStatusCode::Filled)
            ) {
                return Err(ExecutionError::new(format!(
                    "Travix reported fill on unknown order {venue_id} (client_order_id={client_id})"
                )));
            }
            return Ok(WsOrderResult::default());
        };

        let stamp = Stamp::from_ms(
            update.updated_at_ms().or_else(|| update.created_at_ms()),
            now,
        );
        let mut result = WsOrderResult::default();

        if let Some(order) = self.active.get_mut(&internal_id) {
            result.needs_trade_sync = order
                .observe_fills(update, self.units.quantity_step.value())?
                || matches!(
                    status,
                    Some(OrderStatusCode::Partial | OrderStatusCode::Filled)
                );
            let mut actions = vec![];
            if matches!(
                status,
                Some(OrderStatusCode::Canceled | OrderStatusCode::Filled)
            ) {
                order.terminal_at.get_or_insert(stamp);
                let total = order.core.fills.total();
                order
                    .core
                    .close(&venue_id.into(), total, &mut actions)
                    .map_err(ExecutionError::new)?;
                result.needs_recovery = total.is_none();
            }
            for action in actions {
                result.events.push(action.order_event(stamp, retry_reason)?);
            }
            if order.core.accounted() {
                self.remove_order(&internal_id);
            }
        }
        Ok(result)
    }

    pub(crate) fn on_ws_position_update(
        &self,
        update: &WsPositionUpdate,
    ) -> Result<(), ExecutionError> {
        if update.ws_event.as_deref() == Some("position_liquidated") {
            return Err(ExecutionError::new(format!(
                "Travix position liquidated on pair {}",
                update.pair_name.as_deref().unwrap_or(&self.venue_symbol)
            )));
        }
        Ok(())
    }

    fn sorted_trades<'a>(
        &self,
        trades: impl IntoIterator<Item = &'a UserTradeRecord>,
    ) -> Vec<&'a UserTradeRecord> {
        let mut sorted: Vec<&UserTradeRecord> = trades
            .into_iter()
            .filter(|t| {
                t.pair_name.is_empty() || t.pair_name.eq_ignore_ascii_case(&self.venue_symbol)
            })
            .collect();
        sorted.sort_by_key(|t| {
            (
                t.created_at_ms().unwrap_or(0),
                t.order_id_str(),
                t.trade_id_str(),
            )
        });

        sorted
    }

    /// Process fills from `GET /api/v1/order/trades`. Any fill for an order
    /// this strategy did not place is fatal, as is a trade with no usable ID.
    /// A trade that an unanswered submit may explain waits for that answer.
    /// On an error, `events` still holds the fills already counted.
    pub(crate) fn apply_trades(
        &mut self,
        trades: &[UserTradeRecord],
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let sorted = self.sorted_trades(trades);
        for trade in sorted {
            let key = trade.dedupe_key().map_err(ExecutionError::new)?;
            if self.seen_trades.contains(&key) {
                continue;
            }
            let venue_order_id = trade.order_id_str();
            if self
                .bind(&venue_order_id, trade.client_order_id.as_deref())?
                .is_none()
                && self.may_be_unanswered(&key)
            {
                continue;
            }
            self.unowned_trades.remove(&key);
            let active_internal = self.by_venue_id.get(&venue_order_id).cloned();
            let quantity = parse_quantity(&trade.quantity)?;
            // Active and recently closed orders use the same cumulative fill
            // accounting. A REST page boundary never implies a final fill.
            let order = match &active_internal {
                Some(id) => self.active.get_mut(id),
                None => self.settled_orders.get_mut(&venue_order_id),
            }
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "Travix fill {} belongs to unknown order {venue_order_id}",
                    trade.trade_id_str()
                ))
            })?;
            let internal_id = order.core.id.clone();
            let mut actions = vec![];
            let fill = Fill {
                order: internal_id.clone(),
                venue: venue_order_id.into(),
                trade: key,
                quantity: size(quantity, self.units.quantity_step.value())?,
            };
            order
                .core
                .execute(&fill, &mut actions)
                .map_err(ExecutionError::new)?;
            let left = order.core.fills.executed() == order.core.quantity;
            let done = order.core.accounted();
            let terminal = order.terminal_at.unwrap_or(Stamp::Local(now));
            for action in actions {
                events.push(match action {
                    Action::Filled(_) => self.publish_trade(trade, now, left)?,
                    Action::Accepted(..) => action
                        .order_event(Stamp::from_ms(trade.created_at_ms(), now), retry_reason)?,
                    _ => action.order_event(terminal, retry_reason)?,
                });
            }
            if done {
                self.remove_order(&internal_id);
            }
        }
        Ok(())
    }

    /// Whether a submit that was unanswered when trade `key` was first read
    /// still is. A later submit cannot have caused the trade.
    fn may_be_unanswered(&mut self, key: &str) -> bool {
        let unanswered = |order: &TrackedOrder| order.venue_order_id.is_none();
        let active = &self.active;
        let candidates = self
            .unowned_trades
            .entry(key.to_owned())
            .or_insert_with(|| {
                let orders = active.values().filter(|order| unanswered(order));
                orders.map(|order| order.core.id.clone()).collect()
            });
        candidates
            .iter()
            .any(|id| active.get(id).is_some_and(unanswered))
    }

    /// Recovery reads every trade again and resolves each submit itself.
    pub(crate) fn forget_unowned_trades(&mut self) {
        self.unowned_trades.clear();
    }

    /// Whether a trade is waiting for its submit to be answered.
    pub(crate) fn holds_trades(&self) -> bool {
        !self.unowned_trades.is_empty()
    }

    fn publish_trade(
        &mut self,
        trade: &UserTradeRecord,
        now: Timestamp,
        left_book: bool,
    ) -> Result<VenueEvent, ExecutionError> {
        let key = trade.dedupe_key().map_err(ExecutionError::new)?;
        let venue = trade.order_id_str();
        let price: f64 = trade
            .price
            .parse()
            .map_err(|_| ExecutionError::new("invalid Travix fill price"))?;
        let quantity = parse_quantity(&trade.quantity)?;
        if !price.is_finite() || price <= 0. || quantity <= 0. {
            return Err(ExecutionError::new("invalid Travix fill price or quantity"));
        }
        let order = self
            .by_venue_id
            .get(&venue)
            .and_then(|id| self.active.get(id))
            .or_else(|| self.settled_orders.get(&venue))
            .ok_or_else(|| ExecutionError::new("missing Travix fill owner"))?;
        let internal_id = order.core.id.clone();
        self.seen_trades.insert(key);
        let side = order.core.side;
        self.expected_position += match side {
            Side::Buy => quantity,
            Side::Sell => -quantity,
        };
        let liquidity = match trade.is_maker {
            Some(true) => FillLiquidity::Passive,
            Some(false) => FillLiquidity::Aggressive,
            None if order.post_only => FillLiquidity::Passive,
            None => FillLiquidity::Unknown,
        };
        let stamp = Stamp::from_ms(trade.created_at_ms(), now);
        let fee_quote = trade.net_fee_quote();
        Ok(stamp.event(OrderEvent::Filled {
            timestamp: stamp.timestamp(),
            internal_order_id: internal_id,
            fill_id: trade.trade_id_str(),
            liquidity,
            side,
            price,
            quantity,
            fee_quote,
            transaction_hash: None,
            left_book,
        }))
    }

    pub(crate) fn has_unresolved_submit(&self) -> bool {
        // A partial trade identifies the order but cannot settle the remainder.
        self.active
            .values()
            .any(|order| order.core.venue().is_none())
    }

    pub(crate) fn has_missing_fills(&self) -> bool {
        self.active
            .values()
            .chain(self.settled_orders.values())
            .any(|order| order.core.fills.missing())
    }

    #[cfg(test)]
    pub(crate) fn check_position(&self, actual_position: f64) -> Result<(), ExecutionError> {
        // A stale position or offsetting trades can mask missing executions.
        if self.has_missing_fills() {
            return Err(ExecutionError::new("Travix trades behind reported fills"));
        }
        let tolerance = (self.units.quantity_step.value() * 0.5).max(1e-8);
        if (actual_position - self.expected_position).abs() > tolerance {
            return Err(ExecutionError::new(format!(
                "Travix position mismatch on {}: venue reports {actual_position}, fills explain {}",
                self.venue_symbol, self.expected_position
            )));
        }
        Ok(())
    }

    fn remove_order(&mut self, internal_order_id: &InternalOrderId) {
        if let Some(removed) = self.active.remove(internal_order_id) {
            self.by_client_id.remove(&removed.client_order_id);
            if let Some(vid) = removed.venue_order_id.clone() {
                self.by_venue_id.remove(&vid);
                if self.settled_orders.insert(vid.clone(), removed).is_none() {
                    self.settled_order_queue.push_back(vid);
                }
                // Never evict the evidence for a fill still missing from REST.
                if self.settled_order_queue.len() > MAX_REMEMBERED_SETTLED
                    && let Some(index) = self
                        .settled_order_queue
                        .iter()
                        .position(|id| !self.settled_orders[id].needs_accounting())
                    && let Some(oldest) = self.settled_order_queue.remove(index)
                {
                    self.settled_orders.remove(&oldest);
                }
            }
        }
    }
}

fn retry_reason() -> RejectReason {
    RejectReason::NotSent("order still open after reconnect".into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderStatusCode {
    Pending,
    Partial,
    Filled,
    Canceled,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct WsOrderUpdate {
    #[serde(default, alias = "orderId", alias = "entrust_id")]
    pub(crate) order_id: Option<serde_json::Value>,
    #[serde(default, alias = "clientOrderId")]
    pub(crate) client_order_id: Option<String>,
    #[serde(
        default,
        alias = "pairId",
        alias = "contract_pair_id",
        alias = "contractPairId"
    )]
    pub(crate) pair_id: Option<i64>,
    #[serde(default, alias = "pairName")]
    pub(crate) pair_name: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<serde_json::Value>,
    #[serde(
        default,
        alias = "filled_qty",
        alias = "filledQty",
        alias = "filledQuantity"
    )]
    pub(crate) filled_quantity: Option<String>,
    #[serde(default, alias = "createdAt")]
    pub(crate) created_at: Option<serde_json::Value>,
    #[serde(default, alias = "updatedAt")]
    pub(crate) updated_at: Option<serde_json::Value>,
}

fn parse_quantity(raw: &str) -> Result<f64, ExecutionError> {
    raw.parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .ok_or_else(|| ExecutionError::new("invalid Travix quantity"))
}

impl WsOrderUpdate {
    pub(crate) fn order_id_str(&self) -> String {
        self.order_id
            .as_ref()
            .map(value_to_string)
            .unwrap_or_default()
    }

    fn filled_qty(&self) -> Result<Option<f64>, ExecutionError> {
        self.filled_quantity
            .as_deref()
            .map(parse_quantity)
            .transpose()
    }

    pub(crate) fn created_at_ms(&self) -> Option<u64> {
        self.created_at
            .as_ref()
            .and_then(value_to_i64)
            .and_then(|v| u64::try_from(v).ok())
    }

    pub(crate) fn updated_at_ms(&self) -> Option<u64> {
        self.updated_at
            .as_ref()
            .and_then(value_to_i64)
            .and_then(|v| u64::try_from(v).ok())
    }

    pub(crate) fn normalized_status(&self) -> Option<OrderStatusCode> {
        let val = self.status.as_ref()?;
        if let Some(n) = val.as_i64() {
            return match n {
                0 => Some(OrderStatusCode::Pending),
                1 => Some(OrderStatusCode::Partial),
                2 => Some(OrderStatusCode::Filled),
                3 => Some(OrderStatusCode::Canceled),
                _ => None,
            };
        }
        if let Some(s) = val.as_str() {
            let upper = s.trim().to_ascii_uppercase();
            if let Ok(n) = upper.parse::<i64>() {
                return match n {
                    0 => Some(OrderStatusCode::Pending),
                    1 => Some(OrderStatusCode::Partial),
                    2 => Some(OrderStatusCode::Filled),
                    3 => Some(OrderStatusCode::Canceled),
                    _ => None,
                };
            }
            return match upper.as_str() {
                "PENDING"
                | "ORDER_STATUS_PENDING"
                | "NEW"
                | "ORDER_STATUS_NEW"
                | "OPEN"
                | "ORDER_STATUS_OPEN" => Some(OrderStatusCode::Pending),
                "PARTIAL"
                | "ORDER_STATUS_PARTIAL"
                | "PARTIALLY_FILLED"
                | "ORDER_STATUS_PARTIALLY_FILLED" => Some(OrderStatusCode::Partial),
                "FILLED" | "ORDER_STATUS_FILLED" => Some(OrderStatusCode::Filled),
                "CANCELED" | "CANCELLED" | "ORDER_STATUS_CANCELED" | "ORDER_STATUS_CANCELLED" => {
                    Some(OrderStatusCode::Canceled)
                }
                _ => None,
            };
        }
        None
    }
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct WsPositionUpdate {
    #[serde(default)]
    pub(crate) ws_event: Option<String>,
    #[serde(default, alias = "pairName")]
    pub(crate) pair_name: Option<String>,
}
