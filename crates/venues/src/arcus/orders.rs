//! The orders this session placed on Arcus, and what its reports say
//! happened to each.
use super::rules::{MarketRules, Quantized};
use super::wire::{FillRow, OrderRow, Outcome};
use crate::live_session::{SessionEnd, disconnected, fatal};
use crate::recovery::{Action, Fill, Order, OrderState};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;
use tokio::time::Instant;

/// How long an order may go without the report it is owed. The venue reports
/// within 200 ms, so by then the report is lost and history must settle it.
#[cfg(not(test))]
const OUTCOME_LIMIT: Duration = Duration::from_secs(5);
#[cfg(test)]
const OUTCOME_LIMIT: Duration = Duration::from_secs(1);
/// How long a finished order and its trades are remembered. Recovery never
/// reads back this far.
const RETENTION: Duration = Duration::from_secs(3_600);

pub(super) struct Tracked {
    pub(super) core: Order,
    client: String,
    pub(super) venue: Option<String>,
    /// A report has shown it resting or traded, so a later `REJECTED` ends it
    /// rather than refusing it.
    seen_live: bool,
    /// Since when it has owed us a report.
    waiting: Option<Instant>,
    pub(super) closed_at: Option<Stamp>,
    retired: bool,
}

impl Tracked {
    fn owed(&self) -> bool {
        let live = self.core.active();
        matches!(self.core.state, OrderState::Uncertain)
            || (live && (self.core.cancel_pending || self.core.ioc))
            || self.core.fills.missing()
            || (!live && !self.core.accounted())
    }
}

/// An Aggressor names IOC as the order type, a limit order as its time in
/// force.
pub(super) fn is_ioc(request: &SubmitOrderRequest) -> bool {
    request.time_in_force == TimeInForce::Ioc || request.order_type == OrderType::Ioc
}

pub(super) struct Orders {
    pub(super) market_id: u32,
    pub(super) rules: MarketRules,
    prefix: String,
    placed: u64,
    pub(super) orders: HashMap<InternalOrderId, Tracked>,
    by_client: HashMap<String, InternalOrderId>,
    by_venue: HashMap<String, InternalOrderId>,
    pub(super) trades: HashSet<String>,
    retired_orders: VecDeque<(Instant, InternalOrderId)>,
    retired_trades: VecDeque<(Instant, String)>,
    /// Reports recovery has read but not yet reconciled.
    pub(super) unreconciled: Vec<(InternalOrderId, OrderRow, Outcome)>,
    /// The starting position plus every fill published, in size steps.
    pub(super) position: i128,
}

fn number(what: &str, text: &str) -> Result<f64, ExecutionError> {
    text.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| ExecutionError::new(format!("invalid Arcus {what} {text:?}")))
}

impl Orders {
    pub(super) fn new(
        market_id: u32,
        rules: MarketRules,
        position: i128,
        seen: Vec<FillRow>,
    ) -> Self {
        let mut orders = Self {
            market_id,
            rules,
            // Unique to this session: the venue refuses a reused ID.
            prefix: format!("monte-{}-", crate::worker::now_timestamp_ns() / 1_000_000),
            placed: 0,
            orders: HashMap::new(),
            by_client: HashMap::new(),
            by_venue: HashMap::new(),
            trades: HashSet::new(),
            retired_orders: VecDeque::new(),
            retired_trades: VecDeque::new(),
            unreconciled: Vec::new(),
            position,
        };
        for fill in seen {
            orders.remember_trade(fill.trade_id);
        }
        orders
    }

    /// Track an order about to be sent. Returns the client ID to send it with.
    pub(super) fn submit(&mut self, request: &SubmitOrderRequest, order: &Quantized) -> String {
        self.placed += 1;
        let client = format!("{}{}", self.prefix, self.placed);
        let id = request.internal_order_id.clone();
        self.by_client.insert(client.clone(), id.clone());
        let ioc = is_ioc(request);
        self.orders.insert(
            id.clone(),
            Tracked {
                core: Order::submitted_lots(id, request.side, order.size_steps, ioc),
                client: client.clone(),
                venue: None,
                seen_live: false,
                waiting: Some(Instant::now()),
                closed_at: None,
                retired: false,
            },
        );
        client
    }

    /// The venue's ID for a live order about to be canceled, or why it cannot
    /// be canceled.
    pub(super) fn cancel(&mut self, id: &InternalOrderId) -> Result<String, RejectReason> {
        let order = self
            .orders
            .get_mut(id)
            .ok_or_else(|| RejectReason::OrderNotLive("no such live Arcus order".into()))?;
        if !order.core.active() {
            // Its last fills may still be on their way.
            return Err(if order.core.fills.total() == Some(order.core.quantity) {
                RejectReason::OrderAlreadyFilled
            } else {
                RejectReason::OrderNotLive("the Arcus order already ended".into())
            });
        }
        let venue = order
            .venue
            .clone()
            .ok_or_else(|| RejectReason::NotSent("Arcus has not accepted the order yet".into()))?;
        order.core.cancel_pending = true;
        self.settle(id);
        Ok(venue)
    }

    /// The venue refused a placement before its matching engine saw it.
    pub(super) fn refuse(&mut self, id: &InternalOrderId) -> Result<bool, ExecutionError> {
        let Some(order) = self.orders.get_mut(id).filter(|order| order.core.active()) else {
            return Ok(false);
        };
        if order.seen_live || order.core.venue().is_some() {
            return Err(ExecutionError::new(
                "Arcus refused an order it had accepted",
            ));
        }
        order.core.fills.reject().map_err(ExecutionError::new)?;
        order.core.state = OrderState::Rejected;
        self.settle(id);
        Ok(true)
    }

    /// The venue refused a cancel. True if the order is still waiting on it.
    pub(super) fn cancel_refused(&mut self, id: &InternalOrderId) -> bool {
        let Some(order) = self.orders.get_mut(id).filter(|order| order.core.active()) else {
            return false;
        };
        let pending = std::mem::take(&mut order.core.cancel_pending);
        self.settle(id);
        pending
    }

    /// Link an order to the venue's ID for it.
    pub(super) fn bind(&mut self, id: &InternalOrderId, venue: &str) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get_mut(id) else {
            return Ok(());
        };
        if order.venue.as_deref().is_some_and(|known| known != venue)
            || self.by_venue.get(venue).is_some_and(|owner| owner != id)
        {
            return Err(ExecutionError::new("conflicting Arcus order IDs"));
        }
        if order.venue.is_none() {
            order.venue = Some(venue.to_owned());
            self.by_venue.insert(venue.to_owned(), id.clone());
        }
        Ok(())
    }

    fn owner(&self, venue: &str, client: &str) -> Option<&InternalOrderId> {
        self.by_client
            .get(client)
            .or_else(|| self.by_venue.get(venue))
    }

    /// Take in a report: which of our orders it is about and what it says.
    /// Reports about other orders are not ours to judge.
    fn read(
        &mut self,
        row: &OrderRow,
    ) -> Result<Option<(InternalOrderId, Outcome)>, ExecutionError> {
        row.check_account()?;
        let Some(id) = self.owner(&row.order_id, &row.client_id).cloned() else {
            return Ok(None);
        };
        if row.order_id.is_empty() || row.market_id != self.market_id {
            return Err(ExecutionError::new(format!(
                "malformed Arcus report on order {id:?}"
            )));
        }
        self.bind(&id, &row.order_id)?;
        let order = self.orders.get_mut(&id).expect("bound to a tracked order");
        let accepted = order.seen_live || order.core.venue().is_some();
        let outcome = row.outcome(order.core.ioc, accepted)?;
        let filled = match (outcome, &row.filled_size) {
            (Outcome::Rejected, _) => {
                order.core.fills.reject().map_err(ExecutionError::new)?;
                return Ok(Some((id, outcome)));
            }
            (Outcome::Filled, _) => order.core.quantity,
            (_, Some(size)) => self.rules.steps(size).map_err(ExecutionError::new)?,
            (_, None) => return Err(ExecutionError::new("Arcus order report has no filledSize")),
        };
        order.seen_live = true;
        order
            .core
            .fills
            .observe(order.core.quantity, filled, outcome != Outcome::Live)
            .map_err(ExecutionError::new)?;
        Ok(Some((id, outcome)))
    }

    /// Keep a report until recovery reconciles it.
    pub(super) fn remember(
        &mut self,
        row: OrderRow,
    ) -> Result<Option<InternalOrderId>, ExecutionError> {
        if row.is_missed_cancel() {
            return Ok(None);
        }
        let Some((id, outcome)) = self.read(&row)? else {
            return Ok(None);
        };
        self.unreconciled.push((id.clone(), row, outcome));
        Ok(Some(id))
    }

    /// Apply a report while trading.
    pub(super) fn on_order(
        &mut self,
        row: &OrderRow,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, SessionEnd> {
        if row.is_missed_cancel() {
            // Expected once the order's own ending has been reported. Without
            // that report, this one says nothing about its fills.
            return match self.by_venue.get(&row.order_id) {
                Some(id) if self.orders[id].core.active() => Err(disconnected(
                    "Arcus found no order to cancel, but never reported its end".into(),
                )),
                _ => Ok(vec![]),
            };
        }
        let Some((id, outcome)) = self.read(row).map_err(fatal)? else {
            return Ok(vec![]);
        };
        let order = self.orders.get_mut(&id).expect("read a tracked order");
        // A late report cannot reopen a finished order.
        if !order.core.active() {
            return Ok(vec![]);
        }
        let stamp = Stamp::from_us(row.updated_at, now);
        let venue = row.order_id.as_str().into();
        let mut actions = vec![];
        let result = match outcome {
            Outcome::Rejected => {
                order.core.state = OrderState::Rejected;
                self.settle(&id);
                return Ok(vec![stamp.event(OrderEvent::Rejected {
                    timestamp: stamp.timestamp(),
                    internal_order_id: id,
                    reason: row.reject_reason(),
                    transaction_hash: None,
                })]);
            }
            Outcome::Live => order.core.accept(&venue, &mut actions),
            Outcome::Filled | Outcome::Closed => {
                order.closed_at = Some(stamp);
                let total = order.core.fills.total();
                order.core.close_live(&venue, total, &mut actions)
            }
        };
        result.map_err(|error| fatal(ExecutionError::new(error)))?;
        self.settle(&id);
        actions
            .into_iter()
            .map(|action| action.order_event(stamp, still_open).map_err(fatal))
            .collect()
    }

    /// Match a fill to its order. A fill on no order of ours means someone
    /// else trades the account.
    pub(super) fn attribute(&mut self, fill: &FillRow) -> Result<Fill, ExecutionError> {
        fill.check_account(self.market_id)?;
        let id = self
            .owner(&fill.order_id, &fill.client_id)
            .cloned()
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "Arcus fill {} is on order {}, which this session did not place",
                    fill.trade_id, fill.order_id
                ))
            })?;
        self.bind(&id, &fill.order_id)?;
        let order = self.orders.get_mut(&id).expect("bound to a tracked order");
        if fill.side()? != order.core.side {
            return Err(ExecutionError::new(format!(
                "Arcus fill {} is on the other side of its order",
                fill.trade_id
            )));
        }
        order.seen_live = true;
        Ok(Fill {
            order: id,
            venue: fill.order_id.as_str().into(),
            trade: fill.trade_id.clone(),
            quantity: self.rules.steps(&fill.size).map_err(ExecutionError::new)?,
        })
    }

    /// Apply a fill while trading.
    pub(super) fn on_fill(
        &mut self,
        row: &FillRow,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.trades.contains(&row.trade_id) {
            return Ok(vec![]);
        }
        let fill = self.attribute(row)?;
        let order = self.orders.get_mut(&fill.order).expect("attributed");
        let mut actions = vec![];
        order
            .core
            .execute_live(&fill, &mut actions)
            .map_err(ExecutionError::new)?;
        let done = order.core.fills.executed() == order.core.quantity;
        let stamp = Stamp::from_us(Some(row.created_at), now);
        let closed = order.closed_at.unwrap_or(stamp);
        self.settle(&fill.order);
        actions
            .into_iter()
            .map(|action| match action {
                Action::Filled(fill) => self.publish_fill(&fill, row, now, done),
                Action::Accepted(..) => action.order_event(stamp, still_open),
                _ => action.order_event(closed, still_open),
            })
            .collect()
    }

    /// The event for a fill, which counts from here on.
    pub(super) fn publish_fill(
        &mut self,
        fill: &Fill,
        row: &FillRow,
        now: Timestamp,
        left_book: bool,
    ) -> Result<VenueEvent, ExecutionError> {
        let price = number("fill price", &row.price)?;
        if price <= 0.0 {
            return Err(ExecutionError::new(format!(
                "invalid Arcus fill price {price}"
            )));
        }
        let liquidity = match row.role.as_str() {
            "MAKER" => FillLiquidity::Passive,
            "TAKER" => FillLiquidity::Aggressive,
            other => {
                return Err(ExecutionError::new(format!(
                    "unknown Arcus fill role {other}"
                )));
            }
        };
        let fee_quote = number("fill fee", &row.fee)?;
        let side = row.side()?;
        let steps = i128::from(fill.quantity);
        self.position += if side == Side::Buy { steps } else { -steps };
        self.remember_trade(row.trade_id.clone());
        let stamp = Stamp::from_us(Some(row.created_at), now);
        Ok(stamp.event(OrderEvent::Filled {
            timestamp: stamp.timestamp(),
            internal_order_id: fill.order.clone(),
            fill_id: row.trade_id.clone(),
            liquidity,
            side,
            price,
            quantity: self.rules.base(steps),
            fee_quote,
            transaction_hash: None,
            left_book,
        }))
    }

    fn remember_trade(&mut self, trade: String) {
        self.retired_trades
            .push_back((Instant::now(), trade.clone()));
        self.trades.insert(trade);
    }

    /// Note whether an order still owes a report after a change to it.
    pub(super) fn settle(&mut self, id: &InternalOrderId) {
        let Some(order) = self.orders.get_mut(id) else {
            return;
        };
        if order.owed() {
            order.waiting.get_or_insert_with(Instant::now);
        } else {
            order.waiting = None;
        }
        if !order.core.active() && order.core.accounted() && !order.retired {
            order.retired = true;
            self.retired_orders.push_back((Instant::now(), id.clone()));
        }
    }

    /// An order whose report is overdue.
    pub(super) fn overdue(&self) -> Option<&InternalOrderId> {
        self.orders
            .iter()
            .find(|(_, order)| {
                order
                    .waiting
                    .is_some_and(|since| since.elapsed() > OUTCOME_LIMIT)
            })
            .map(|(id, _)| id)
    }

    /// How long the longest-waiting order has owed a report.
    pub(super) fn longest_wait(&self) -> Option<Duration> {
        let since = self.orders.values().filter_map(|order| order.waiting).min();
        since.map(|since| since.elapsed())
    }

    /// Some placement may still reach the book.
    pub(super) fn uncertain(&self) -> bool {
        self.orders
            .values()
            .any(|order| matches!(order.core.state, OrderState::Uncertain))
    }

    /// Forget finished orders and trades no report can concern any more.
    pub(super) fn forget_old(&mut self) {
        while let Some((_, id)) = self
            .retired_orders
            .pop_front_if(|(at, _)| at.elapsed() > RETENTION)
        {
            if let Some(order) = self.orders.remove(&id) {
                self.by_client.remove(&order.client);
                if let Some(venue) = order.venue {
                    self.by_venue.remove(&venue);
                }
            }
        }
        while let Some((_, trade)) = self
            .retired_trades
            .pop_front_if(|(at, _)| at.elapsed() > RETENTION)
        {
            self.trades.remove(&trade);
        }
    }
}

pub(super) fn still_open() -> RejectReason {
    RejectReason::VenueError("the Arcus order is still open after reconnecting".into())
}
