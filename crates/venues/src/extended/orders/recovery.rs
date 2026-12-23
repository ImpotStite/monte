//! Extended wire evidence and execution of RecoveryManager decisions.
//! Keep the wire records for timestamps, rejection reasons, fees and liquidity.
//! Only actions from a validated batch can publish events.
use super::*;
use crate::extended::account::{RecoveryUpdates, Snapshot as Read};
use crate::recovery::{
    Action, CancelOutcome, Config, Fill, Input, Order, OrderState, Policy, RecoveryManager, Reply,
    Snapshot, Status, Step,
};
use crate::worker::{WorkerOutput, now_timestamp_ns};
use tokio::time::Instant;

pub(in crate::extended) struct Recovery {
    manager: RecoveryManager,
    wire: Wire,
    start: Instant,
    token: u64,
    pub(in crate::extended) step: Option<Step>,
}

#[derive(Default)]
struct Wire {
    reports: HashMap<InternalOrderId, WsOrder>,
    trades: HashMap<String, WsTrade>,
}

fn units(value: f64, step: f64) -> Result<i128, ExecutionError> {
    let scaled = value / step;
    if !scaled.is_finite()
        || scaled.abs() >= (1_u64 << 53) as f64
        || (scaled - scaled.round()).abs() > 1e-5
    {
        return Err(ExecutionError::new(format!(
            "off-grid Extended size {value}"
        )));
    }
    Ok(scaled.round() as i128)
}

fn size(value: f64, step: f64) -> Result<u64, ExecutionError> {
    units(value, step)?
        .try_into()
        .map_err(|_| ExecutionError::new("negative Extended size"))
}

impl Recovery {
    pub(in crate::extended) fn start(
        tracker: &OrderTracker,
        position: f64,
        deadline: Instant,
    ) -> Result<Self, ExecutionError> {
        let mut orders = Vec::new();
        for (id, order) in &tracker.orders {
            if order.terminal
                && !order.awaiting_final_qty
                && order.filled_through(order.reported_filled_qty, tracker.size_step)
            {
                continue;
            }
            let state = if order.accepted || order.terminal {
                let venue = order
                    .venue_id
                    .ok_or_else(|| ExecutionError::new("missing Extended venue ID"))?;
                let venue = venue.to_string().into();
                if order.terminal {
                    OrderState::Closed {
                        venue,
                        total: if order.awaiting_final_qty {
                            None
                        } else {
                            Some(size(order.reported_filled_qty, tracker.size_step)?)
                        },
                        published: true,
                    }
                } else {
                    OrderState::Accepted(venue)
                }
            } else {
                OrderState::Uncertain
            };
            orders.push(Order {
                id: id.clone(),
                side: order.side,
                quantity: size(order.qty, tracker.size_step)?,
                filled: size(order.filled_qty, tracker.size_step)?,
                state,
                cancel_pending: order.cancel_requested,
                key: 0,
                ioc: order.ioc,
            });
        }
        let start = Instant::now();
        let limit = deadline.saturating_duration_since(start).as_nanos() as u64;
        let config = Config {
            policy: Policy::Keep,
            rearm: true,
            reconnect_ns: limit,
            settle_ns: limit,
        };
        // Prior IDs stay in the session tracker, including startup history.
        let (manager, actions) = RecoveryManager::start(
            config,
            0,
            units(position, tracker.size_step)?,
            orders,
            Vec::new(),
        );
        let mut recovery = Self {
            manager,
            wire: Wire::default(),
            start,
            token: 0,
            step: None,
        };
        recovery.control(actions)?;
        Ok(recovery)
    }

    // Keep never sweeps on a successful reconnect. Errors propagate to the
    // worker's single fatal path, which attempts massCancel even on timeout.
    fn control(&mut self, mut actions: Vec<Action>) -> Result<Vec<Action>, ExecutionError> {
        match actions.pop() {
            Some(Action::Request(token, step)) => {
                self.token = token;
                self.step = Some(step);
            }
            Some(Action::Resume) => self.step = None,
            Some(Action::Stop(reason)) => {
                return Err(ExecutionError::new(format!("Extended recovery: {reason}")));
            }
            other => {
                return Err(ExecutionError::new(format!(
                    "unexpected Extended recovery action: {other:?}"
                )));
            }
        }
        Ok(actions)
    }

    fn apply(&mut self, input: Input) -> Result<Vec<Action>, ExecutionError> {
        let actions = self
            .manager
            .apply(self.start.elapsed().as_nanos() as u64, input);
        self.control(actions)
    }

    pub(in crate::extended) fn lost(&mut self) -> Result<(), ExecutionError> {
        self.apply(Input::Lost)?;
        Ok(())
    }

    pub(in crate::extended) fn invalidate(&mut self) -> Result<(), ExecutionError> {
        self.apply(Input::AccountChanged)?;
        Ok(())
    }

    pub(in crate::extended) fn reply(
        &mut self,
        reply: Reply,
        tracker: &mut OrderTracker,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let actions = self.apply(Input::Reply(self.token, reply))?;
        tracker.publish(actions, &mut self.wire, output)
    }

    pub(in crate::extended) fn position(
        &mut self,
        position: f64,
        tracker: &mut OrderTracker,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        self.reply(
            Reply::Position(units(position, tracker.size_step)?),
            tracker,
            output,
        )
    }

    pub(in crate::extended) fn reconcile(
        &mut self,
        tracker: &mut OrderTracker,
        mut read: Read,
        updates: &mut RecoveryUpdates,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        tracker.remember_reports(std::mem::take(&mut updates.orders))?;
        read.trades.append(&mut updates.trades);
        let snapshot = tracker.evidence(read, &self.manager, &mut self.wire)?;
        let actions = self.apply(Input::Reply(self.token, Reply::Orders(snapshot)))?;
        tracker.publish(actions, &mut self.wire, output)
    }
}

impl OrderTracker {
    // Save acceptance before awaiting history/trades. The returned list is
    // fresh only if this entire read completes on the same socket.
    pub(in crate::extended) fn remember_open(
        &mut self,
        reports: Vec<WsOrder>,
    ) -> Result<Vec<InternalOrderId>, ExecutionError> {
        let mut open = Vec::with_capacity(reports.len());
        for msg in &reports {
            msg.check_account_status()?;
            let id = self
                .external_to_internal
                .get(&msg.external_id)
                .ok_or_else(|| ExecutionError::new("unmanaged Extended open order"))?;
            let order = &self.orders[id];
            if msg.market != self.market
                || !matches!(
                    msg.status.as_str(),
                    "NEW" | "PARTIALLY_FILLED" | "UNTRIGGERED"
                )
                || (order.terminal && (!order.accepted || order.venue_id != Some(msg.id)))
            {
                return Err(ExecutionError::new("unexpected Extended open order"));
            }
            open.push(id.clone());
        }
        self.remember_reports(reports)?;
        Ok(open)
    }

    fn evidence(
        &mut self,
        mut read: Read,
        manager: &RecoveryManager,
        wire: &mut Wire,
    ) -> Result<Snapshot, ExecutionError> {
        let mut snapshot = Snapshot {
            book_empty: Some(read.open.is_empty()),
            ..Snapshot::default()
        };
        let mut incoming = HashMap::new();
        read.trades.sort_by_key(|t| t.id);
        for trade in read.trades {
            let key = trade.id.to_string();
            let seen = self.seen_trade_ids.contains(&trade.id);
            if seen && !manager.tracks_trade(&key) {
                continue;
            }
            trade.check_account_status()?;
            if trade.market != self.market {
                continue;
            }
            let (_, qty, _, side) = trade.details()?;
            let id = self.trade_owner(&trade, side)?;
            snapshot.fills.push(Fill {
                order: id.clone(),
                venue: trade.order_id.to_string().into(),
                trade: key.clone(),
                quantity: size(qty, self.size_step)?,
            });
            if !seen
                && let std::collections::hash_map::Entry::Vacant(entry) = wire.trades.entry(key)
            {
                *incoming.entry(id.clone()).or_insert(0.0) += qty;
                entry.insert(trade);
            }
        }
        snapshot.history_complete = !self.needs_fill_replay(&incoming);
        for id in read.open {
            if !manager.tracks_order(&id) {
                // A validated, already accounted closure predates this episode.
                // The book is stale even if other orders are genuinely resting.
                snapshot.book_empty = None;
                continue;
            }
            let venue = self.orders[&id].venue_id.expect("indexed open order");
            snapshot
                .orders
                .push((id, Status::Open(venue.to_string().into())));
        }
        for msg in std::mem::take(&mut self.pending_reports) {
            let id = &self.external_to_internal[&msg.external_id];
            if !manager.tracks_order(id) {
                continue;
            }
            let order = &self.orders[id];
            let venue = msg.id.to_string().into();
            let status = match msg.status.as_str() {
                "NEW" | "PARTIALLY_FILLED" | "UNTRIGGERED" => Status::Accepted(venue),
                "REJECTED" => Status::Rejected,
                "CANCELLED" if msg.status_reason.as_deref() == Some("POST_ONLY_FAILED") => {
                    Status::Rejected
                }
                "FILLED" => Status::Closed(venue, Some(size(order.qty, self.size_step)?)),
                "CANCELLED" | "EXPIRED" => {
                    let total = msg
                        .filled_qty
                        .as_deref()
                        .map(|raw| {
                            let qty = raw.parse().map_err(|_| {
                                ExecutionError::new("invalid final Extended quantity")
                            })?;
                            if qty < order.reported_filled_qty {
                                return Err(ExecutionError::new(
                                    "inconsistent Extended terminal quantity",
                                ));
                            }
                            size(qty, self.size_step)
                        })
                        .transpose()?;
                    Status::Closed(venue, total)
                }
                _ => return Err(ExecutionError::new("unknown Extended order status")),
            };
            // Wire metadata is only for publishing. Every observation reaches
            // the ledger, including contradictory outcomes for the same ID.
            if matches!(status, Status::Accepted(_)) {
                wire.reports.entry(id.clone()).or_insert(msg);
            } else {
                wire.reports.insert(id.clone(), msg);
            }
            snapshot.orders.push((id.clone(), status));
        }
        Ok(snapshot)
    }

    fn publish(
        &mut self,
        actions: Vec<Action>,
        wire: &mut Wire,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let now = now_timestamp_ns();
        let mut events = Vec::new();
        let mut actions = actions.into_iter().peekable();
        while let Some(action) = actions.next() {
            let id = match &action {
                Action::Filled(fill) => {
                    let trade = wire
                        .trades
                        .remove(&fill.trade)
                        .ok_or_else(|| ExecutionError::new("missing Extended fill"))?;
                    events.extend(self.on_trade_update(&trade, now)?);
                    continue;
                }
                Action::Accepted(id, _)
                | Action::Rejected(id)
                | Action::Expired(id)
                | Action::Cancel(id, _) => id.clone(),
                other => {
                    return Err(ExecutionError::new(format!(
                        "unexpected Extended decision: {other:?}"
                    )));
                }
            };
            let order = self
                .orders
                .get_mut(&id)
                .ok_or_else(|| ExecutionError::new("missing Extended recovery order"))?;
            let report = wire.reports.get(&id);
            // The ledger emits a trade-inferred acceptance immediately before
            // its fill, even when a later terminal report is in the same batch.
            let inferred = match (&action, actions.peek()) {
                (Action::Accepted(..), Some(Action::Filled(fill))) if fill.order == id => {
                    wire.trades.get(&fill.trade).map(|trade| trade.created_time)
                }
                _ => None,
            };
            let stamp = Stamp::from_ms(
                inferred.or_else(|| report.and_then(|msg| msg.updated_time.or(msg.created_time))),
                now,
            );
            let timestamp = stamp.timestamp();
            let transaction_hash = None;
            let event = match action {
                Action::Accepted(internal_order_id, venue_order_id) => {
                    order.accepted = true;
                    OrderEvent::Accepted {
                        timestamp,
                        internal_order_id,
                        venue_order_id,
                        transaction_hash,
                    }
                }
                Action::Rejected(internal_order_id) => {
                    order.terminal = true;
                    let reason = map_status_reason(
                        report.and_then(|m| m.status_reason.as_deref()),
                        order.is_replace,
                    );
                    OrderEvent::Rejected {
                        timestamp,
                        internal_order_id,
                        reason,
                        transaction_hash,
                    }
                }
                Action::Expired(internal_order_id) => {
                    order.terminal = true;
                    OrderEvent::Expired {
                        timestamp,
                        internal_order_id,
                        transaction_hash,
                    }
                }
                Action::Cancel(internal_order_id, outcome) => {
                    order.cancel_requested = false;
                    match outcome {
                        CancelOutcome::Accepted => {
                            order.terminal = true;
                            OrderEvent::CancelAccepted {
                                timestamp,
                                internal_order_id,
                                transaction_hash,
                            }
                        }
                        CancelOutcome::Retryable | CancelOutcome::PendingFill => {
                            let reason = if outcome == CancelOutcome::PendingFill {
                                RejectReason::OrderAlreadyFilled
                            } else {
                                RejectReason::VenueError("order still open after reconnect".into())
                            };
                            OrderEvent::CancelRejected {
                                timestamp,
                                internal_order_id,
                                reason,
                                transaction_hash,
                            }
                        }
                    }
                }
                _ => unreachable!(),
            };
            events.push(stamp.event(event));
        }
        output.emit_all(events);
        Ok(())
    }
}
