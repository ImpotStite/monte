//! Extended wire evidence and execution of RecoveryManager decisions.
//! Keep the wire records for timestamps, rejection reasons, fees and liquidity.
//! Only actions from a validated batch can publish events.
use super::*;
use crate::extended::account::{RecoveryUpdates, Snapshot as Read};
use crate::recovery::{
    Action, CancelOutcome, Fill, Order, OrderState, RecoveryManager, Reply, Snapshot, Status,
    driver::{RecoveryDriver, size, units},
};
use crate::worker::{WorkerOutput, now_timestamp_ns};
use tokio::time::Instant;

pub(in crate::extended) struct Recovery {
    pub(in crate::extended) episode: RecoveryDriver,
    wire: Wire,
}

#[derive(Default)]
struct Wire {
    reports: HashMap<InternalOrderId, WsOrder>,
    trades: HashMap<String, WsTrade>,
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
                && (!order.accepted || order.fills.total().is_some())
                && !order.fills.missing()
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
                fills: order.fills,
                state,
                cancel_pending: order.cancel_requested,
                key: 0,
                ioc: order.ioc,
            });
        }
        Ok(Self {
            episode: RecoveryDriver::keep(
                "Extended",
                units(position, tracker.size_step)?,
                orders,
                deadline,
                true,
            )?,
            wire: Wire::default(),
        })
    }

    pub(in crate::extended) fn reply(
        &mut self,
        reply: Reply,
        tracker: &mut OrderTracker,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let actions = self.episode.reply(reply)?;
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
        let snapshot = tracker.evidence(read, &self.episode.manager, &mut self.wire)?;
        let actions = self.episode.reply(Reply::Orders(snapshot))?;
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
            history_complete: true,
            ..Snapshot::default()
        };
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
            if !seen {
                wire.trades.entry(key).or_insert(trade);
            }
        }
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
            snapshot
                .orders
                .push((id.clone(), Status::Reported(order.fills.reported())));
            let venue = msg.id.to_string().into();
            let status = match msg.status.as_str() {
                "NEW" | "PARTIALLY_FILLED" | "UNTRIGGERED" => Status::Accepted(venue),
                "REJECTED" => Status::Rejected,
                "CANCELLED" if msg.status_reason.as_deref() == Some("POST_ONLY_FAILED") => {
                    Status::Rejected
                }
                "FILLED" | "CANCELLED" | "EXPIRED" => Status::Closed(venue, order.fills.total()),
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
