//! Extended wire evidence and execution of RecoveryManager decisions.
//! Keep the wire records for timestamps, rejection reasons, fees and liquidity.
//! Only actions from a validated batch can publish events.
use super::*;
use crate::extended::account::{RecoveryUpdates, Snapshot as Read};
use crate::recovery::{
    RecoveryManager, Reply, Snapshot, Status,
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
        let orders = tracker
            .orders
            .values()
            .filter(|o| !o.core.accounted())
            .map(|o| o.core.clone())
            .collect();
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
        // A control reply can follow an interrupted order read. Preserve
        // the worker's observations until reconcile submits the whole batch.
        if actions.is_empty() {
            return Ok(());
        }
        tracker.publish(&self.episode.manager, actions, &mut self.wire, output)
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
        tracker.publish(&self.episode.manager, actions, &mut self.wire, output)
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
                || (!order.core.active()
                    && (order.core.venue().is_none() || order.venue_id != Some(msg.id)))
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
                .push((id.clone(), Status::Reported(order.core.fills.reported())));
            let venue = msg.id.to_string().into();
            let status = match msg.status.as_str() {
                "NEW" | "PARTIALLY_FILLED" | "UNTRIGGERED" => Status::Accepted(venue),
                "REJECTED" => Status::Rejected,
                "CANCELLED" if msg.status_reason.as_deref() == Some("POST_ONLY_FAILED") => {
                    Status::Rejected
                }
                "FILLED" | "CANCELLED" | "EXPIRED" => {
                    Status::Closed(venue, order.core.fills.total())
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
        manager: &RecoveryManager,
        actions: Vec<Action>,
        wire: &mut Wire,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let now = now_timestamp_ns();
        let last = manager.commit_orders(&actions, |core| {
            if let Some(order) = self.orders.get_mut(&core.id) {
                order.core.clone_from(core);
            }
        });
        let mut events = Vec::new();
        let mut actions = actions.into_iter().peekable();
        while let Some(action) = actions.next() {
            let id = match &action {
                Action::Filled(fill) => {
                    let trade = wire
                        .trades
                        .remove(&fill.trade)
                        .ok_or_else(|| ExecutionError::new("missing Extended fill"))?;
                    events.push(self.publish_trade(&trade, now, last.contains(&fill.trade))?);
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
            let stamp = if matches!(
                action,
                Action::Expired(_) | Action::Cancel(_, crate::recovery::CancelOutcome::Accepted)
            ) {
                order.terminal_at.unwrap_or(stamp)
            } else {
                stamp
            };
            events.push(match action {
                Action::Rejected(internal_order_id) => stamp.event(OrderEvent::Rejected {
                    internal_order_id,
                    timestamp: stamp.timestamp(),
                    transaction_hash: None,
                    reason: map_status_reason(
                        report.and_then(|m| m.status_reason.as_deref()),
                        order.is_replace,
                    ),
                }),
                _ => action.order_event(stamp, retry_reason)?,
            });
        }
        output.emit_all(events);
        Ok(())
    }
}
