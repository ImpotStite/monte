//! Settling a lost connection's orders from Arcus's own records. The shared
//! recovery ledger decides what each record proves. This gathers the records
//! and publishes only what the ledger concludes from a whole batch.
use super::orders::{Orders, still_open};
use super::wire::{FillRow, FundingRow, OrderRow, Outcome, Update, parse};
use crate::live_session::{Interrupt, Socket, read_frame};
use crate::recovery::{
    Action, CancelOutcome, RecoveryManager, Reply, Snapshot, Status, driver::RecoveryDriver,
};
use crate::worker::{Stamp, WorkerOutput, now_timestamp_ns};
use futures_util::StreamExt;
use monte_core::InternalOrderId;
use monte_execution::{ExecutionError, OrderEvent};
use std::collections::HashMap;
use tokio::time::Instant;

/// One complete read of the account.
pub(super) struct Read {
    pub(super) open: Vec<InternalOrderId>,
    pub(super) fills: Vec<FillRow>,
}

/// What the new connection reported while the account was being read.
#[derive(Default)]
pub(super) struct Streamed {
    pub(super) orders: Vec<OrderRow>,
    pub(super) fills: Vec<FillRow>,
    pub(super) funding: Vec<FundingRow>,
}

impl Streamed {
    pub(super) fn changed(&self) -> bool {
        !self.orders.is_empty() || !self.fills.is_empty()
    }

    pub(super) fn push(&mut self, update: Update) -> Result<(), ExecutionError> {
        match update {
            Update::Order(row) => {
                row.check_account()?;
                self.orders.push(*row);
            }
            Update::Fills(mut rows) => self.fills.append(&mut rows),
            Update::Funding(mut rows) => self.funding.append(&mut rows),
            // Nothing is posted on the new connection before trading resumes.
            Update::Error(text) => {
                crate::events::connection_recovery_failed(super::VENUE, "stream", &text)
            }
            Update::Connected { .. }
            | Update::Subscribed(_)
            | Update::Reply { .. }
            | Update::Ignored => {}
        }
        Ok(())
    }

    /// Run `work` while taking in reports. `None` if the connection is lost,
    /// which leaves the reports so far in place.
    pub(super) async fn during<T>(
        &mut self,
        socket: &mut Socket,
        work: impl Future<Output = Result<T, Interrupt>>,
    ) -> Result<Option<T>, Interrupt> {
        tokio::pin!(work);
        loop {
            let frame = tokio::select! {
                // A report already here outranks a read that just finished.
                biased;
                frame = socket.next() => frame,
                result = &mut work => return result.map(Some),
            };
            match read_frame(socket, frame, super::VENUE).await {
                Ok(Some(text)) => {
                    for update in parse(&text).map_err(Interrupt::Failed)? {
                        self.push(update).map_err(Interrupt::Failed)?;
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    crate::events::connection_reconnect_failed(super::VENUE, &error);
                    return Ok(None);
                }
            }
        }
    }
}

pub(super) struct Recovery {
    pub(super) driver: RecoveryDriver,
    records: Records,
}

/// The venue's rows behind the ledger's facts, for times, reasons and fees.
#[derive(Default)]
struct Records {
    orders: HashMap<InternalOrderId, OrderRow>,
    fills: HashMap<String, FillRow>,
}

impl Recovery {
    pub(super) fn start(orders: &Orders, deadline: Instant) -> Result<Self, ExecutionError> {
        let unsettled = orders
            .orders
            .values()
            .filter(|order| !order.core.accounted())
            .map(|order| order.core.clone())
            .collect();
        Ok(Self {
            driver: RecoveryDriver::keep(super::VENUE, orders.position, unsettled, deadline, true)?,
            records: Records::default(),
        })
    }

    pub(super) fn reply(
        &mut self,
        reply: Reply,
        orders: &mut Orders,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let actions = self.driver.reply(reply)?;
        // Without a decision, reports of an interrupted read stay unreconciled.
        if actions.is_empty() {
            return Ok(());
        }
        orders.publish(&self.driver.manager, actions, &mut self.records, output)
    }

    pub(super) fn reconcile(
        &mut self,
        mut read: Read,
        streamed: &mut Streamed,
        orders: &mut Orders,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        for row in std::mem::take(&mut streamed.orders) {
            orders.remember(row)?;
        }
        read.fills.append(&mut streamed.fills);
        let snapshot = orders.evidence(read, &self.driver.manager, &mut self.records)?;
        let actions = self.driver.reply(Reply::Orders(snapshot))?;
        orders.publish(&self.driver.manager, actions, &mut self.records, output)
    }
}

impl Orders {
    /// Take in the open orders. Every one must be an order this session
    /// placed, or someone else trades the account.
    pub(super) fn remember_open(
        &mut self,
        rows: Vec<OrderRow>,
    ) -> Result<Vec<InternalOrderId>, ExecutionError> {
        let mut open = Vec::with_capacity(rows.len());
        for row in rows {
            let order = row.order_id.clone();
            let id = self.remember(row)?.ok_or_else(|| {
                ExecutionError::new(format!(
                    "Arcus order {order} is open, but this session did not place it"
                ))
            })?;
            open.push(id);
        }
        Ok(open)
    }

    fn evidence(
        &mut self,
        mut read: Read,
        manager: &RecoveryManager,
        records: &mut Records,
    ) -> Result<Snapshot, ExecutionError> {
        let mut snapshot = Snapshot {
            book_empty: Some(read.open.is_empty()),
            history_complete: true,
            ..Snapshot::default()
        };
        read.fills.sort_by(|a, b| {
            let key = |row: &FillRow| (row.created_at, row.trade_id.len());
            key(a)
                .cmp(&key(b))
                .then_with(|| a.trade_id.cmp(&b.trade_id))
        });
        for row in read.fills {
            let seen = self.trades.contains(&row.trade_id);
            // Fills from before the disconnect are already counted.
            if seen && !manager.tracks_trade(&row.trade_id) {
                continue;
            }
            snapshot.fills.push(self.attribute(&row)?);
            if !seen {
                records.fills.entry(row.trade_id.clone()).or_insert(row);
            }
        }
        for id in read.open {
            if manager.tracks_order(&id) {
                let venue = self.orders[&id].venue.as_deref().expect("read binds it");
                snapshot
                    .orders
                    .push((id.clone(), Status::Open(venue.into())));
            } else {
                // It finished before the disconnect: this listing is stale.
                snapshot.book_empty = None;
            }
        }
        for (id, row, outcome) in std::mem::take(&mut self.unreconciled) {
            if !manager.tracks_order(&id) {
                continue;
            }
            let fills = self.orders[&id].core.fills;
            snapshot
                .orders
                .push((id.clone(), Status::Reported(fills.reported())));
            let venue = row.order_id.as_str().into();
            let status = match outcome {
                Outcome::Live => Status::Accepted(venue),
                Outcome::Rejected => Status::Rejected,
                Outcome::Filled | Outcome::Closed => Status::Closed(venue, fills.total()),
            };
            // How an order ended outranks an earlier report of it resting.
            if outcome == Outcome::Live {
                records.orders.entry(id.clone()).or_insert(row);
            } else {
                records.orders.insert(id.clone(), row);
            }
            snapshot.orders.push((id, status));
        }
        Ok(snapshot)
    }

    fn publish(
        &mut self,
        manager: &RecoveryManager,
        actions: Vec<Action>,
        records: &mut Records,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let now = now_timestamp_ns();
        let mut changed = Vec::new();
        let last = manager.commit_orders(&actions, |core| {
            if let Some(order) = self.orders.get_mut(&core.id) {
                order.core.clone_from(core);
                changed.push(core.id.clone());
            }
        });
        for id in changed {
            self.settle(&id);
        }
        let mut events = Vec::with_capacity(actions.len());
        let mut actions = actions.into_iter().peekable();
        while let Some(action) = actions.next() {
            let id = match &action {
                Action::Filled(fill) => {
                    let row = records
                        .fills
                        .remove(&fill.trade)
                        .ok_or_else(|| ExecutionError::new("missing Arcus fill record"))?;
                    let left_book = last.contains(&fill.trade);
                    events.push(self.publish_fill(fill, &row, now, left_book)?);
                    continue;
                }
                Action::Accepted(id, _)
                | Action::Rejected(id)
                | Action::Expired(id)
                | Action::Cancel(id, _) => id.clone(),
                other => {
                    return Err(ExecutionError::new(format!(
                        "unexpected Arcus recovery decision: {other:?}"
                    )));
                }
            };
            let row = records.orders.get(&id);
            // An acceptance only a fill proves happened when the fill did.
            let filled_at = match (&action, actions.peek()) {
                (Action::Accepted(..), Some(Action::Filled(fill))) if fill.order == id => {
                    records.fills.get(&fill.trade).map(|row| row.created_at)
                }
                _ => None,
            };
            let mut stamp = Stamp::from_us(filled_at.or(row.and_then(|row| row.updated_at)), now);
            // Finding the order still open is our conclusion, not an event the
            // venue timed.
            if matches!(action, Action::Cancel(_, CancelOutcome::Retryable)) {
                stamp = Stamp::Local(now);
            }
            if matches!(
                action,
                Action::Expired(_) | Action::Cancel(_, CancelOutcome::Accepted)
            ) && let Some(closed_at) = self.orders.get(&id).and_then(|order| order.closed_at)
            {
                stamp = closed_at;
            }
            events.push(match action {
                Action::Rejected(internal_order_id) => stamp.event(OrderEvent::Rejected {
                    timestamp: stamp.timestamp(),
                    internal_order_id,
                    reason: row
                        .ok_or_else(|| ExecutionError::new("missing Arcus rejection record"))?
                        .reject_reason(),
                    transaction_hash: None,
                }),
                _ => action.order_event(stamp, still_open)?,
            });
        }
        output.emit_all(events);
        Ok(())
    }
}
