//! Workers that preserve resting orders use the same order records before,
//! during and after a disconnect. Recovery stages a batch before publishing it.
use super::*;
use crate::worker::{Stamp, VenueEvent};
use monte_execution::{ExecutionError, OrderEvent, RejectReason, SubmitOrderRequest};

impl Order {
    pub(crate) fn submitted(req: &SubmitOrderRequest, step: f64) -> Result<Self, RejectReason> {
        let quantity = driver::size(req.quantity, step)
            .map_err(|e| RejectReason::InvalidSize(e.to_string()))?;
        Ok(Self::submitted_lots(
            req.internal_order_id.clone(),
            req.side,
            quantity,
            req.time_in_force == monte_core::TimeInForce::Ioc,
        ))
    }

    pub(crate) fn submitted_lots(id: Id, side: Side, quantity: u64, ioc: bool) -> Self {
        Self {
            id,
            side,
            quantity,
            fills: FillProgress::default(),
            state: OrderState::Uncertain,
            cancel_pending: false,
            key: 0,
            ioc,
        }
    }

    // Some live feeds confirm removal without a final quantity. Notify the
    // strategy once, but keep the order unaccounted until recovery learns the
    // total. When a total is known, defer closure until its trades arrive.
    pub(crate) fn close_live(
        &mut self,
        venue: &VenueOrderId,
        total: Option<u64>,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        self.close(venue, total, out)?;
        out.extend(self.finish_live());
        Ok(())
    }

    // A live removal without an exact total can be published once we have
    // delivered every reported fill. Recovery still requires an exact total.
    fn finish_live(&mut self) -> Option<Action> {
        if self.fills.total().is_none() && !self.fills.missing() {
            return self.publish_closure();
        }
        None
    }

    pub(crate) fn live_closed(&self) -> bool {
        self.accounted()
            || (matches!(
                self.state,
                OrderState::Closed {
                    published: true,
                    ..
                }
            ) && !self.fills.missing())
    }

    pub(crate) fn execute_live(
        &mut self,
        fill: &Fill,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        self.execute(fill, out)?;
        out.extend(self.finish_live());
        Ok(())
    }

    /// Capture a live order at disconnect. Executions buffered behind an
    /// unanswered placement are still owed to the strategy.
    pub(crate) fn tracked(&self, step: f64) -> Tracked {
        let accepted = self.venue().is_some();
        Tracked {
            side: self.side,
            step,
            quantity: self.quantity,
            executed: if accepted { self.fills.executed() } else { 0 },
            reported: self.fills.reported().max(self.fills.executed()),
            terminal: self.fills.total().is_some(),
            accepted,
            cancel_pending: self.cancel_pending,
        }
    }

    /// The adapter has published removal (for example via a replacement
    /// or a last fill). Retain the binding for delayed executions without
    /// treating the executed count as a final quantity.
    pub(crate) fn retire(&mut self) {
        if let OrderState::Accepted(venue) = &self.state {
            self.state = OrderState::Closed {
                venue: venue.clone(),
                published: true,
            };
            self.cancel_pending = false;
        }
    }

    /// Retire an amended order while keeping its identity for delayed trades.
    /// The replacement shares its cumulative fill history.
    pub(crate) fn successor(
        &mut self,
        id: Id,
        venue: VenueOrderId,
        quantity: u64,
        reported: Option<u64>,
    ) -> Result<Self, &'static str> {
        let OrderState::Accepted(_) = &self.state else {
            return Err("amendment requires a live parent");
        };
        if venue.as_str().is_empty() || quantity <= self.fills.executed() {
            return Err("invalid amendment identity or quantity");
        }
        let mut child = Self::submitted_lots(id, self.side, quantity, false);
        child.fills = self.fills;
        child
            .fills
            .observe(quantity, reported.unwrap_or_default(), false)?;
        child.state = OrderState::Accepted(venue);
        self.retire();
        Ok(child)
    }

    /// A trade published on a predecessor consumes the successor's capacity
    /// without producing a second fill or position change.
    pub(crate) fn inherit_execution(&mut self, lots: u64) -> Result<Option<Action>, &'static str> {
        let venue = self.venue().cloned().ok_or("unbound successor")?;
        self.fills.execute(self.quantity, lots)?;
        if self.fills.executed() == self.quantity {
            if !matches!(self.state, OrderState::Closed { .. }) {
                self.state = OrderState::Closed {
                    venue,
                    published: false,
                };
            }
            return Ok(self.publish_closure());
        }
        Ok(self.closure().or_else(|| self.finish_live()))
    }

    pub(crate) fn execute(
        &mut self,
        fill: &Fill,
        out: &mut Vec<Action>,
    ) -> Result<(), &'static str> {
        let mut fills = self.fills;
        fills.execute(self.quantity, fill.quantity)?;
        self.accept(&fill.venue, out)?;
        self.fills = fills;
        out.push(Action::Filled(fill.clone()));
        if self.fills.executed() == self.quantity {
            self.close(&fill.venue, Some(self.quantity), out)?;
        } else {
            self.finish(out);
        }
        Ok(())
    }
}

impl RecoveryManager {
    /// Commit even records with no public event. A higher cumulative report
    /// must survive a second disconnect while its executions are outstanding.
    /// Only the last execution of a fully filled order leaves the book.
    pub(crate) fn commit_orders(
        &self,
        actions: &[Action],
        mut install: impl FnMut(&Order),
    ) -> BTreeSet<String> {
        for order in self.ledger.orders.values() {
            install(order);
        }
        let mut done = BTreeSet::new();
        actions
            .iter()
            .rev()
            .filter_map(|a| {
                let Action::Filled(fill) = a else { return None };
                let order = self.ledger.orders.get(&fill.order)?;
                (order.fills.executed() == order.quantity && done.insert(&fill.order))
                    .then(|| fill.trade.clone())
            })
            .collect()
    }
}

impl Action {
    /// Protocol-specific rejection reasons and execution details are supplied
    /// by the worker. The ledger determines the ordering and cancellation outcome.
    pub(crate) fn order_event(
        self,
        at: Stamp,
        retry: impl FnOnce() -> RejectReason,
    ) -> Result<VenueEvent, ExecutionError> {
        let timestamp = at.timestamp();
        let transaction_hash = None;
        Ok(at.event(match self {
            Action::Accepted(internal_order_id, venue_order_id) => OrderEvent::Accepted {
                timestamp,
                internal_order_id,
                venue_order_id,
                transaction_hash,
            },
            Action::Expired(internal_order_id) => OrderEvent::Expired {
                timestamp,
                internal_order_id,
                transaction_hash,
            },
            Action::Cancel(internal_order_id, CancelOutcome::Accepted) => {
                OrderEvent::CancelAccepted {
                    timestamp,
                    internal_order_id,
                    transaction_hash,
                }
            }
            Action::Cancel(internal_order_id, outcome) => OrderEvent::CancelRejected {
                timestamp,
                internal_order_id,
                reason: if outcome == CancelOutcome::PendingFill {
                    RejectReason::OrderAlreadyFilled
                } else {
                    retry()
                },
                transaction_hash,
            },
            other => {
                return Err(ExecutionError::new(format!(
                    "unexpected order action: {other:?}"
                )));
            }
        }))
    }
}
