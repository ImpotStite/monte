//! Orders outstanding when a native worker starts reconciliation. The tracker
//! attributes executions and publishes events. Recovery independently requires
//! a disposition for every original ID, including both legs of a replacement.
use super::*;
use monte_execution::{ExecutionError, OrderEvent};
use std::sync::{Arc, Mutex, Weak};

type Events = Mutex<Vec<OrderEvent>>;

// Only the recovery episode owns the buffer. Dropping it on any exit (including
// a canceled future) disables collection without retaining the order history.
#[derive(Clone, Default)]
pub(crate) struct Observer(Weak<Events>);

impl Observer {
    pub(crate) fn record(&self, event: &OrderEvent) {
        if let Some(events) = self.0.upgrade() {
            events.lock().unwrap().push(event.clone());
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Exposure {
    orders: BTreeMap<Id, Claim>,
    successors: BTreeMap<Id, Id>,
    events: Arc<Events>,
}

/// Quantities in integer lots. The step converts public fills to lots.
/// A terminal report is exact. Other cumulative reports are lower bounds.
pub(crate) struct Tracked {
    pub(crate) side: Side,
    pub(crate) step: f64,
    pub(crate) quantity: u64,
    pub(crate) executed: u64,
    pub(crate) reported: u64,
    pub(crate) terminal: bool,
    pub(crate) accepted: bool,
    pub(crate) cancel_pending: bool,
}

#[derive(Clone)]
struct Claim {
    side: Side,
    step: f64,
    quantity: u64,
    fills: FillProgress,
    accepted: bool,
    cancel: bool,
    closed: bool,
    trades: BTreeSet<String>,
}

impl Exposure {
    pub(super) fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    /// An in-place amendment can retain the original client ID on delayed
    /// trades. Preserve these links even for parents retired before disconnect.
    pub(crate) fn amend(&mut self, parent: &Id, child: &Id) {
        self.successors.insert(parent.clone(), child.clone());
    }

    pub(crate) fn observe(&self) -> Observer {
        Observer(Arc::downgrade(&self.events))
    }

    pub(crate) fn track(&mut self, id: &Id, row: Tracked) -> Result<(), ExecutionError> {
        let Tracked {
            side,
            step,
            quantity,
            executed,
            reported,
            terminal,
            accepted,
            cancel_pending: cancel,
        } = row;
        if quantity == 0 || !step.is_finite() || step <= 0. || self.orders.contains_key(id) {
            return Err(ExecutionError::new(format!("invalid recovery order {id}")));
        }
        let mut fills = FillProgress::default();
        if executed > 0 {
            fills
                .execute(quantity, executed)
                .map_err(ExecutionError::new)?;
        }
        fills
            .observe(quantity, reported, terminal)
            .map_err(ExecutionError::new)?;
        self.orders.insert(
            id.clone(),
            Claim {
                side,
                step,
                quantity,
                fills,
                accepted,
                cancel,
                closed: false,
                trades: BTreeSet::new(),
            },
        );
        Ok(())
    }

    // Refresh cumulative bounds while orders are still visible. A missing
    // row cannot erase an earlier bound or close an order.
    pub(super) fn refresh(&mut self, current: Self) -> Result<(), &'static str> {
        for (id, row) in current.orders {
            let claim = self
                .orders
                .get_mut(&id)
                .ok_or("unexpected order during recovery")?;
            if claim.side != row.side || claim.quantity != row.quantity || claim.closed {
                return Err("inconsistent tracked order during recovery");
            }
            claim.fills.observe(
                claim.quantity,
                row.fills.reported().max(row.fills.executed()),
                row.fills.total().is_some(),
            )?;
            claim.accepted |= row.accepted;
        }
        Ok(())
    }

    pub(super) fn reconcile(&mut self) -> Result<(), &'static str> {
        for event in self.events.lock().unwrap().drain(..) {
            // Refusals of newly queued commands are outside the episode.
            let id = event.internal_order_id();
            if let OrderEvent::Filled {
                fill_id,
                quantity,
                side,
                ..
            } = &event
            {
                let mut cursor = id;
                while let Some(child) = self.successors.get(cursor) {
                    if let Some(order) = self.orders.get_mut(child) {
                        order.trade(fill_id.clone(), *quantity, *side)?;
                    }
                    cursor = child;
                }
                // A retired parent no longer owns the outstanding quantity.
                if self.successors.contains_key(id) && self.orders.get(id).is_some_and(|o| o.closed)
                {
                    continue;
                }
            }
            if let Some(order) = self.orders.get_mut(id) {
                order.apply(event)?;
            }
        }
        Ok(())
    }

    pub(super) fn confirmed_group<'a>(
        &mut self,
        ids: impl Iterator<Item = &'a Id>,
    ) -> Result<(), ExecutionError> {
        for id in ids {
            let claim = self
                .orders
                .get_mut(id)
                .ok_or_else(|| ExecutionError::new(format!("unknown group member {id}")))?;
            if claim.closed || claim.fills.missing() {
                return Err(ExecutionError::new(format!(
                    "conflicting group evidence for {id}"
                )));
            }
            claim.closed = true;
        }
        Ok(())
    }

    pub(super) fn complete(&self, survivors: &BTreeMap<Id, Order>) -> bool {
        self.orders.iter().all(|(id, order)| {
            if order.closed {
                return !survivors.contains_key(id) && !order.fills.missing();
            }
            survivors.get(id).is_some_and(|live| {
                !order.cancel
                    && order.accepted
                    && !order.fills.missing()
                    && order.side == live.side
                    && order.quantity == live.quantity
                    && order.fills.executed() == live.fills.executed()
            })
        })
    }
}

impl Claim {
    fn trade(&mut self, id: String, quantity: f64, side: Side) -> Result<(), &'static str> {
        if side != self.side || !self.trades.insert(id) {
            return Err("conflicting or duplicate recovery execution");
        }
        let size = driver::size(quantity, self.step).map_err(|_| "invalid recovery execution")?;
        self.fills.execute(self.quantity, size)
    }

    fn apply(&mut self, event: OrderEvent) -> Result<(), &'static str> {
        match event {
            OrderEvent::CancelRejected { .. } => self.cancel = false,
            OrderEvent::Rejected { .. } if !self.accepted => {
                // An unaccepted amend can carry its parent's previous fills.
                // Only executions attributed to this child contradict rejection.
                if !self.trades.is_empty() || self.fills.missing() {
                    return Err("rejection conflicts with recovery fills");
                }
                self.closed = true;
            }
            OrderEvent::Accepted { .. } if !self.closed => self.accepted = true,
            OrderEvent::Filled {
                fill_id,
                quantity,
                side,
                left_book,
                ..
            } if !self.closed => {
                self.trade(fill_id, quantity, side)?;
                self.accepted = true;
                self.closed = left_book || self.fills.executed() == self.quantity;
            }
            OrderEvent::CancelAccepted { .. } | OrderEvent::Expired { .. } => self.closed = true,
            _ => return Err("inconsistent recovery order event"),
        }
        if self.closed {
            self.fills
                .observe(self.quantity, self.fills.executed(), true)?;
        }
        Ok(())
    }
}

#[cfg(test)]
impl Exposure {
    /// Replay at the normalized tracker boundary. The seed comes from a
    /// venue's real submitted order. Each report can precede either trade.
    pub(crate) fn replay(self, size: f64) {
        use crate::worker::WorkerOutput;
        use monte_execution::FillLiquidity;
        let (id, claim) = self.orders.first_key_value().unwrap();
        assert_eq!(self.orders.len(), 1);
        let steps = driver::size(size, claim.step).unwrap();
        assert!(steps > 0 && 2 * steps < claim.quantity);
        for schedule in generated::schedules() {
            let (mut output, _) = WorkerOutput::capture_events();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            let mut recovery = native::Recovery::new("test", deadline, false).unwrap();
            let mut seed = self.clone();
            seed.events = Default::default();
            recovery.watch(&mut output, seed);
            // Even if a tracker loses the row the original order is owed.
            assert!(!recovery.orders_ready(Exposure::default()).unwrap());
            let mut trades = BTreeSet::new();
            let mut terminal = false;
            for page in schedule.pages() {
                if page.reconnect {
                    recovery.interrupt(&page);
                    assert!(!recovery.orders_ready(Exposure::default()).unwrap());
                }
                for _ in page.cancellations() {
                    let mut report = self.clone();
                    report
                        .orders
                        .get_mut(id)
                        .unwrap()
                        .fills
                        .observe(claim.quantity, 2 * steps, true)
                        .unwrap();
                    assert!(!recovery.orders_ready(report).unwrap());
                    terminal = true;
                }
                for trade in page.trades() {
                    if trades.insert(trade) {
                        output.emit(OrderEvent::Filled {
                            timestamp: 1,
                            internal_order_id: id.clone(),
                            fill_id: trade.to_string(),
                            liquidity: FillLiquidity::Passive,
                            side: claim.side,
                            price: 1.,
                            quantity: size,
                            fee_quote: 0.,
                            transaction_hash: None,
                            left_book: false,
                        });
                    }
                }
                assert!(!recovery.orders_ready(Exposure::default()).unwrap());
                if terminal && trades.len() == 2 {
                    output.emit(OrderEvent::Expired {
                        timestamp: 2,
                        internal_order_id: id.clone(),
                        transaction_hash: None,
                    });
                }
                assert_eq!(
                    recovery.orders_ready(Exposure::default()).unwrap(),
                    page.last,
                    "{schedule:?}"
                );
            }
            assert!(
                recovery
                    .position(native::Book::default(), Ok(2), 2, false, |n| n.to_string())
                    .unwrap()
            );
            recovery.drained().unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::WorkerOutput;
    use std::time::Duration;
    use tokio::time::Instant;

    fn order(id: &str, reported: u64) -> Exposure {
        let mut exposure = Exposure::default();
        exposure
            .track(
                &id.into(),
                Tracked {
                    side: Side::Buy,
                    step: 1.,
                    quantity: 5,
                    executed: 0,
                    reported,
                    terminal: false,
                    accepted: true,
                    cancel_pending: false,
                },
            )
            .unwrap();
        exposure
    }

    fn expire(id: &str) -> OrderEvent {
        OrderEvent::Expired {
            timestamp: 1,
            internal_order_id: id.into(),
            transaction_hash: None,
        }
    }

    #[test]
    fn missing_row_or_late_expiry_cannot_clear_reported_fills() {
        let (mut output, _) = WorkerOutput::capture_events();
        let mut recovery =
            native::Recovery::new("test", Instant::now() + Duration::from_secs(1), false).unwrap();
        recovery.watch(&mut output, order("a", 0));
        for row in [order("a", 3), order("a", 0), Exposure::default()] {
            assert!(!recovery.orders_ready(row).unwrap());
        }
        output.emit(expire("a"));
        assert!(recovery.orders_ready(Exposure::default()).is_err());
    }

    #[test]
    fn matching_account_cannot_bypass_an_unsettled_child() {
        let (mut output, _) = WorkerOutput::capture_events();
        let mut recovery =
            native::Recovery::new("test", Instant::now() + Duration::from_secs(1), false).unwrap();
        let mut pair = order("parent", 0);
        pair.orders.extend(order("child", 0).orders);
        recovery.watch(&mut output, pair);
        output.emit(expire("parent"));
        assert!(!recovery.orders_ready(Exposure::default()).unwrap());
        // A keep worker reconciles the final listing after the account read.
        assert!(
            recovery
                .position(native::Book::default(), Ok(0), 0, false, |n| n.to_string())
                .unwrap()
        );
        assert!(recovery.drained().is_err());
    }

    #[test]
    fn incomplete_history_expires_on_the_original_deadline() {
        let (mut output, _) = WorkerOutput::capture_events();
        let mut recovery = native::Recovery::new("test", Instant::now(), false).unwrap();
        recovery.watch(&mut output, order("a", 0));
        assert!(recovery.orders_ready(Exposure::default()).is_err());
    }
}
