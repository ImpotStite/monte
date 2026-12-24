//! Streaming front end to the ledger. Adapters keep each record beside the
//! wire metadata needed to query it. Both pushes and history enter here before
//! any order event can be published.
use super::*;
mod amend;
mod closed;
use crate::worker::{Stamp, VenueEvent};
pub(crate) use amend::Amend;
pub(crate) use closed::{ClosedOrder, Late, Recent};
use monte_execution::{ExecutionError, FillLiquidity, OrderEvent, RejectReason};

#[derive(Clone, Copy, Debug)]
pub(crate) enum Completion {
    FullExecution,
    TerminalReport,
}

pub(crate) struct Execution {
    pub id: String,
    pub steps: u64,
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
    pub liquidity: FillLiquidity,
    pub fee_quote: f64,
    pub at: Stamp,
}

#[derive(Clone, Debug)]
pub(crate) struct LiveOrder {
    order: Order,
    completion: Completion,
    amend_total: Option<u64>,
    ending: Option<Stamp>,
    venue: Option<String>,
}

impl LiveOrder {
    pub(crate) fn new(
        id: Id,
        side: Side,
        quantity: u64,
        ioc: bool,
        completion: Completion,
    ) -> Self {
        Self {
            order: Order {
                id,
                side,
                quantity,
                fills: FillProgress::default(),
                state: OrderState::Queued,
                cancel_pending: false,
                key: 0,
                ioc,
            },
            completion,
            amend_total: None,
            ending: None,
            venue: None,
        }
    }

    // Synchronous adapters register a submitted order in their own open-order
    // index and give the recovery manager a snapshot on disconnect.
    pub(crate) fn submitted(id: Id, side: Side, quantity: u64, ioc: bool) -> Self {
        Self {
            order: Order::submitted_lots(id, side, quantity, ioc),
            completion: Completion::FullExecution,
            amend_total: None,
            ending: None,
            venue: None,
        }
    }

    pub(crate) fn id(&self) -> &Id {
        &self.order.id
    }
    pub(crate) fn side(&self) -> Side {
        self.order.side
    }
    pub(crate) fn quantity(&self) -> u64 {
        self.order.quantity
    }
    pub(crate) fn amend_total(&self) -> Option<u64> {
        self.amend_total
    }
    pub(crate) fn executed(&self) -> u64 {
        self.order.fills.executed()
    }
    pub(crate) fn reported(&self) -> u64 {
        self.order.fills.reported()
    }
    pub(crate) fn queued(&self) -> bool {
        matches!(self.order.state, OrderState::Queued)
    }
    pub(crate) fn ioc(&self) -> bool {
        self.order.ioc
    }
    pub(crate) fn rejected(&self) -> bool {
        matches!(self.order.state, OrderState::Rejected)
    }
    pub(crate) fn accepted(&self) -> bool {
        self.order.venue().is_some()
    }
    pub(crate) fn ending(&self) -> bool {
        self.ending.is_some()
    }
    pub(crate) fn complete(&self) -> bool {
        !self.queued() && self.order.accounted()
    }
    pub(crate) fn cancel_pending(&self) -> bool {
        self.order.cancel_pending
    }
    pub(crate) fn cancel_unsent(&mut self) {
        self.order.state = OrderState::Rejected;
    }
    pub(crate) fn cancel(&mut self) {
        self.order.cancel_pending = true;
    }
    pub(crate) fn cancel_refused(&mut self) {
        self.order.cancel_pending = false;
    }
    pub(crate) fn venue(&self) -> Option<&str> {
        self.venue.as_deref()
    }

    // A transport acknowledgement may establish the exchange ID before the
    // matching engine accepts a post-only order.
    pub(crate) fn bind(&mut self, venue: &str) -> Result<(), ExecutionError> {
        if !venue.is_empty() {
            if self.venue().is_some_and(|old| old != venue) {
                return Err(ExecutionError::new(format!(
                    "conflicting venue order ID for {}",
                    self.id()
                )));
            }
            self.venue.get_or_insert_with(|| venue.to_owned());
        }
        Ok(())
    }

    pub(crate) fn accept(&mut self, client: &str, at: Stamp, events: &mut Vec<VenueEvent>) {
        if !matches!(self.order.state, OrderState::Uncertain) {
            return;
        }
        let venue_order_id = VenueOrderId::from(self.venue().unwrap_or(client));
        self.order.state = OrderState::Accepted(venue_order_id.clone());
        events.push(at.event(OrderEvent::Accepted {
            timestamp: at.timestamp(),
            internal_order_id: self.id().clone(),
            venue_order_id,
            transaction_hash: None,
        }));
    }

    pub(crate) fn reject(
        &mut self,
        reason: RejectReason,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if self.accepted() {
            return Err(ExecutionError::new("rejection after acceptance"));
        }
        self.order.fills.reject().map_err(ExecutionError::new)?;
        self.order.state = OrderState::Rejected;
        events.push(at.event(OrderEvent::Rejected {
            timestamp: at.timestamp(),
            internal_order_id: self.id().clone(),
            reason,
            transaction_hash: None,
        }));
        Ok(())
    }

    // A REST sweep learns the bound before trade replay, but publishes
    // the ending only after replay has settled the order.
    pub(crate) fn observe(
        &mut self,
        cumulative: u64,
        terminal: bool,
    ) -> Result<(), ExecutionError> {
        if self.queued() {
            return Err(ExecutionError::new("report for an unsent order"));
        }
        // The exchange can report the amended size before confirming which
        // strategy ID owns the fills. Retain evidence under either possible size.
        let limit = self.quantity().max(self.amend_total.unwrap_or(0));
        self.order
            .fills
            .observe(limit, cumulative, terminal)
            .map_err(ExecutionError::new)
    }

    // Keep the report timestamp even when execution history arrives later.
    pub(crate) fn report(
        &mut self,
        client: &str,
        cumulative: u64,
        terminal: Option<Stamp>,
        acceptance: Option<Stamp>,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        self.observe(cumulative, terminal.is_some())?;
        if let Some(at) = acceptance {
            self.accept(client, at, events);
        }
        if let Some(at) = terminal {
            self.ending.get_or_insert(at);
        }
        self.finish(client, events);
        Ok(())
    }

    pub(crate) fn execute(
        &mut self,
        client: &str,
        fill: Execution,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if self.amend_total.is_some() {
            return Err(ExecutionError::new(
                "execution ownership unresolved during amendment",
            ));
        }
        if self.queued()
            || fill.side != self.side()
            || !fill.fee_quote.is_finite()
            || !fill.quantity.is_finite()
            || fill.quantity <= 0.
            || !fill.price.is_finite()
            || fill.price <= 0.
        {
            return Err(ExecutionError::new(format!(
                "invalid execution or side for {}",
                self.id()
            )));
        }
        self.order
            .fills
            .execute(self.quantity(), fill.steps)
            .map_err(|_| {
                ExecutionError::new(format!(
                    "fill {} takes order {} past its size or terminal total",
                    fill.id,
                    self.id()
                ))
            })?;
        self.accept(client, fill.at, events);
        let left_book = self.executed() == self.quantity();
        events.push(fill.at.event(OrderEvent::Filled {
            timestamp: fill.at.timestamp(),
            internal_order_id: self.id().clone(),
            fill_id: fill.id,
            liquidity: fill.liquidity,
            side: fill.side,
            price: fill.price,
            quantity: fill.quantity,
            fee_quote: fill.fee_quote,
            transaction_hash: None,
            left_book,
        }));
        if left_book && matches!(self.completion, Completion::FullExecution) {
            self.ending.get_or_insert(fill.at);
        }
        self.finish(client, events);
        Ok(())
    }

    fn finish(&mut self, client: &str, events: &mut Vec<VenueEvent>) {
        let Some(at) = self.ending else { return };
        if self.amend_total.is_some() || self.order.fills.missing() || self.complete() {
            return;
        }
        let venue = self
            .order
            .venue()
            .cloned()
            .unwrap_or_else(|| VenueOrderId::from(self.venue().unwrap_or(client)));
        self.order.state = OrderState::Closed {
            venue,
            published: false,
        };
        if let Some(action) = self.order.closure() {
            let timestamp = at.timestamp();
            events.push(at.event(match action {
                Action::Cancel(internal_order_id, CancelOutcome::Accepted) => {
                    OrderEvent::CancelAccepted {
                        timestamp,
                        internal_order_id,
                        transaction_hash: None,
                    }
                }
                Action::Expired(internal_order_id) => OrderEvent::Expired {
                    timestamp,
                    internal_order_id,
                    transaction_hash: None,
                },
                _ => unreachable!("all executions accounted for"),
            }));
        }
    }
}

// Register on transmission, not enqueue. Only a terminal ledger transition
// releases the ID. Losing an adapter's wire metadata cannot release it.
#[derive(Default)]
pub(crate) struct LiveLedger {
    sent: BTreeSet<Id>,
}
impl LiveLedger {
    pub(crate) fn sent(&mut self, order: &mut LiveOrder) {
        order.order.state = OrderState::Uncertain;
        self.sent.insert(order.id().clone());
    }
    pub(crate) fn retire(&mut self, order: &LiveOrder) {
        if order.complete() {
            self.sent.remove(order.id());
        }
    }
    pub(crate) fn settled(&self) -> bool {
        self.sent.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_acknowledgment_binds_the_venue_id_before_acceptance() {
        let mut order = LiveOrder::new(
            Id::from("order"),
            Side::Buy,
            2,
            false,
            Completion::TerminalReport,
        );
        let mut ledger = LiveLedger::default();
        assert!(ledger.settled());
        ledger.sent(&mut order);
        order.bind("original").unwrap();
        order.bind("original").unwrap();
        assert!(order.bind("other").is_err());
        assert_eq!(order.venue(), Some("original"));
        assert!(!order.accepted());
        ledger.retire(&order);
        assert!(!ledger.settled());
    }

    #[test]
    fn full_execution_requires_the_configured_evidence() {
        for completion in [Completion::FullExecution, Completion::TerminalReport] {
            let mut ledger = LiveLedger::default();
            let mut order = LiveOrder::new(Id::from("order"), Side::Buy, 2, false, completion);
            let at = Stamp::Local(1);
            let mut events = vec![];
            ledger.sent(&mut order);
            order.cancel();
            order
                .execute(
                    "client",
                    Execution {
                        id: "f".into(),
                        steps: 2,
                        side: Side::Buy,
                        price: 5.,
                        quantity: 2.,
                        liquidity: FillLiquidity::Passive,
                        fee_quote: 0.,
                        at,
                    },
                    &mut events,
                )
                .unwrap();
            ledger.retire(&order);
            assert_eq!(
                ledger.settled(),
                matches!(completion, Completion::FullExecution)
            );
            assert!(matches!(events[0].event, OrderEvent::Accepted { .. }));
            assert!(matches!(
                events[1].event,
                OrderEvent::Filled {
                    left_book: true,
                    ..
                }
            ));
            assert!(
                order
                    .report("client", 1, Some(at), None, &mut events)
                    .is_err()
            );
            order
                .report("client", 2, Some(at), None, &mut events)
                .unwrap();
            ledger.retire(&order);
            assert!(ledger.settled());
            assert_eq!(events.len(), 2);
        }
    }
}
