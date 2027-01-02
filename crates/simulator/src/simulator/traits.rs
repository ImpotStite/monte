use super::{LevelKey, OrderBookExchangeSimulator};
use crate::orders::{SimulatedCancelRequest, SimulatedExchangeOrder, SimulatedReplaceRequest};
use monte_core::{OrderId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, Gateway, GenericCancel, GenericOrder,
    GenericReplace, OrderEvent, ReplaceOrderRequest, SubmitOrderRequest,
};
use monte_feed::{CrossingEvidence, OrderKeyedBook};

/// The simulator's real orders, so updates remove the ones they prove stale
/// as the strategy's feed does. Simulated orders queued behind a removed
/// order move up, as on a cancel.
impl OrderKeyedBook for OrderBookExchangeSimulator {
    type OrderKey = OrderId;

    fn resting_orders(&self) -> impl Iterator<Item = (&OrderId, Side, f64)> {
        self.real_queues.iter().flat_map(|(key, queue)| {
            queue
                .iter()
                .map(move |order_id| (order_id, key.side(), key.price()))
        })
    }

    /// Level keys sort by side, then price, so each side's crossed prices
    /// are one range of keys. Each level found is still checked with
    /// `crosses`, so the range only narrows the search: a level the rule
    /// does not cross, such as one priced NaN, is never removed.
    fn orders_crossed_by(&self, evidence: CrossingEvidence) -> Vec<OrderId> {
        [Side::Buy, Side::Sell]
            .into_iter()
            .filter_map(|side| Some((side, evidence.crossed_prices(side)?)))
            .flat_map(|(side, prices)| self.real_queues.range(LevelKey::range(side, prices)))
            .filter(|(key, _)| evidence.crosses(key.side(), key.price()))
            .flat_map(|(_, queue)| queue.iter().cloned())
            .collect()
    }

    fn remove_stale_order(&mut self, order_id: &OrderId) {
        if let Some(key) = self.real_order_locations.get(order_id).copied() {
            self.remove_real_order_from_key(order_id, key);
        }
    }
}

impl Gateway for OrderBookExchangeSimulator {
    type ExchangeOrder = SimulatedExchangeOrder;
    type ExchangeReplace = SimulatedReplaceRequest;
    type ExchangeCancel = SimulatedCancelRequest;

    fn submit_order(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<Self::ExchangeOrder, ExecutionError> {
        self.submit_generic(timestamp, order)
    }

    fn replace_order(
        &mut self,
        timestamp: Timestamp,
        replace: GenericReplace,
    ) -> Result<Self::ExchangeReplace, ExecutionError> {
        self.replace_generic(timestamp, replace, false)
    }

    fn cancel_order(
        &mut self,
        timestamp: Timestamp,
        cancel: GenericCancel,
    ) -> Result<Self::ExchangeCancel, ExecutionError> {
        self.cancel_generic(timestamp, cancel)
    }

    fn poll_order_events(&mut self) -> Vec<OrderEvent> {
        self.poll_events()
    }
}

impl ExecutionVenue for OrderBookExchangeSimulator {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.claim_order(&request.instrument, &request.internal_order_id)?;
        request.validate_post_only()?;
        match (request.order_type, request.time_in_force) {
            (OrderType::Limit, TimeInForce::Gtc) => {
                self.submit_with_mode(
                    request.timestamp,
                    GenericOrder::from(&request),
                    false,
                    request.post_only,
                )?;
            }
            (OrderType::Ioc, TimeInForce::Ioc) => {
                self.submit_ioc_generic(request.timestamp, GenericOrder::from(&request))?;
            }
            _ => {
                return Err(ExecutionError::new(
                    "simulator only supports GTC limit orders and IOC orders",
                ));
            }
        }
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.claim_order(&request.instrument, &request.internal_order_id)?;
        self.cancel_generic(request.timestamp, GenericCancel::from(&request))?;
        Ok(())
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        let instrument = &request.submit.instrument;
        self.claim_order(instrument, &request.cancel.internal_order_id)?;
        self.claim_order(instrument, &request.submit.internal_order_id)?;
        if (request.submit.order_type, request.submit.time_in_force)
            != (OrderType::Limit, TimeInForce::Gtc)
        {
            return Err(ExecutionError::new(
                "simulator only replaces orders with GTC limit orders",
            ));
        }
        self.replace_generic(
            request.submit.timestamp,
            GenericReplace::from(&request),
            request.submit.post_only,
        )?;
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.poll_events()
    }

    fn events_seen_at_their_timestamp(&self) -> bool {
        true
    }
}
