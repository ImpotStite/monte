//! Per-order size caps every live venue enforces before sending.

use crate::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, OrderRequest,
    ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle, TimedOrderEvent,
};
use monte_core::InternalOrderId;
use serde::{Deserialize, Serialize};

/// Caps on a single order; `None` leaves that dimension unchecked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExecutionLimits {
    pub max_base_quantity: Option<f64>,
    pub max_quote_notional: Option<f64>,
}

impl ExecutionLimits {
    /// Reject a non-positive or non-finite order, or one over either cap.
    /// `venue` and `action` only shape the message, e.g. `"Kuru"`, `"replace"`.
    /// When `reference_price` is provided, quote notional is valued at
    /// `price.max(reference_price) * base_quantity` so a low-priced sell cannot
    /// bypass `max_quote_notional`.
    pub fn check(
        &self,
        venue: &str,
        action: &str,
        internal_order_id: &InternalOrderId,
        price: f64,
        base_quantity: f64,
        reference_price: Option<f64>,
    ) -> Result<(), String> {
        if !price.is_finite() || price <= 0.0 {
            return Err(format!(
                "{venue} {action} for {internal_order_id} has invalid price {price}"
            ));
        }
        if !base_quantity.is_finite() || base_quantity <= 0.0 {
            return Err(format!(
                "{venue} {action} for {internal_order_id} has invalid base quantity {base_quantity}"
            ));
        }
        let notional_price = match reference_price {
            Some(reference) => {
                if !reference.is_finite() || reference <= 0.0 {
                    return Err(format!(
                        "{venue} {action} for {internal_order_id} has invalid reference price {reference}"
                    ));
                }
                price.max(reference)
            }
            None => price,
        };

        if let Some(max_base_quantity) = self.max_base_quantity {
            if !max_base_quantity.is_finite() || max_base_quantity <= 0.0 {
                return Err(format!(
                    "{venue} execution limit max_base_quantity must be positive and finite; got {max_base_quantity}"
                ));
            }
            if base_quantity > max_base_quantity {
                return Err(format!(
                    "{venue} {action} for {internal_order_id} exceeds max_base_quantity: {base_quantity} > {max_base_quantity}"
                ));
            }
        }

        let quote_notional = notional_price * base_quantity;
        if !quote_notional.is_finite() || quote_notional <= 0.0 {
            return Err(format!(
                "{venue} {action} for {internal_order_id} has invalid quote notional {quote_notional}"
            ));
        }
        if let Some(max_quote_notional) = self.max_quote_notional {
            if !max_quote_notional.is_finite() || max_quote_notional <= 0.0 {
                return Err(format!(
                    "{venue} execution limit max_quote_notional must be positive and finite; got {max_quote_notional}"
                ));
            }
            if quote_notional > max_quote_notional {
                return Err(format!(
                    "{venue} {action} for {internal_order_id} exceeds max_quote_notional: {quote_notional} > {max_quote_notional}"
                ));
            }
        }

        Ok(())
    }
}

/// An [`ExecutionVenue`] that checks [`ExecutionLimits`] before every submit
/// and replace. A breach is an error, not a rejection: the strategy asked for an
/// order the operator capped, so the runner should stop rather than retry.
pub struct GuardedExecutionVenue<V> {
    inner: V,
    venue: &'static str,
    limits: ExecutionLimits,
}

impl<V> GuardedExecutionVenue<V> {
    pub fn new(inner: V, venue: &'static str, limits: ExecutionLimits) -> Self {
        Self {
            inner,
            venue,
            limits,
        }
    }

    pub fn limits(&self) -> ExecutionLimits {
        self.limits
    }

    pub fn inner(&self) -> &V {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut V {
        &mut self.inner
    }

    fn check(&self, action: &str, request: &SubmitOrderRequest) -> Result<(), ExecutionError> {
        request.validate_post_only()?;
        self.limits
            .check(
                self.venue,
                action,
                &request.internal_order_id,
                request.price,
                request.quantity,
                request.reference_price,
            )
            .map_err(ExecutionError::new)
    }
}

impl<V: ExecutionVenue> ExecutionVenue for GuardedExecutionVenue<V> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.check("submit", &request)?;
        self.inner.submit(request)
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.check("replace", &request.submit)?;
        self.inner.replace(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.inner.cancel(request)
    }

    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        self.inner.cancel_all(cancels)
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.inner.poll()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.inner.poll_with_timing()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.inner.defers_action_records_until_timing()
    }

    fn events_seen_at_their_timestamp(&self) -> bool {
        self.inner.events_seen_at_their_timestamp()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.inner.poll_action_lifecycle_timestamps()
    }

    fn poll_venue_times(&mut self) -> Vec<crate::VenueTime> {
        self.inner.poll_venue_times()
    }

    fn poll_funding(&mut self) -> Vec<crate::FundingPayment> {
        self.inner.poll_funding()
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.inner.check_health()
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        // Check the whole batch first so a breach sends nothing.
        for request in requests {
            match request {
                OrderRequest::Submit(submit) => self.check("submit", submit)?,
                OrderRequest::Replace(replace) => self.check("replace", &replace.submit)?,
                OrderRequest::Cancel(_) => {}
            }
        }
        self.inner.send_batch(requests)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id() -> InternalOrderId {
        InternalOrderId::from("a|b|buy|1")
    }

    #[test]
    fn limits_name_the_venue_and_the_breached_cap() {
        let limits = ExecutionLimits {
            max_base_quantity: Some(1.0),
            max_quote_notional: Some(10.0),
        };
        assert!(
            limits
                .check("Crystal", "submit", &id(), 5.0, 1.0, None)
                .is_ok()
        );
        assert_eq!(
            limits
                .check("Crystal", "submit", &id(), 5.0, 2.0, None)
                .unwrap_err(),
            "Crystal submit for a|b|buy|1 exceeds max_base_quantity: 2 > 1"
        );
        assert!(
            limits
                .check("Kuru", "replace", &id(), 20.0, 1.0, None)
                .unwrap_err()
                .starts_with("Kuru replace for a|b|buy|1 exceeds max_quote_notional")
        );
        assert!(
            limits
                .check("Kuru", "submit", &id(), 0.0, 1.0, None)
                .is_err()
        );
        assert!(
            ExecutionLimits::default()
                .check("Kuru", "submit", &id(), 1.0, f64::NAN, None)
                .is_err()
        );
    }

    #[test]
    fn limits_value_quote_notional_at_max_of_order_and_reference_price() {
        let limits = ExecutionLimits {
            max_base_quantity: None,
            max_quote_notional: Some(500.0),
        };
        // Low-priced sell (order price 0.01, qty 100 -> order notional 1.0),
        // but reference price is 100.0 -> notional is 10_000.0 > 500.0.
        let err = limits
            .check("Kuru", "submit", &id(), 0.01, 100.0, Some(100.0))
            .unwrap_err();
        assert!(
            err.contains("exceeds max_quote_notional: 10000 > 500"),
            "unexpected error: {err}"
        );

        // Inflated buy (order price 200.0, qty 10) still uses order price > reference.
        let err = limits
            .check("Kuru", "submit", &id(), 200.0, 10.0, Some(100.0))
            .unwrap_err();
        assert!(
            err.contains("exceeds max_quote_notional: 2000 > 500"),
            "unexpected error: {err}"
        );

        // Order within notional cap at max(price, reference) passes.
        assert!(
            limits
                .check("Kuru", "submit", &id(), 95.0, 5.0, Some(100.0))
                .is_ok()
        );

        // Invalid reference price is rejected.
        assert!(
            limits
                .check("Kuru", "submit", &id(), 100.0, 1.0, Some(0.0))
                .is_err()
        );
        assert!(
            limits
                .check("Kuru", "submit", &id(), 100.0, 1.0, Some(f64::NAN))
                .is_err()
        );
    }

    #[test]
    fn guarded_venue_rejects_post_only_ioc_before_sending_any_orders() {
        use crate::RecordingExecutionVenue;
        use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce};

        let mut venue = GuardedExecutionVenue::new(
            RecordingExecutionVenue::default(),
            "Test",
            ExecutionLimits::default(),
        );
        let maker = SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: id(),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 1.0,
            quantity: 1.0,
            post_only: true,
            reference_price: None,
        };
        for (order_type, time_in_force) in [
            (OrderType::Limit, TimeInForce::Ioc),
            (OrderType::Ioc, TimeInForce::Gtc),
            (OrderType::Ioc, TimeInForce::Ioc),
        ] {
            let invalid = SubmitOrderRequest {
                internal_order_id: InternalOrderId::from("a|b|buy|2"),
                order_type,
                time_in_force,
                ..maker.clone()
            };
            let error = venue.submit(invalid.clone()).unwrap_err();
            assert!(error.message().contains("cannot be post_only"));
            let error = venue
                .send_batch(&[
                    OrderRequest::Submit(maker.clone()),
                    OrderRequest::Submit(invalid),
                ])
                .unwrap_err();
            assert!(error.sent_internal_order_ids.is_empty());
        }
        assert!(venue.inner().requests().is_empty());
        venue.submit(maker.clone()).unwrap();
        venue
            .submit(SubmitOrderRequest {
                internal_order_id: InternalOrderId::from("a|b|buy|2"),
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                post_only: false,
                ..maker
            })
            .unwrap();
        assert_eq!(venue.inner().requests().len(), 2);
    }

    #[test]
    fn guarded_venue_rejects_low_priced_sell_using_reference_price() {
        use crate::RecordingExecutionVenue;
        use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce};

        let mut venue = GuardedExecutionVenue::new(
            RecordingExecutionVenue::default(),
            "Crystal",
            ExecutionLimits {
                max_base_quantity: None,
                max_quote_notional: Some(500.0),
            },
        );
        let low_sell = SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: id(),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
            side: Side::Sell,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 0.01,
            quantity: 100.0,
            post_only: false,
            reference_price: Some(100.0),
        };

        let err = venue.submit(low_sell.clone()).unwrap_err();
        assert!(err.message().contains("exceeds max_quote_notional"));
        let err = venue
            .send_batch(&[OrderRequest::Submit(low_sell.clone())])
            .unwrap_err();
        assert!(err.error.message().contains("exceeds max_quote_notional"));

        let replace = ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("a|b|sell|0"),
                venue_order_id: None,
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
                side: Side::Sell,
            },
            submit: low_sell,
        };
        let err = venue.replace(replace.clone()).unwrap_err();
        assert!(err.message().contains("exceeds max_quote_notional"));
        let err = venue
            .send_batch(&[OrderRequest::Replace(replace)])
            .unwrap_err();
        assert!(err.error.message().contains("exceeds max_quote_notional"));
        assert!(venue.inner().requests().is_empty());
    }
}
