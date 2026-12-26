use crate::{
    BatchSendError, CancelOrderRequest, ExecutionError, GenericCancel, GenericOrder,
    GenericReplace, OrderEvent, OrderRequest, ReplaceOrderRequest, SubmitOrderRequest,
};
use monte_core::{
    ActionLifecycleTimestamps, InstrumentId, InternalOrderId, ResponseLifecycleTimestamps,
    Timestamp, venue_capabilities::venue_capabilities_for_instrument,
};
use std::collections::{BTreeMap, VecDeque};

#[derive(Clone, Debug, PartialEq)]
pub struct TimedOrderEvent {
    pub event: OrderEvent,
    pub timing: ResponseLifecycleTimestamps,
    /// The venue's time for this response comes later, as a [`VenueTime`]
    /// from [`ExecutionVenue::poll_venue_times`]; its record waits for it.
    /// The event itself is applied at once.
    pub venue_ts_follows: bool,
}

/// The venue's time for a response already reported without it, or `None`
/// once it is known none will come. A venue sends exactly one for each
/// response it reported with `venue_ts_follows`, before any later event of
/// the same order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VenueTime {
    pub internal_order_id: InternalOrderId,
    pub venue_ts: Option<Timestamp>,
}

/// Funding a venue settled on our perpetual position. It belongs to no order,
/// so it is not an [`OrderEvent`].
#[derive(Clone, Debug, PartialEq)]
pub struct FundingPayment {
    pub instrument: InstrumentId,
    /// Positive when we receive it, negative when we pay it.
    pub quote: f64,
    pub timestamp: Timestamp,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimedActionLifecycle {
    pub internal_order_id: InternalOrderId,
    pub timing: ActionLifecycleTimestamps,
}

impl TimedActionLifecycle {
    pub fn new(internal_order_id: InternalOrderId, timing: ActionLifecycleTimestamps) -> Self {
        Self {
            internal_order_id,
            timing,
        }
    }
}

impl TimedOrderEvent {
    pub fn new(event: OrderEvent, timing: ResponseLifecycleTimestamps) -> Self {
        Self {
            event,
            timing,
            venue_ts_follows: false,
        }
    }

    pub fn untimed(event: OrderEvent) -> Self {
        Self::new(event, ResponseLifecycleTimestamps::default())
    }
}

pub trait ExecutionVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError>;
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError>;
    /// Cancel the parent and submit its replacement. Venues with a native
    /// modify override this to send both as one request and report the outcome
    /// with [`crate::Replacement`]; the default sends the cancel, then the
    /// submit, and their events arrive as for any cancel and submit.
    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        request.submit.validate_post_only()?;
        self.cancel(request.cancel)?;
        self.submit(request.submit)
    }
    fn poll(&mut self) -> Vec<OrderEvent>;
    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.poll()
            .into_iter()
            .map(TimedOrderEvent::untimed)
            .collect()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        false
    }
    /// Whether the strategy sees each polled event at its own timestamp
    /// rather than when it polls. A live venue's poll returns what has
    /// arrived, all of it known at once. A simulator's covers the time since
    /// its last poll, and a live strategy would have seen each event as it
    /// arrived, so only events with the same timestamp are handled together.
    fn events_seen_at_their_timestamp(&self) -> bool {
        false
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        Vec::new()
    }
    /// Venue times for responses reported with `venue_ts_follows`.
    fn poll_venue_times(&mut self) -> Vec<VenueTime> {
        Vec::new()
    }
    /// Funding settled since the last poll, each payment once.
    fn poll_funding(&mut self) -> Vec<FundingPayment> {
        Vec::new()
    }
    fn check_health(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn send(&mut self, request: OrderRequest) -> Result<(), ExecutionError> {
        match request {
            OrderRequest::Submit(request) => self.submit(request),
            OrderRequest::Replace(request) => self.replace(request),
            OrderRequest::Cancel(request) => self.cancel(request),
        }
    }

    /// Cancel `cancels`, all on one instrument, with the venue's one request
    /// that cancels everything the account rests there (see
    /// [`monte_core::venue_capabilities::VenueCapabilities::cancel_all`]). Each order still
    /// ends with its own event. The default sends a cancel per order, for
    /// venues without one; a venue that has one overrides this, and so does
    /// every wrapper, to pass it on.
    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        let requests: Vec<OrderRequest> = cancels.into_iter().map(OrderRequest::Cancel).collect();
        self.send_batch(&requests)
    }

    /// Send a graceful shutdown's requests: one [`Self::cancel_all`] for each
    /// instrument whose venue has a cancel-all, everything else through
    /// [`Self::send_batch`].
    fn send_shutdown_cancels(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut by_instrument: BTreeMap<InstrumentId, Vec<CancelOrderRequest>> = BTreeMap::new();
        let mut rest = Vec::new();
        for request in requests {
            match request {
                OrderRequest::Cancel(cancel)
                    if venue_capabilities_for_instrument(&cancel.instrument).cancel_all =>
                {
                    by_instrument
                        .entry(cancel.instrument.clone())
                        .or_default()
                        .push(cancel.clone());
                }
                _ => rest.push(request.clone()),
            }
        }
        let mut sent_internal_order_ids = Vec::new();
        for cancels in by_instrument.into_values() {
            let ids: Vec<InternalOrderId> = cancels
                .iter()
                .map(|cancel| cancel.internal_order_id.clone())
                .collect();
            if let Err(mut error) = self.cancel_all(cancels) {
                sent_internal_order_ids.append(&mut error.sent_internal_order_ids);
                error.sent_internal_order_ids = sent_internal_order_ids;
                return Err(error);
            }
            sent_internal_order_ids.extend(ids);
        }
        self.send_batch(&rest).map_err(|mut error| {
            sent_internal_order_ids.append(&mut error.sent_internal_order_ids);
            error.sent_internal_order_ids = sent_internal_order_ids;
            error
        })
    }

    /// Send one strategy cycle's requests. Venues that can combine them, for
    /// example into one on-chain transaction, override this. On failure, report
    /// every request already queued or completed locally in `BatchSendError`.
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut sent_internal_order_ids = Vec::new();
        for request in requests {
            if let Err(error) = self.send(request.clone()) {
                return Err(BatchSendError {
                    error,
                    sent_internal_order_ids,
                });
            }
            sent_internal_order_ids.push(request.internal_order_id().clone());
        }
        Ok(())
    }
}

pub trait Gateway {
    type ExchangeOrder;
    type ExchangeReplace;
    type ExchangeCancel;

    fn submit_order(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<Self::ExchangeOrder, ExecutionError>;
    fn replace_order(
        &mut self,
        timestamp: Timestamp,
        replace: GenericReplace,
    ) -> Result<Self::ExchangeReplace, ExecutionError>;
    fn cancel_order(
        &mut self,
        timestamp: Timestamp,
        cancel: GenericCancel,
    ) -> Result<Self::ExchangeCancel, ExecutionError>;
    fn poll_order_events(&mut self) -> Vec<OrderEvent>;
}

#[derive(Default)]
pub struct RecordingExecutionVenue {
    requests: Vec<OrderRequest>,
    events: VecDeque<OrderEvent>,
}

impl RecordingExecutionVenue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn requests(&self) -> &[OrderRequest] {
        &self.requests
    }

    pub fn push_event(&mut self, event: OrderEvent) {
        self.events.push_back(event);
    }
}

impl ExecutionVenue for RecordingExecutionVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        request.validate_post_only()?;
        self.requests.push(OrderRequest::Submit(request));
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.requests.push(OrderRequest::Cancel(request));
        Ok(())
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        request.submit.validate_post_only()?;
        self.requests.push(OrderRequest::Replace(request));
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.drain(..).collect()
    }
}
