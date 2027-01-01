use crate::{ExecutionError, Replacement};
use monte_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};

#[derive(Clone, Debug, PartialEq)]
pub enum OrderRequest {
    Submit(SubmitOrderRequest),
    Replace(ReplaceOrderRequest),
    Cancel(CancelOrderRequest),
}

impl OrderRequest {
    pub fn validate_post_only(&self) -> Result<(), ExecutionError> {
        match self {
            Self::Submit(request) => request.validate_post_only(),
            Self::Replace(request) => request.submit.validate_post_only(),
            Self::Cancel(_) => Ok(()),
        }
    }

    /// The order the request creates or cancels; for a replace, the new order.
    pub fn internal_order_id(&self) -> &InternalOrderId {
        match self {
            Self::Submit(request) => &request.internal_order_id,
            Self::Replace(request) => &request.submit.internal_order_id,
            Self::Cancel(request) => &request.internal_order_id,
        }
    }

    pub fn actor_id(&self) -> &ActorId {
        match self {
            Self::Submit(request) => &request.actor_id,
            Self::Replace(request) => &request.submit.actor_id,
            Self::Cancel(request) => &request.actor_id,
        }
    }

    /// The instrument the request trades; for a replace, the new order's.
    pub fn instrument(&self) -> &InstrumentId {
        match self {
            Self::Submit(request) => &request.instrument,
            Self::Replace(request) => &request.submit.instrument,
            Self::Cancel(request) => &request.instrument,
        }
    }

    /// When the strategy sent the request.
    pub fn timestamp(&self) -> Timestamp {
        match self {
            Self::Submit(request) => request.timestamp,
            Self::Replace(request) => request.submit.timestamp,
            Self::Cancel(request) => request.timestamp,
        }
    }

    pub fn side(&self) -> Side {
        match self {
            Self::Submit(request) => request.side,
            Self::Replace(request) => request.submit.side,
            Self::Cancel(request) => request.side,
        }
    }
}

/// Split each replace into its cancel and then its submit, for venues that
/// send them as separate legs.
pub fn split_replaces(requests: &[OrderRequest]) -> Vec<OrderRequest> {
    let mut split = Vec::with_capacity(requests.len());
    for request in requests {
        match request {
            OrderRequest::Replace(replace) => {
                split.push(OrderRequest::Cancel(replace.cancel.clone()));
                split.push(OrderRequest::Submit(replace.submit.clone()));
            }
            request => split.push(request.clone()),
        }
    }
    split
}

#[derive(Clone, Debug, PartialEq)]
pub struct SubmitOrderRequest {
    pub timestamp: Timestamp,
    pub internal_order_id: InternalOrderId,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub price: f64,
    pub quantity: f64,
    pub post_only: bool,
    /// Order reference price from a configured Signal or the traded book, used by
    /// [`crate::ExecutionLimits`] to compute notional at `max(price, reference)`
    /// so low-priced sells cannot bypass `max_quote_notional`.
    pub reference_price: Option<f64>,
}

impl SubmitOrderRequest {
    /// Some venues identify IOC by order type, others by time in force.
    pub fn validate_post_only(&self) -> Result<(), ExecutionError> {
        if self.post_only
            && (self.order_type == OrderType::Ioc || self.time_in_force == TimeInForce::Ioc)
        {
            return Err(ExecutionError::new(format!(
                "IOC order {} cannot be post_only",
                self.internal_order_id
            )));
        }
        Ok(())
    }
}

/// A modify: cancel the parent order and submit a new one in its place. A
/// venue with a native modify sends both as one request, so either both
/// happen or neither does; other venues send the cancel, then the submit.
#[derive(Clone, Debug, PartialEq)]
pub struct ReplaceOrderRequest {
    pub cancel: CancelOrderRequest,
    pub submit: SubmitOrderRequest,
}

impl ReplaceOrderRequest {
    pub fn replacement(&self) -> Replacement {
        Replacement {
            parent: self.cancel.internal_order_id.clone(),
            child: self.submit.internal_order_id.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CancelOrderRequest {
    pub timestamp: Timestamp,
    pub internal_order_id: InternalOrderId,
    pub venue_order_id: Option<VenueOrderId>,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GenericOrder {
    pub local_order_id: InternalOrderId,
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

impl GenericOrder {
    pub fn new(
        local_order_id: impl Into<InternalOrderId>,
        side: Side,
        price: f64,
        size: f64,
    ) -> Self {
        Self {
            local_order_id: local_order_id.into(),
            side,
            price,
            size,
        }
    }
}

impl From<&SubmitOrderRequest> for GenericOrder {
    fn from(request: &SubmitOrderRequest) -> Self {
        Self::new(
            request.internal_order_id.clone(),
            request.side,
            request.price,
            request.quantity,
        )
    }
}

/// A replace for a venue keyed by local order ID: the parent to cancel and the
/// order to rest in its place.
#[derive(Clone, Debug, PartialEq)]
pub struct GenericReplace {
    pub parent: GenericCancel,
    pub order: GenericOrder,
}

impl GenericReplace {
    pub fn new(parent: GenericCancel, order: GenericOrder) -> Self {
        Self { parent, order }
    }

    pub fn replacement(&self) -> Replacement {
        Replacement {
            parent: self.parent.local_order_id.clone(),
            child: self.order.local_order_id.clone(),
        }
    }
}

impl From<&ReplaceOrderRequest> for GenericReplace {
    fn from(request: &ReplaceOrderRequest) -> Self {
        Self::new(
            GenericCancel::from(&request.cancel),
            GenericOrder::from(&request.submit),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenericCancel {
    pub local_order_id: InternalOrderId,
    pub exchange_order_id: Option<VenueOrderId>,
}

impl GenericCancel {
    pub fn new(
        local_order_id: impl Into<InternalOrderId>,
        exchange_order_id: Option<VenueOrderId>,
    ) -> Self {
        Self {
            local_order_id: local_order_id.into(),
            exchange_order_id,
        }
    }
}

impl From<&CancelOrderRequest> for GenericCancel {
    fn from(request: &CancelOrderRequest) -> Self {
        Self::new(
            request.internal_order_id.clone(),
            request.venue_order_id.clone(),
        )
    }
}
