use monte_core::{InternalOrderId, OrderId, Side, Timestamp, VenueOrderId};

#[derive(Clone, Debug, PartialEq)]
pub struct SimulatedExchangeOrder {
    pub timestamp: Timestamp,
    pub visible_timestamp: Timestamp,
    pub local_order_id: InternalOrderId,
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimulatedCancelRequest {
    pub timestamp: Timestamp,
    pub visible_timestamp: Timestamp,
    pub local_order_id: InternalOrderId,
    pub exchange_order_id: Option<VenueOrderId>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimulatedReplaceRequest {
    pub timestamp: Timestamp,
    pub visible_timestamp: Timestamp,
    pub parent_local_order_id: InternalOrderId,
    pub parent_exchange_order_id: Option<VenueOrderId>,
    pub local_order_id: InternalOrderId,
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimulatedOrder {
    pub(crate) post_only: bool,
    pub local_order_id: InternalOrderId,
    pub exchange_order_id: VenueOrderId,
    pub side: Side,
    pub price: f64,
    /// Price key used to track this order inside `LevelBook`. Equals `price` on
    /// every price-keyed venue, and holds the time-invariant canonical APY key
    /// on `PENDLELOB`.
    pub(crate) queue_price: f64,
    /// Exact public price tracked through Pendle clock refreshes.
    pub(crate) queue_slice_price: f64,
    /// Pricing clock timestamp active when `queue_price` was computed (used on
    /// `PENDLELOB` to project resting quotes at constant implied APY across
    /// Socket.IO clock refreshes).
    pub(crate) queue_pricing_ts: Timestamp,
    pub size: f64,
    pub remaining_size: f64,
    /// Kalshi fills still in transit, carried across native amends by receipt time.
    pub(crate) unreported_fills: Vec<(Timestamp, f64)>,
    pub attached_behind_order_id: Option<OrderId>,
    /// On a level venue, the order's place in its level's queue.
    pub(crate) level_queue: Option<crate::simulator::LevelQueuePosition>,
    pub accepted_timestamp: Timestamp,
    pub(crate) sequence: u64,
}
