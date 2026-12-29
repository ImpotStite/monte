/// A single quote replacement fits inline. Larger batches spill to the heap.
pub type OrderRequests = smallvec::SmallVec<[OrderRequest; 2]>;

mod error;
mod event;
mod fees;
mod fill_ids;
mod limits;
pub mod live_wake;
mod manager;
mod order;
mod reject;
mod replace;
mod request;
mod transitions;
mod venue;

pub use error::{BatchSendError, ExecutionError, OrderManagerError};
pub use event::{FillLiquidity, GroupFill, OrderEvent};
pub use fees::FeeBps;
pub use limits::{ExecutionLimits, GuardedExecutionVenue};
pub use manager::{OrderManager, PRUNED_ORDER_RETENTION_NS, actor_order_status};
pub use order::{CancelOrderIdentifier, LiveOrder, OrderStatus};
pub use reject::{
    CANCEL_BATCH_ROLLBACK_REASON, ORDER_ALREADY_FILLED_REASON, REPLACED_ORDER_GONE_REASON,
    RejectKind, RejectReason,
};
pub use replace::Replacement;
pub use request::{
    CancelOrderRequest, GenericCancel, GenericOrder, GenericReplace, OrderRequest,
    ReplaceOrderRequest, SubmitOrderRequest, split_replaces,
};
pub use transitions::fill_slack;
pub use venue::{
    ExecutionVenue, FundingPayment, Gateway, RecordingExecutionVenue, TimedActionLifecycle,
    TimedOrderEvent, VenueTime,
};

#[cfg(test)]
mod tests;
