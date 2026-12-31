use crate::fill_ids::FillIds;
use monte_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, StrategyId, TimeInForce, Timestamp,
    VenueOrderId,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderStatus {
    PendingSubmit,
    /// On the book: accepted, and not yet fully filled, canceled, or expired.
    /// A partial fill leaves the order resting with less remaining.
    Resting,
    Filled,
    /// A cancel sent for an order that was resting.
    PendingCancel,
    /// A cancel sent before the venue acknowledged the submit.
    PendingSubmitAndCancel,
    /// Off the book, awaiting a full fill or the outstanding partial
    /// fills of a canceled modify version.
    /// It cannot be cancelled or modified, and its fills still apply.
    PendingFill,
    Canceled,
    Rejected,
    Expired,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CancelOrderIdentifier {
    #[default]
    InternalOrderId,
    VenueOrderId,
}

impl CancelOrderIdentifier {
    pub fn can_cancel_pending_submit(self) -> bool {
        matches!(self, Self::InternalOrderId)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LiveOrder {
    pub internal_order_id: InternalOrderId,
    pub venue_order_id: Option<VenueOrderId>,
    pub strategy_id: StrategyId,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub price: f64,
    pub quantity: f64,
    pub remaining_quantity: f64,
    pub filled_quantity: f64,
    pub fee_quote: f64,
    pub status: OrderStatus,
    /// Whether the latest fill reached us after we sent a cancel, or a modify
    /// replacing this order. An order that expires sets it for the fills still
    /// to come. Read it as each fill is applied, since the next changes it.
    ///
    /// A fill that matches several modifies sets it only if we were canceling
    /// all of them at the first such fill, and later ones keep that answer.
    pub filled_while_canceling: bool,
    pub created_timestamp: Timestamp,
    pub updated_timestamp: Timestamp,
    /// The order this one replaces: a modify cancels the parent and submits
    /// this order in one venue request.
    pub parent_internal_order_id: Option<InternalOrderId>,
    /// Original submit for modifies that share one client order ID. This
    /// survives gaps in the open orders when replies arrive out of order.
    pub modify_root: Option<InternalOrderId>,
    /// The order replacing this one, while a modify of it is outstanding. A
    /// rejected cancel clears it: that modify failed and left this one resting.
    pub replaced_by: Option<InternalOrderId>,
    /// Present only on a closed accounting record for an ambiguous fill.
    pub group_members: Option<Box<[InternalOrderId]>>,
    /// Numeric suffix assigned at submit, used to index resting orders oldest first.
    pub(crate) nonce: u64,
    pub(crate) fill_ids: FillIds,
    /// The members of `fill_ids` the venue has since cancelled.
    pub(crate) reversed_fill_ids: FillIds,
}

impl LiveOrder {
    pub fn is_open(&self) -> bool {
        matches!(
            self.status,
            OrderStatus::PendingSubmit
                | OrderStatus::Resting
                | OrderStatus::PendingCancel
                | OrderStatus::PendingSubmitAndCancel
                | OrderStatus::PendingFill
        )
    }

    pub fn is_cancelable(&self) -> bool {
        self.is_cancelable_with(CancelOrderIdentifier::InternalOrderId)
    }

    pub fn is_cancelable_with(&self, cancel_identifier: CancelOrderIdentifier) -> bool {
        if self.time_in_force != TimeInForce::Gtc {
            return false;
        }

        match cancel_identifier {
            CancelOrderIdentifier::InternalOrderId => matches!(
                self.status,
                OrderStatus::PendingSubmit | OrderStatus::Resting
            ),
            CancelOrderIdentifier::VenueOrderId => {
                self.status == OrderStatus::Resting && self.venue_order_id.is_some()
            }
        }
    }

    pub fn is_modifiable(&self) -> bool {
        self.status == OrderStatus::Resting
            && self.order_type == OrderType::Limit
            && self.time_in_force == TimeInForce::Gtc
    }

    pub fn is_resting(&self) -> bool {
        self.is_open() && self.time_in_force == TimeInForce::Gtc
    }

    /// An IOC the venue has not answered in full yet: its unfilled quantity
    /// can still fill.
    pub fn is_open_ioc(&self) -> bool {
        self.is_open() && self.time_in_force == TimeInForce::Ioc
    }
}
