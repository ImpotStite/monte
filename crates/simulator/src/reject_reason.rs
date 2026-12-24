use monte_execution::{ORDER_ALREADY_FILLED_REASON, REPLACED_ORDER_GONE_REASON};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    DuplicateSimulatedOrder,
    MaximumOrderNotional,
    InvalidTick,
    InvalidAmendQuantity,
    /// A modify of a partially filled order on a venue that refuses one.
    ModifyOfPartialFill,
    PostOnlyWouldCrossSimulatedLiquidity,
    PostOnlyWouldCrossRestingLiquidity,
    UnknownSimulatedOrder,
    /// A cancel of an order that has already fully filled, as a live venue
    /// refuses it.
    OrderAlreadyFilled,
    /// A replace whose parent had already left the book.
    ReplacedOrderGone,
    /// A resting price that no implied rate can give, at 0, 1 or beyond.
    PriceOutOfRange,
    /// A passive or resting order on an AMM venue that only accepts IOC swaps.
    PassiveOrderUnsupported,
}

impl RejectReason {
    pub fn id(self) -> &'static str {
        match self {
            Self::DuplicateSimulatedOrder => "duplicate_simulated_order",
            Self::MaximumOrderNotional => "maximum_order_notional",
            Self::InvalidTick => "invalid_tick",
            Self::InvalidAmendQuantity => "invalid_amend_quantity_for_order",
            Self::ModifyOfPartialFill => "cannot_modify_partial_fill",
            Self::PostOnlyWouldCrossSimulatedLiquidity => {
                "post_only_would_cross_simulated_liquidity"
            }
            Self::PostOnlyWouldCrossRestingLiquidity => "post_only_would_cross_resting_liquidity",
            Self::UnknownSimulatedOrder => "unknown_simulated_order",
            Self::OrderAlreadyFilled => ORDER_ALREADY_FILLED_REASON,
            Self::ReplacedOrderGone => REPLACED_ORDER_GONE_REASON,
            Self::PriceOutOfRange => "price_out_of_range",
            Self::PassiveOrderUnsupported => "passive_order_unsupported",
        }
    }
}

impl RejectReason {
    /// The reason as a live venue reports it, sorted the same way, with the
    /// simulator's ID as its text.
    pub fn execution_reason(self) -> monte_execution::RejectReason {
        use monte_execution::RejectReason as Execution;
        let id = self.id().to_owned();
        match self {
            Self::DuplicateSimulatedOrder | Self::PassiveOrderUnsupported => {
                Execution::InvalidOrder(id)
            }
            Self::MaximumOrderNotional | Self::InvalidAmendQuantity => Execution::InvalidSize(id),
            Self::ModifyOfPartialFill => Execution::VenueError(id),
            Self::InvalidTick | Self::PriceOutOfRange => Execution::InvalidPrice(id),
            Self::PostOnlyWouldCrossSimulatedLiquidity
            | Self::PostOnlyWouldCrossRestingLiquidity => Execution::PostOnlyWouldCross(id),
            Self::UnknownSimulatedOrder => Execution::OrderNotLive(id),
            Self::OrderAlreadyFilled => Execution::OrderAlreadyFilled,
            Self::ReplacedOrderGone => Execution::ReplacedOrderGone,
        }
    }
}

impl fmt::Display for RejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.id())
    }
}
