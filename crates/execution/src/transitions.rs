use crate::{FillLiquidity, LiveOrder, OrderManagerError, OrderStatus, RejectReason};
use monte_core::{Side, TimeInForce, Timestamp, VenueOrderId};

/// The submit reached the book. A cancel sent before the ack is still in
/// flight; a late ack after a fill only records the venue order ID.
pub(crate) fn apply_accepted(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    venue_order_id: VenueOrderId,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingSubmit => {
            order.venue_order_id = Some(venue_order_id);
            order.status = OrderStatus::Resting;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::PendingSubmitAndCancel => {
            order.venue_order_id = Some(venue_order_id);
            order.status = OrderStatus::PendingCancel;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Resting | OrderStatus::PendingCancel | OrderStatus::PendingFill => {
            if order.venue_order_id.is_some() {
                return Ok(false);
            }
            order.venue_order_id = Some(venue_order_id);
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Canceled | OrderStatus::Filled | OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "accepted")),
    }
}

pub(crate) fn apply_rejected(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    _reason: &RejectReason,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingSubmit | OrderStatus::PendingSubmitAndCancel => {
            order.status = OrderStatus::Rejected;
            order.remaining_quantity = 0.0;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Rejected => Ok(false),
        _ => Err(invalid_transition(order, "rejected")),
    }
}

pub(crate) fn apply_cancel_accepted(
    order: &mut LiveOrder,
    timestamp: Timestamp,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingCancel
        | OrderStatus::PendingSubmitAndCancel
        | OrderStatus::PendingFill => {
            order.status = OrderStatus::Canceled;
            order.remaining_quantity = 0.0;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Canceled | OrderStatus::Filled | OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "cancel_accepted")),
    }
}

/// The cancel failed, so the order is back where it was before the cancel,
/// unless it failed because the order already filled: then it is off the book
/// and waits in `PendingFill` for that fill, so nothing cancels or modifies it
/// again. A cancel reject for an order that has already left the book changes
/// nothing. A modify's cancel is the modify: failing it leaves this order no
/// longer being replaced.
pub(crate) fn apply_cancel_rejected(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    reason: &RejectReason,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingCancel | OrderStatus::Resting
            if *reason == RejectReason::ModifyFillPending =>
        {
            order.status = OrderStatus::PendingFill;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::PendingCancel => {
            order.status = if *reason == RejectReason::OrderAlreadyFilled {
                OrderStatus::PendingFill
            } else {
                OrderStatus::Resting
            };
            order.replaced_by = None;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::PendingSubmitAndCancel => {
            order.status = if *reason == RejectReason::OrderAlreadyFilled {
                OrderStatus::PendingFill
            } else {
                OrderStatus::PendingSubmit
            };
            order.replaced_by = None;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Resting
        | OrderStatus::PendingFill
        | OrderStatus::Filled
        | OrderStatus::Canceled
        | OrderStatus::Rejected
        | OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "cancel_rejected")),
    }
}

/// How far a fill may exceed what is left of its order before it is refused.
/// What is left is the order quantity less the f64 fills so far, so it can sit
/// a few ulps below the venue's exact figure: 1000 less a 376.7138423393 fill
/// leaves 623.2861576606999, and the venue then fills the last 623.2861576607.
/// The same rounding can leave a few ulps above zero once fills add up to the
/// order: 4000 less 2817.2 leaves 1182.8000000000002, and a last fill of
/// 1182.8 leaves 2.3e-13. An absolute `f64::EPSILON` only covers either for
/// quantities below about 1, so the slack scales with the order. A fill within
/// it fills what is left, and a remainder within it is no remainder.
pub fn fill_slack(order_quantity: f64) -> f64 {
    f64::EPSILON.max(order_quantity.abs() * 1e-12)
}

/// Relative tolerance for passive fill-price validation against the order's
/// limit price, absorbing venue raw-tick conversion (`1e-6` on KURU2) and
/// derived average-price rounding (e.g. HelloTrade settle).
fn passive_price_slack(order_price: f64) -> f64 {
    f64::EPSILON.max(order_price.abs() * 1e-5)
}

/// Relative tolerance for aggressive/unknown fill-price validation against the
/// order's limit price, absorbing venues whose trade events report net-of-fee
/// effective prices (such as Crystal IOC fills).
fn aggressive_price_slack(order_price: f64) -> f64 {
    f64::EPSILON.max(order_price.abs() * 2e-3)
}

/// Whether time alone can carry this order's fills past its submitted price.
///
/// A resting `PENDLELOB` order is an implied rate, not a price. As maturity
/// nears, the price of a rate rises for `PT` and falls for `YT`, so a `PT` bid
/// and a `YT` ask fill at a worse price than the one submitted, at the same rate.
fn price_drifts_past_limit(order: &LiveOrder) -> bool {
    let token = order
        .instrument
        .as_str()
        .strip_prefix("PENDLELOB.")
        .and_then(|rest| rest.split_once('.'))
        .map(|(_chain, token)| token);
    let drifting = match order.side {
        Side::Buy => "PT_",
        Side::Sell => "YT_",
    };
    token.is_some_and(|token| token.starts_with(drifting))
}

/// How far settling whole token units can move the price of a passive fill.
///
/// `PENDLELOB` settles markets with 6 decimals in units of 0.000001, and rounds
/// against the maker: a sale pays up to a unit less, a purchase costs up to a
/// unit more. On a fill of a few `YT`, that is far more than the price slack.
fn settlement_slack(order: &LiveOrder, quantity: f64) -> f64 {
    if order.instrument.as_str().starts_with("PENDLELOB.") {
        1e-6 / quantity
    } else {
        0.0
    }
}

fn validate_fill_price(
    order: &LiveOrder,
    liquidity: FillLiquidity,
    price: f64,
    quantity: f64,
) -> Result<(), OrderManagerError> {
    // Both passive (including CLMM LP-range fills that execute strictly better
    // than order.price) and aggressive fills must not execute worse than the
    // order's limit price. Untrusted KURU2 market-data passive fills enforce
    // an additional two-sided match against order.price at the runtime boundary.
    // The price of a Pendle rate never leaves `(0, 1)`, however long it drifts.
    if liquidity == FillLiquidity::Passive && price < 1.0 && price_drifts_past_limit(order) {
        return Ok(());
    }
    let slack = match liquidity {
        FillLiquidity::Passive => {
            passive_price_slack(order.price) + settlement_slack(order, quantity)
        }
        FillLiquidity::Aggressive | FillLiquidity::Unknown => aggressive_price_slack(order.price),
    };
    let violates_limit = match order.side {
        Side::Buy => price > order.price + slack,
        Side::Sell => price < order.price - slack,
    };
    if violates_limit {
        return Err(OrderManagerError::InvalidOrder {
            field: "price",
            message: format!(
                "fill price {price} is worse than {} limit price {}",
                order.side.as_str(),
                order.price
            ),
        });
    }
    Ok(())
}

/// Polymarket spends the USDC of an IOC buy's quantity at its limit price, so
/// a better price brings more shares. The simulator fills only the quantity.
pub(crate) fn add_better_price_shares(order: &mut LiveOrder, price: f64, quantity: f64) {
    if order.instrument.as_str().starts_with("POLYMARKET.")
        && order.side == Side::Buy
        && order.time_in_force == TimeInForce::Ioc
        && price < order.price
    {
        // The last 0.0001 USDC covers how the venue rounds each match.
        let extra = (quantity * (order.price - price) + 1e-4) / order.price;
        order.quantity += extra;
        if order.is_open() {
            order.remaining_quantity += extra;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_fill(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    fill_id: &str,
    liquidity: FillLiquidity,
    side: Side,
    price: f64,
    quantity: f64,
    fee_quote: f64,
) -> Result<bool, OrderManagerError> {
    validate_positive_finite("price", price)?;
    validate_positive_finite("quantity", quantity)?;
    // A negative fee is a maker rebate (for example on Crystal).
    if !fee_quote.is_finite() {
        return Err(OrderManagerError::InvalidOrder {
            field: "fee_quote",
            message: "must be finite".to_owned(),
        });
    }

    if order.fill_ids.contains(fill_id) {
        return Ok(false);
    }

    if matches!(order.status, OrderStatus::Canceled | OrderStatus::Expired) {
        return apply_fill_after_cancel(
            order, timestamp, fill_id, liquidity, side, price, quantity, fee_quote,
        );
    }

    if !matches!(
        order.status,
        OrderStatus::PendingSubmit
            | OrderStatus::Resting
            | OrderStatus::PendingCancel
            | OrderStatus::PendingSubmitAndCancel
            | OrderStatus::PendingFill
    ) {
        return Err(invalid_transition(order, "filled"));
    }
    if order.side != side {
        return Err(OrderManagerError::InvalidOrder {
            field: "side",
            message: "fill side does not match order side".to_owned(),
        });
    }
    validate_fill_price(order, liquidity, price, quantity)?;
    if quantity > order.remaining_quantity + fill_slack(order.quantity) {
        return Err(OrderManagerError::InvalidOrder {
            field: "quantity",
            message: "fill quantity exceeds remaining order quantity".to_owned(),
        });
    }

    // A fill shows the order reached the book, so a cancel sent before the
    // ack now waits like any other.
    let was_pending_cancel = matches!(
        order.status,
        OrderStatus::PendingCancel | OrderStatus::PendingSubmitAndCancel
    );
    order.fill_ids.insert(fill_id);
    order.filled_quantity += quantity;
    order.remaining_quantity = (order.remaining_quantity - quantity).max(0.0);
    order.fee_quote += fee_quote;
    order.filled_while_canceling = is_canceling(order.status);
    order.status = if order.remaining_quantity <= fill_slack(order.quantity) {
        order.remaining_quantity = 0.0;
        OrderStatus::Filled
    } else if was_pending_cancel {
        OrderStatus::PendingCancel
    } else if order.status == OrderStatus::PendingFill {
        OrderStatus::PendingFill
    } else {
        OrderStatus::Resting
    };
    order.updated_timestamp = timestamp;
    Ok(true)
}

/// The venue reported the order left the book with a fill, so whatever the
/// fill quantities leave is a remainder no fill will ever take: for example
/// one raw size unit a venue discarded as dust. The order is filled, which
/// also ends a `PendingFill` wait. Runs after the fill is applied.
pub(crate) fn apply_left_book(order: &mut LiveOrder, timestamp: Timestamp) -> bool {
    if !matches!(
        order.status,
        OrderStatus::PendingSubmit
            | OrderStatus::Resting
            | OrderStatus::PendingCancel
            | OrderStatus::PendingSubmitAndCancel
            | OrderStatus::PendingFill
    ) {
        return false;
    }
    order.remaining_quantity = 0.0;
    order.status = OrderStatus::Filled;
    order.updated_timestamp = timestamp;
    true
}

/// A fill can reach us after its order's cancel was acknowledged: the venue
/// filled part of the order, then the cancel removed the rest. On KURU2 the
/// cancel's receipt arrives before the market data carrying a trade one block
/// earlier. The fill still happened, so it counts; the order stays canceled.
/// The same holds after an expiry: an order waiting in `PendingFill` can see
/// its remainder expire before the fill its cancel reject promised arrives.
/// It can be for at most the quantity the order had not filled.
#[allow(clippy::too_many_arguments)]
fn apply_fill_after_cancel(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    fill_id: &str,
    liquidity: FillLiquidity,
    side: Side,
    price: f64,
    quantity: f64,
    fee_quote: f64,
) -> Result<bool, OrderManagerError> {
    if order.side != side {
        return Err(OrderManagerError::InvalidOrder {
            field: "side",
            message: "fill side does not match order side".to_owned(),
        });
    }
    validate_fill_price(order, liquidity, price, quantity)?;
    let unfilled = order.quantity - order.filled_quantity;
    if quantity > unfilled + fill_slack(order.quantity) {
        return Err(OrderManagerError::InvalidOrder {
            field: "quantity",
            message: "fill after cancel exceeds the order's unfilled quantity".to_owned(),
        });
    }
    order.fill_ids.insert(fill_id);
    order.filled_quantity += quantity;
    order.fee_quote += fee_quote;
    // Once expired, it depends on what the order was before. The record of an
    // ambiguous fill is created canceled, so it keeps what its candidates were.
    order.filled_while_canceling |=
        order.status == OrderStatus::Canceled && order.group_members.is_none();
    order.updated_timestamp = timestamp;
    Ok(true)
}

/// The venue cancelled a trade after reporting it. The fill comes off the
/// order's totals once, however often the venue repeats the cancellation. Its
/// ID stays known, so a repeat of the original fill cannot bring it back.
pub(crate) fn apply_fill_reversed(
    order: &mut LiveOrder,
    timestamp: Timestamp,
    fill_id: &str,
    side: Side,
    quantity: f64,
    fee_quote: f64,
) -> Result<bool, OrderManagerError> {
    validate_positive_finite("quantity", quantity)?;
    let invalid = |field: &'static str, message: &str| OrderManagerError::InvalidOrder {
        field,
        message: message.to_owned(),
    };
    if !order.fill_ids.contains(fill_id) {
        return Err(invalid("fill_id", "reversed fill was never applied"));
    }
    if order.side != side {
        return Err(invalid(
            "side",
            "reversed fill side does not match order side",
        ));
    }
    if order.reversed_fill_ids.contains(fill_id) {
        return Ok(false);
    }
    if quantity > order.filled_quantity + fill_slack(order.quantity) {
        return Err(invalid(
            "quantity",
            "reversal exceeds the order's filled quantity",
        ));
    }
    order.reversed_fill_ids.insert(fill_id);
    order.filled_quantity = (order.filled_quantity - quantity).max(0.0);
    order.fee_quote -= fee_quote;
    order.updated_timestamp = timestamp;
    Ok(true)
}

/// The venue ended what was left of the order without a fill. That includes
/// an order waiting in `PendingFill`: its cancel was refused because it left
/// the book, and leaving partly filled, the rest expired rather than filled.
pub(crate) fn apply_expired(
    order: &mut LiveOrder,
    timestamp: Timestamp,
) -> Result<bool, OrderManagerError> {
    match order.status {
        OrderStatus::PendingSubmit
        | OrderStatus::Resting
        | OrderStatus::PendingCancel
        | OrderStatus::PendingSubmitAndCancel
        | OrderStatus::PendingFill => {
            order.filled_while_canceling = is_canceling(order.status);
            order.status = OrderStatus::Expired;
            order.remaining_quantity = 0.0;
            order.updated_timestamp = timestamp;
            Ok(true)
        }
        OrderStatus::Expired => Ok(false),
        _ => Err(invalid_transition(order, "expired")),
    }
}

/// Whether we have sent a cancel that the venue has not refused, or refused
/// only because the order had already filled (`PendingFill`).
fn is_canceling(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::PendingCancel | OrderStatus::PendingSubmitAndCancel | OrderStatus::PendingFill
    )
}

fn invalid_transition(order: &LiveOrder, event: &'static str) -> OrderManagerError {
    OrderManagerError::InvalidTransition {
        internal_order_id: order.internal_order_id.clone(),
        status: order.status,
        event,
    }
}

pub(crate) fn validate_positive_finite(
    field: &'static str,
    value: f64,
) -> Result<(), OrderManagerError> {
    if value.is_finite() && value > 0.0 {
        Ok(())
    } else {
        Err(OrderManagerError::InvalidOrder {
            field,
            message: "must be positive and finite".to_owned(),
        })
    }
}
