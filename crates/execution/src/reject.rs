//! Why a venue refused an order or a cancel, and what kind of refusal that
//! is, which decides how much of it the strategy tolerates.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Why a submit or cancel was refused. Each variant is a reason the strategy
/// or the order manager treats differently, or a family of local checks; the
/// text a variant carries is the venue's own description, which is what logs
/// and post-trade records show.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectReason {
    // Refused before anything was sent: the order breaks a rule the venue
    // publishes, so sending it again fails the same way.
    /// A price off the venue's tick, out of its range, or not writable in
    /// its units.
    InvalidPrice(String),
    /// A size off the venue's grid, under its minimum quantity, over its
    /// maximum, or not writable in its units.
    InvalidSize(String),
    /// An order worth less than the venue's minimum value.
    BelowMinimumValue(String),
    /// Any other order the venue refuses locally: a reused or unknown
    /// order ID, an order type it does not take, a mismatched instrument.
    InvalidOrder(String),

    // What a market that moved does to an order: routine for a market maker.
    /// A post-only order that would have crossed the book.
    PostOnlyWouldCross(String),
    /// The venue is taking only post-only orders for now, as around a restart
    /// of its matching engine, so it refused one that could trade at once.
    PostOnlyMode(String),
    /// A cancel of an order that had already filled; its fill is on the
    /// way. The order waits for it in `OrderStatus::PendingFill`.
    OrderAlreadyFilled,
    /// A cancel or replace of an order no longer resting.
    OrderNotLive(String),
    /// The new order of a replace whose parent had already left the book.
    ReplacedOrderGone,
    /// A cancel rolled back with the batch it was in, as when a replace's
    /// new order is refused: the order rests untouched and needs a cancel of
    /// its own. Also a new order refused only because another order in its
    /// atomic batch was, which carries the batch's real reason.
    BatchRolledBack,
    /// A pipelined modify ran last and its order is still resting.
    ModifyOvertaken,
    /// A canceled version of a shared client order ID still owes fills.
    ModifyFillPending,
    /// No free order slot or client order ID right now, while earlier
    /// orders are still leaving the book.
    NoFreeSlot(String),

    // The venue refused for another reason.
    /// The transaction reverted, with its decoded reason where there is one.
    Reverted(String),
    /// The venue's rate limit: it took nothing. One burst of requests can
    /// draw several at once, answered together. The reject policies leave it
    /// to the strategy's rate-limit backoff, which mutes the venue's submits
    /// or delays its cancels for a while; see `rate_limit_backoff`.
    RateLimited(String),
    /// An error the venue reported: insufficient balance or margin, an
    /// outcome it did not account for.
    VenueError(String),

    // Not known to have reached the venue.
    /// The request was not sent, or not known to have run: a lost
    /// connection, a reconnect, an intent that expired unsent.
    NotSent(String),
    /// Recovery refused the request locally or confirmed that it cannot
    /// execute, for example by consuming its nonce. Keep retry cooldowns
    /// without advancing the strategy's stop counters.
    Reconnecting(String),
}

/// How much of a reject the strategy tolerates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RejectKind {
    /// Refused before anything was sent. The same order fails the same way
    /// every time, so a repeat is a bug in what the strategy sends.
    LocalCheck,
    /// What a moving market does to orders. Routine, though a long run of
    /// them means the venue or our view of it is wrong.
    Expected,
    /// The venue refused for another reason; repeats are a problem.
    Unexpected,
    /// Not known to have reached the venue: the venue's health, not the
    /// order's.
    UnknownOutcome,
}

impl RejectReason {
    pub fn kind(&self) -> RejectKind {
        match self {
            Self::InvalidPrice(_)
            | Self::InvalidSize(_)
            | Self::BelowMinimumValue(_)
            | Self::InvalidOrder(_) => RejectKind::LocalCheck,
            Self::PostOnlyWouldCross(_)
            | Self::PostOnlyMode(_)
            | Self::OrderAlreadyFilled
            | Self::OrderNotLive(_)
            | Self::ReplacedOrderGone
            | Self::ModifyOvertaken
            | Self::ModifyFillPending
            | Self::BatchRolledBack
            | Self::NoFreeSlot(_) => RejectKind::Expected,
            Self::Reverted(_) | Self::RateLimited(_) | Self::VenueError(_) => {
                RejectKind::Unexpected
            }
            Self::Reconnecting(_) | Self::NotSent(_) => RejectKind::UnknownOutcome,
        }
    }

    /// A stable name for the reason, for logs a reader filters on rather
    /// than parsing venue text.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidPrice(_) => "invalid_price",
            Self::InvalidSize(_) => "invalid_size",
            Self::BelowMinimumValue(_) => "below_minimum_value",
            Self::InvalidOrder(_) => "invalid_order",
            Self::PostOnlyWouldCross(_) => "post_only_would_cross",
            Self::PostOnlyMode(_) => "post_only_mode",
            Self::OrderAlreadyFilled => "order_already_filled",
            Self::OrderNotLive(_) => "order_not_live",
            Self::ReplacedOrderGone => "replaced_order_gone",
            Self::ModifyOvertaken => "modify_overtaken",
            Self::ModifyFillPending => "modify_fill_pending",
            Self::BatchRolledBack => "batch_rolled_back",
            Self::NoFreeSlot(_) => "no_free_slot",
            Self::Reverted(_) => "reverted",
            Self::RateLimited(_) => "rate_limited",
            Self::VenueError(_) => "venue_error",
            Self::NotSent(_) => "not_sent",
            Self::Reconnecting(_) => "reconnecting",
        }
    }

    /// The venue's description, or the fixed one of a reason that has none.
    pub fn message(&self) -> &str {
        match self {
            Self::OrderAlreadyFilled => ORDER_ALREADY_FILLED_REASON,
            Self::ReplacedOrderGone => REPLACED_ORDER_GONE_REASON,
            Self::ModifyFillPending => "canceled modify version awaiting fills",
            Self::ModifyOvertaken => "pipelined modify executed out of order",
            Self::BatchRolledBack => CANCEL_BATCH_ROLLBACK_REASON,
            Self::InvalidPrice(message)
            | Self::InvalidSize(message)
            | Self::BelowMinimumValue(message)
            | Self::InvalidOrder(message)
            | Self::PostOnlyWouldCross(message)
            | Self::PostOnlyMode(message)
            | Self::OrderNotLive(message)
            | Self::NoFreeSlot(message)
            | Self::RateLimited(message)
            | Self::Reverted(message)
            | Self::VenueError(message)
            | Self::Reconnecting(message)
            | Self::NotSent(message) => message,
        }
    }
}

impl fmt::Display for RejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

/// A reason equals the text it shows, as tests compare it with.
impl PartialEq<str> for RejectReason {
    fn eq(&self, other: &str) -> bool {
        self.message() == other
    }
}

impl PartialEq<&str> for RejectReason {
    fn eq(&self, other: &&str) -> bool {
        self.message() == *other
    }
}

/// The text of [`RejectReason::BatchRolledBack`].
pub const CANCEL_BATCH_ROLLBACK_REASON: &str = "atomic cancel/replace batch reverted";

/// The text of [`RejectReason::OrderAlreadyFilled`]. Venues use it only when
/// the order is known to have left the book by a fill, usually one market
/// data has not delivered yet; a cancel refused for any other reason, such as
/// a rate limit, leaves the order resting.
pub const ORDER_ALREADY_FILLED_REASON: &str = "order already filled";

/// The text of [`RejectReason::ReplacedOrderGone`].
pub const REPLACED_ORDER_GONE_REASON: &str = "replaced order already left the book";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_reason_shows_the_text_it_always_has() {
        assert_eq!(
            RejectReason::OrderAlreadyFilled.to_string(),
            "order already filled"
        );
        assert_eq!(
            RejectReason::BatchRolledBack.to_string(),
            "atomic cancel/replace batch reverted"
        );
        assert_eq!(
            RejectReason::ReplacedOrderGone.to_string(),
            "replaced order already left the book"
        );
        assert_eq!(
            RejectReason::InvalidSize("size 1e-11 is below one size unit".to_owned()).to_string(),
            "size 1e-11 is below one size unit"
        );
    }

    #[test]
    fn reasons_sort_into_their_kinds() {
        let text = || "x".to_owned();
        for (reason, kind) in [
            (RejectReason::InvalidPrice(text()), RejectKind::LocalCheck),
            (RejectReason::InvalidSize(text()), RejectKind::LocalCheck),
            (
                RejectReason::BelowMinimumValue(text()),
                RejectKind::LocalCheck,
            ),
            (RejectReason::InvalidOrder(text()), RejectKind::LocalCheck),
            (
                RejectReason::PostOnlyWouldCross(text()),
                RejectKind::Expected,
            ),
            (RejectReason::PostOnlyMode(text()), RejectKind::Expected),
            (RejectReason::OrderAlreadyFilled, RejectKind::Expected),
            (RejectReason::OrderNotLive(text()), RejectKind::Expected),
            (RejectReason::ReplacedOrderGone, RejectKind::Expected),
            (RejectReason::BatchRolledBack, RejectKind::Expected),
            (RejectReason::NoFreeSlot(text()), RejectKind::Expected),
            (RejectReason::Reverted(text()), RejectKind::Unexpected),
            (RejectReason::RateLimited(text()), RejectKind::Unexpected),
            (RejectReason::VenueError(text()), RejectKind::Unexpected),
            (RejectReason::NotSent(text()), RejectKind::UnknownOutcome),
            (
                RejectReason::Reconnecting(text()),
                RejectKind::UnknownOutcome,
            ),
        ] {
            assert_eq!(reason.kind(), kind, "{reason:?}");
        }
    }

    /// Codes are a log contract: the live viewer, for one, filters on them.
    #[test]
    fn every_reason_has_its_own_code() {
        let text = || "x".to_owned();
        let codes: Vec<_> = [
            RejectReason::InvalidPrice(text()),
            RejectReason::InvalidSize(text()),
            RejectReason::BelowMinimumValue(text()),
            RejectReason::InvalidOrder(text()),
            RejectReason::PostOnlyWouldCross(text()),
            RejectReason::PostOnlyMode(text()),
            RejectReason::OrderAlreadyFilled,
            RejectReason::OrderNotLive(text()),
            RejectReason::ReplacedOrderGone,
            RejectReason::BatchRolledBack,
            RejectReason::NoFreeSlot(text()),
            RejectReason::Reverted(text()),
            RejectReason::RateLimited(text()),
            RejectReason::VenueError(text()),
            RejectReason::NotSent(text()),
            RejectReason::Reconnecting(text()),
        ]
        .iter()
        .map(RejectReason::code)
        .collect();
        assert_eq!(
            codes,
            [
                "invalid_price",
                "invalid_size",
                "below_minimum_value",
                "invalid_order",
                "post_only_would_cross",
                "post_only_mode",
                "order_already_filled",
                "order_not_live",
                "replaced_order_gone",
                "batch_rolled_back",
                "no_free_slot",
                "reverted",
                "rate_limited",
                "venue_error",
                "not_sent",
                "reconnecting",
            ]
        );
    }
}
