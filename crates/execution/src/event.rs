use crate::RejectReason;
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillLiquidity {
    Passive,
    Aggressive,
    Unknown,
}

/// A trade on a terminal venue order with ambiguous request attribution.
/// The adapter must verify that all candidates have the same price and
/// original quantity in venue units before emitting this event.
#[derive(Clone, Debug, PartialEq)]
pub struct GroupFill {
    pub candidates: Vec<InternalOrderId>,
    pub venue_order_id: VenueOrderId,
    pub fill_id: String,
    pub liquidity: FillLiquidity,
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
    pub fee_quote: f64,
    pub transaction_hash: Option<String>,
}

impl GroupFill {
    /// Only for terminal orders whose fills have been reconciled by venue ID.
    /// The accounting ID cannot be mistaken for an individual request nonce.
    pub fn into_event(mut self, timestamp: Timestamp) -> OrderEvent {
        self.candidates.sort_unstable();
        OrderEvent::GroupFill {
            timestamp,
            internal_order_id: self.accounting_id(),
            fill: Box::new(self),
        }
    }

    pub(crate) fn accounting_id(&self) -> InternalOrderId {
        let first = self.candidates.first().map_or("", |id| id.as_str());
        let prefix = first.rsplit_once('|').map_or(first, |(prefix, _)| prefix);
        format!("{prefix}|group-{}", self.venue_order_id).into()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum OrderEvent {
    /// Input only. The manager returns a Filled event on a closed accounting record.
    GroupFill {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        fill: Box<GroupFill>,
    },
    Accepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        venue_order_id: VenueOrderId,
        transaction_hash: Option<String>,
    },
    Rejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: RejectReason,
        transaction_hash: Option<String>,
    },
    CancelAccepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
    CancelRejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: RejectReason,
        transaction_hash: Option<String>,
    },
    Filled {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        fill_id: String,
        liquidity: FillLiquidity,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
        /// The transaction the trade happened in, on an on-chain venue.
        transaction_hash: Option<String>,
        /// The venue reports the order left the book with this fill, so no
        /// more fills will come. The order is filled even if the quantities
        /// leave a remainder: a venue can drop an untradeable dust remainder
        /// rather than fill it.
        left_book: bool,
    },
    /// The venue cancelled a trade it had already reported as a fill. The
    /// side, price, quantity and fee are the original fill's: applying this
    /// takes them back out of position, cash and fees. The order's status and
    /// remaining quantity do not change.
    FillReversed {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        /// The ID of the fill being reversed.
        fill_id: String,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
    },
    Expired {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
}

impl OrderEvent {
    pub fn internal_order_id(&self) -> &InternalOrderId {
        match self {
            Self::GroupFill {
                internal_order_id, ..
            }
            | Self::Accepted {
                internal_order_id, ..
            }
            | Self::Rejected {
                internal_order_id, ..
            }
            | Self::CancelAccepted {
                internal_order_id, ..
            }
            | Self::CancelRejected {
                internal_order_id, ..
            }
            | Self::Filled {
                internal_order_id, ..
            }
            | Self::FillReversed {
                internal_order_id, ..
            }
            | Self::Expired {
                internal_order_id, ..
            } => internal_order_id,
        }
    }

    pub fn timestamp(&self) -> Timestamp {
        match self {
            Self::GroupFill { timestamp, .. }
            | Self::Accepted { timestamp, .. }
            | Self::Rejected { timestamp, .. }
            | Self::CancelAccepted { timestamp, .. }
            | Self::CancelRejected { timestamp, .. }
            | Self::Filled { timestamp, .. }
            | Self::FillReversed { timestamp, .. }
            | Self::Expired { timestamp, .. } => *timestamp,
        }
    }

    /// The transaction the event happened in, on an on-chain venue.
    pub fn transaction_hash(&self) -> Option<&str> {
        match self {
            Self::GroupFill { .. } | Self::FillReversed { .. } => None,
            Self::Accepted {
                transaction_hash, ..
            }
            | Self::Rejected {
                transaction_hash, ..
            }
            | Self::CancelAccepted {
                transaction_hash, ..
            }
            | Self::CancelRejected {
                transaction_hash, ..
            }
            | Self::Filled {
                transaction_hash, ..
            }
            | Self::Expired {
                transaction_hash, ..
            } => transaction_hash.as_deref(),
        }
    }

    pub fn set_timestamp(&mut self, timestamp: Timestamp) {
        match self {
            Self::GroupFill { timestamp: at, .. }
            | Self::Accepted { timestamp: at, .. }
            | Self::Rejected { timestamp: at, .. }
            | Self::CancelAccepted { timestamp: at, .. }
            | Self::CancelRejected { timestamp: at, .. }
            | Self::Filled { timestamp: at, .. }
            | Self::FillReversed { timestamp: at, .. }
            | Self::Expired { timestamp: at, .. } => *at = timestamp,
        }
    }
}
