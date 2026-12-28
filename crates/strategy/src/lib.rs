pub use monte_actors::{HoldRange, OrderSizeRules, SideFairValues, StrategyMode};
mod cancel_identifier;
mod cancel_recovery;
pub mod engine;
mod feed_indices;
mod flat;
mod hold;
pub use hold::{TradingHold, TradingHoldError};
mod order_minimum;
pub mod pnl_mark;
mod price_collar;
#[cfg(feature = "profiling")]
mod profile;
mod rate_limit_backoff;
pub mod runner;
pub mod runtime;
pub mod state;
mod submit_reject_policy;
mod valuation_batch;
pub use valuation_batch::ValuationBatch;

use monte_core::{InstrumentId, SignalId};
pub use monte_engine::*;
pub use cancel_identifier::{cancel_identifier_for_exchange, cancel_identifier_for_instrument};
pub use engine::*;
pub use feed_indices::TradedBookPrices;
pub use order_minimum::OrderMinimumNotice;
#[cfg(feature = "profiling")]
pub use profile::StrategyEngineProfile;
pub use runner::*;
pub use runtime::*;
pub use state::*;
use std::fmt;
pub use submit_reject_policy::{ConsecutiveRejectLimits, SubmitRejectPolicyConfig};

#[derive(Clone, Debug, PartialEq)]
pub enum StrategyBuildError {
    MissingField {
        owner: String,
        field: &'static str,
    },
    InvalidNumericField {
        owner: String,
        field: &'static str,
    },
    InvalidField {
        owner: String,
        field: &'static str,
        message: String,
    },
    UnknownValuationSignal {
        owner: String,
        valuation: SignalId,
    },
    InvalidTickSize {
        instrument: InstrumentId,
        tick_size: f64,
    },
}

impl fmt::Display for StrategyBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingField { owner, field } => {
                write!(f, "{owner}.{field}: missing required field")
            }
            Self::InvalidNumericField { owner, field } => {
                write!(f, "{owner}.{field}: must be a finite number")
            }
            Self::InvalidField {
                owner,
                field,
                message,
            } => {
                write!(f, "{owner}.{field}: {message}")
            }
            Self::UnknownValuationSignal { owner, valuation } => {
                write!(f, "{owner}.valuation: unknown signal {valuation}")
            }
            Self::InvalidTickSize {
                instrument,
                tick_size,
            } => {
                write!(
                    f,
                    "{instrument}: tick size must be positive and finite, got {tick_size}"
                )
            }
        }
    }
}

impl std::error::Error for StrategyBuildError {}

#[cfg(test)]
mod tests;
