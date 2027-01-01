//! The exchange simulator used by strategy simulation. It consumes the same
//! normalized market-data packets as live code and emits the same normalized
//! order events as a live venue adapter: accepts, rejects, cancels, and fills.
//! It is deterministic for a fixed market-data input, simulator config,
//! strategy config, and software version.
//!
//! The queue and fill rules are in `docs/concepts/simulator-fill-model/README.md`.

pub mod candles;
mod config;
mod filled_orders;
mod latency_trace;
mod multi;
mod orders;
mod records;
mod reject_reason;
mod simulator;
mod util;
mod venue_time;

pub use config::{
    DEFAULT_CANCEL_AHEAD_EXPONENT, KrakenFuturesRules, LatencyModel, LevelQueueModel,
    LighterAccountType, MAX_PENDLE_TAKER_FEE_PER_YEAR_BPS, OrderBookExchangeSimulatorConfig,
    OrderBookExchangeSimulatorConfigError, RequestLatency, SimulatorClock, SimulatorTimeline,
};
pub use latency_trace::{LatencyLeg, LatencySample, LatencyTrace, LatencyTraceError};
pub use multi::{
    GasLimits, GasPrice, GasPrices, MultiInstrumentOrderBookExchangeSimulator, SimulatedGas,
};
pub use orders::{
    SimulatedCancelRequest, SimulatedExchangeOrder, SimulatedOrder, SimulatedReplaceRequest,
};
pub use records::{SimulatedFillLogRecord, SimulatedOrderLogRecord};
pub use reject_reason::RejectReason;
pub use simulator::level_queue_probe::LevelQueueEstimate;
pub use simulator::{
    BookCrossFills, OrderBookExchangeSimulator, QualifyingOrders, RewardRanges, RewardSample,
    VenueActivity, VenueActivityKind,
};
pub use venue_time::{VenueTimeClock, supports_venue_time, venue_time_packets};

#[cfg(test)]
mod tests;
