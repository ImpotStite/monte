//! Re-exports of the shared live feed-health engine ([`monte_engine::live_feed_health`])
//! and NATS market-data subject resolution ([`monte_market_data::live_consume::subjects`])
//! used by both `monte_bot` and `monte_signal_runner`.

pub(crate) use monte_engine::live_feed_health::*;
pub(crate) use monte_market_data::live_consume::subjects::{
    FeedSubjectOverride, ResolvedSubjects, SubjectCheckPolicy, resolve_subjects,
};

#[cfg(test)]
mod tests;
