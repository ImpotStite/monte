use anyhow::{Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use monte_core::Timestamp;

pub(crate) fn timestamp_u64(timestamp_ns: i64) -> Result<Timestamp> {
    Timestamp::try_from(timestamp_ns).context("market-data timestamp must be non-negative")
}

pub(crate) fn format_timestamp(timestamp_ns: Timestamp) -> String {
    DateTime::<Utc>::from_timestamp_nanos(timestamp_ns as i64)
        .to_rfc3339_opts(SecondsFormat::Nanos, true)
}

pub(crate) fn format_timestamp_pair(timestamp_ns: Timestamp) -> String {
    format!("{timestamp_ns} [{}]", format_timestamp(timestamp_ns))
}
