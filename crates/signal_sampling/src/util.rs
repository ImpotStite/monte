use monte_config::{ArchiveSource, FeedSettings, SignalSamplingConfig};
use monte_core::{InstrumentId, Timestamp};
use monte_market_data::replay::{HistoricalArchiveSource, HistoricalFeedSource};
use anyhow::{Context, Result, anyhow, bail};
use chrono::DateTime;
use serde_json::Value as JsonValue;
use std::collections::{BTreeMap, BTreeSet};

const DEFAULT_INIT_LOOKBACK_NS: Timestamp = 10 * 1_000_000_000;

pub(crate) fn feed_sources_from_settings(
    feed_settings: &BTreeMap<InstrumentId, FeedSettings>,
) -> BTreeMap<InstrumentId, HistoricalFeedSource> {
    feed_settings
        .iter()
        .filter_map(|(instrument, settings)| {
            let source = match settings.archive_source {
                Some(ArchiveSource::Native) => HistoricalFeedSource {
                    source: HistoricalArchiveSource::Native,
                    channel: settings.archive_channel.clone(),
                },
                Some(ArchiveSource::External) => {
                    HistoricalFeedSource::external(settings.archive_channel.clone())
                }
                None => HistoricalFeedSource::external(Some(settings.archive_channel.clone()?)),
            };
            Some((instrument.clone(), source))
        })
        .collect()
}

pub(crate) fn feed_instruments_from_config(
    config: &SignalSamplingConfig,
) -> Result<BTreeSet<InstrumentId>> {
    let mut instruments = BTreeSet::new();
    for feed in &config.feeds {
        match feed.params.get("instrument") {
            Some(JsonValue::String(instrument)) => {
                instruments.insert(InstrumentId::from(instrument.as_str()));
            }
            Some(_) => bail!("feeds[].instrument must be a string"),
            None => bail!("feeds[] missing instrument"),
        }
    }
    if instruments.is_empty() {
        bail!("feeds[] must include at least one instrument");
    }
    Ok(instruments)
}
pub(crate) fn init_ns_from_config(
    config: &SignalSamplingConfig,
    start_ns: Timestamp,
) -> Result<Timestamp> {
    match config.init_ts.as_ref() {
        Some(value) => required_timestamp_ns(Some(value), "init_ts"),
        None => Ok(start_ns.saturating_sub(DEFAULT_INIT_LOOKBACK_NS)),
    }
}

pub(crate) fn required_timestamp_ns(value: Option<&JsonValue>, field: &str) -> Result<Timestamp> {
    let value = value.ok_or_else(|| anyhow!("{field} is required"))?;
    match value {
        JsonValue::Number(number) => {
            if let Some(value) = number.as_u64() {
                Ok(value)
            } else if let Some(value) = number.as_i64() {
                Timestamp::try_from(value).with_context(|| format!("{field} must be non-negative"))
            } else {
                bail!("{field} must be an integer nanosecond timestamp")
            }
        }
        JsonValue::String(value) => parse_timestamp_ns(value),
        _ => bail!("{field} must be an integer nanosecond timestamp or RFC3339 string"),
    }
}

fn parse_timestamp_ns(value: &str) -> Result<Timestamp> {
    let mut normalized = value.replace(" GMT", "Z");
    if normalized.ends_with('Z') {
        normalized.truncate(normalized.len() - 1);
        normalized.push_str("+00:00");
    }
    let parsed = DateTime::parse_from_rfc3339(&normalized)
        .with_context(|| format!("invalid timestamp {value}"))?;
    let timestamp_ns = parsed
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("timestamp out of range: {value}"))?;
    Timestamp::try_from(timestamp_ns)
        .with_context(|| format!("timestamp must be non-negative: {value}"))
}
