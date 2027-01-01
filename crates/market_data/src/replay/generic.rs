//! Generic historical replay reader for canonical live envelopes archived by
//! `envelope_archiver` under
//! `MARKET_DATA_ROOT/external/<exchange_lower>/<instrument_lower>/<channel>/`.

use super::continuation::ReplayContinuation;
use super::recorded_markets::newest_definition_json;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::generic_archive::EXTERNAL_ARCHIVE_DIR;
use crate::generic_archive::writer::{sanitize_channel_component, sanitize_path_component};
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

/// Which historical archive layout a feed replays from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoricalArchiveSource {
    /// Built-in venue recorder archive only (never falls back to `external/`).
    Native,
    /// Generic canonical live-envelope archive under `MARKET_DATA_ROOT/external/`.
    External,
}

/// Explicit per-instrument historical archive selection for
/// [`super::HistoricalMarketDataReader`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoricalFeedSource {
    pub source: HistoricalArchiveSource,
    pub channel: Option<String>,
}

impl HistoricalFeedSource {
    pub fn native() -> Self {
        Self {
            source: HistoricalArchiveSource::Native,
            channel: None,
        }
    }

    pub fn external(channel: Option<String>) -> Self {
        Self {
            source: HistoricalArchiveSource::External,
            channel,
        }
    }
}

#[derive(Deserialize)]
struct ArchivedCanonicalEvent {
    #[serde(rename = "receivedTimestampNs")]
    received_timestamp_ns: i64,
    #[serde(rename = "eventTimestampNs")]
    #[allow(dead_code)]
    event_timestamp_ns: i64,
    #[serde(rename = "normalizedTimestampNs")]
    #[allow(dead_code)]
    normalized_timestamp_ns: Option<i64>,
    exchange: String,
    instrument: String,
    channel: String,
    #[serde(rename = "marketType")]
    #[allow(dead_code)]
    market_type: Option<String>,
    #[serde(rename = "publisherSequence")]
    publisher_sequence: Option<i64>,
    #[serde(default, rename = "publisherSessionId")]
    publisher_session_id: Option<String>,
    #[serde(default, rename = "sourceSequence")]
    source_sequence: Option<String>,
    #[serde(rename = "updatesJson")]
    updates_json: String,
}

#[derive(Clone)]
struct DecodedRow {
    packet_timestamp_ns: i64,
    trigger: std::sync::Arc<monte_core::MarketDataTrigger>,
    updates: Vec<MarketDataUpdate>,
}

pub(crate) struct GenericHistoricalSource;

impl GenericHistoricalSource {
    /// Whether `market_data_root/external/` contains an archived partition for
    /// `instrument`.
    pub(crate) fn has_archive(market_data_root: &Path, instrument: &InstrumentId) -> bool {
        resolve_partition_dir(market_data_root, instrument, None).is_ok()
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        channel: Option<&str>,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let partition_dir = resolve_partition_dir(market_data_root, instrument, channel)?;
        let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());
        let mut transient = Segments::transient();
        let segments = match continuation {
            Some(state) => state.segments(),
            None => &mut transient,
        };
        let paths = discover_avro_files(&partition_dir, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(&partition_dir, &paths, end_ns, instrument.as_str())?;
        }
        segments.retain(&paths);

        let canonical_target = monte_core::canonical_id(instrument.as_str());
        let mut events = Vec::new();
        for path in &paths {
            let rows = segments.rows_as(path, decode_row)?;
            for row in rows {
                if row.packet_timestamp_ns < start_ns || row.packet_timestamp_ns >= end_ns {
                    continue;
                }
                ensure!(
                    monte_core::canonical_id(row.trigger.instrument.as_str()) == canonical_target,
                    "external archive {} contains row for {}, expected {instrument}",
                    path.display(),
                    row.trigger.instrument
                );
                if !row.updates.is_empty() {
                    events.push(row.clone());
                }
            }
        }
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

        // Each archived row corresponds to one live NATS envelope; preserve
        // exact live packet boundaries rather than merging distinct envelopes
        // that happen to share a timestamp.
        #[cfg(feature = "profiling")]
        let normalize_start = replay_profile_start(profile.as_deref());
        let mut packets = Vec::with_capacity(events.len());
        for row in events {
            let mut packet = MarketDataPacket::new(row.updates);
            packet.archived_trigger = Some(row.trigger);
            packets.push(packet);
        }
        #[cfg(feature = "profiling")]
        if let (Some(profile), Some(normalize_start)) = (profile.as_deref_mut(), normalize_start) {
            profile.record_packet_normalize(normalize_start.elapsed());
        }
        Ok(packets)
    }
}

fn decode_row(row: ArchivedCanonicalEvent) -> Result<DecodedRow> {
    let timestamp_ns = Timestamp::try_from(row.received_timestamp_ns).with_context(|| {
        format!(
            "negative receivedTimestampNs ({}) for external instrument {}",
            row.received_timestamp_ns, row.instrument
        )
    })?;
    let canonical_instrument =
        crate::live_consume::canonical_instrument(&row.exchange, &row.instrument);
    let instrument = InstrumentId::from(canonical_instrument.as_str());
    let updates =
        crate::live_consume::decode_wire_updates(&row.updates_json, &instrument, timestamp_ns)
            .with_context(|| {
                format!(
                    "invalid updatesJson for external instrument {}",
                    row.instrument
                )
            })?;
    let packet_timestamp_ns = if let Some(first) = updates.first() {
        let first_ts = first.timestamp();
        ensure!(
            updates.iter().all(|update| update.timestamp() == first_ts),
            "archived external row for {} mixes update timestamps",
            row.instrument
        );
        i64::try_from(first_ts).context("update timestamp exceeds i64")?
    } else {
        row.received_timestamp_ns
    };
    Ok(DecodedRow {
        packet_timestamp_ns,
        trigger: std::sync::Arc::new(monte_core::MarketDataTrigger {
            exchange: row.exchange,
            instrument,
            channel: Some(row.channel),
            publisher_session_id: row.publisher_session_id,
            publisher_sequence: row
                .publisher_sequence
                .map(u64::try_from)
                .transpose()
                .context("negative publisherSequence")?,
            source_sequence: row
                .source_sequence
                .as_deref()
                .map(str::parse)
                .transpose()
                .context("invalid sourceSequence")?,
        }),
        updates,
    })
}

/// Locate the channel partition directory under
/// `MARKET_DATA_ROOT/external/<exchange_lower>/<instrument_lower>/<channel>/`.
/// When `channel` is `Some(ch)`, requires that exact channel partition; when
/// `None`, prefers `default`, falls back to the unique channel directory under
/// `<exchange_lower>/<instrument_lower>/`, and finally checks
/// `market_definition` headers under `<exchange_lower>/*/*`.
pub(crate) fn resolve_partition_dir(
    market_data_root: &Path,
    instrument: &InstrumentId,
    channel: Option<&str>,
) -> Result<PathBuf> {
    let (exchange, symbol) = instrument
        .as_str()
        .split_once('.')
        .ok_or_else(|| anyhow!("instrument must have exchange prefix: {instrument}"))?;
    let exchange_dir_name = sanitize_path_component(exchange, "exchange")?;
    let symbol_dir_name = sanitize_path_component(symbol, "instrument")?;
    let requested_channel = channel.map(sanitize_channel_component).transpose()?;
    let exchange_root = market_data_root
        .join(EXTERNAL_ARCHIVE_DIR)
        .join(&exchange_dir_name);
    let direct_instrument_dir = exchange_root.join(&symbol_dir_name);
    if let Some(ref channel_dir_name) = requested_channel {
        let direct_channel_dir = direct_instrument_dir.join(channel_dir_name);
        if direct_channel_dir.is_dir() {
            return Ok(direct_channel_dir);
        }
    } else if direct_instrument_dir.is_dir() {
        return pick_channel_dir(&direct_instrument_dir, instrument);
    }

    let canonical_target = monte_core::canonical_id(instrument.as_str());
    let mut matches = Vec::new();
    if let Ok(entries) = fs::read_dir(&exchange_root) {
        let mut inst_dirs: Vec<PathBuf> = entries
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect();
        inst_dirs.sort();
        for inst_dir in inst_dirs {
            if let Some(ref channel_dir_name) = requested_channel {
                let channel_dir = inst_dir.join(channel_dir_name);
                if channel_dir.is_dir()
                    && newest_definition_json(&channel_dir)
                        .is_some_and(|raw| definition_names(&raw, canonical_target.as_ref()))
                {
                    matches.push(channel_dir);
                }
                continue;
            }
            let Ok(channels) = fs::read_dir(&inst_dir) else {
                continue;
            };
            let mut channel_dirs: Vec<PathBuf> = channels
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| path.is_dir())
                .collect();
            channel_dirs.sort();
            for channel_dir in channel_dirs {
                let Some(raw) = newest_definition_json(&channel_dir) else {
                    continue;
                };
                if definition_names(&raw, canonical_target.as_ref()) {
                    matches.push(channel_dir);
                }
            }
        }
    }
    if let Some(ch) = channel {
        return match matches.len() {
            1 => Ok(matches.remove(0)),
            0 => bail!(
                "no external market archive found under {} for instrument {instrument} on channel {ch:?}",
                exchange_root.display()
            ),
            _ => bail!(
                "multiple external market archives found under {} for {instrument} on channel {ch:?}",
                exchange_root.display()
            ),
        };
    }
    let default_matches: Vec<&PathBuf> = matches
        .iter()
        .filter(|dir| dir.file_name().and_then(|name| name.to_str()) == Some("default"))
        .collect();
    match default_matches.len() {
        1 => return Ok(default_matches[0].clone()),
        n if n > 1 => bail!(
            "multiple external default archives found under {} for {instrument}",
            exchange_root.display()
        ),
        _ => {}
    }
    match matches.len() {
        1 => Ok(matches.remove(0)),
        0 => bail!(
            "no external market archive found under {} for instrument {instrument}",
            exchange_root.display()
        ),
        _ => bail!(
            "multiple external channels found under {} for {instrument} without a default channel",
            exchange_root.display()
        ),
    }
}

fn pick_channel_dir(instrument_dir: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
    let default_dir = instrument_dir.join("default");
    if default_dir.is_dir() {
        return Ok(default_dir);
    }
    let mut channels: Vec<PathBuf> = fs::read_dir(instrument_dir)
        .with_context(|| format!("failed to read {}", instrument_dir.display()))?
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_dir()
                && !path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with('.'))
        })
        .collect();
    channels.sort();
    match channels.len() {
        1 => Ok(channels.remove(0)),
        0 => bail!(
            "no channel directory found under {} for instrument {instrument}",
            instrument_dir.display()
        ),
        _ => {
            let names = channels
                .iter()
                .filter_map(|path| path.file_name().and_then(|name| name.to_str()))
                .collect::<Vec<_>>()
                .join(", ");
            bail!(
                "multiple channels ({names}) under {} for {instrument} and no default channel",
                instrument_dir.display()
            )
        }
    }
}

fn definition_names(raw: &[u8], canonical_target: &str) -> bool {
    serde_json::from_slice::<serde_json::Value>(raw)
        .ok()
        .and_then(|value| {
            value
                .get("instrument")
                .and_then(serde_json::Value::as_str)
                .map(|name| monte_core::canonical_id(name) == canonical_target)
        })
        .unwrap_or(false)
}
