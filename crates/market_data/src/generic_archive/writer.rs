use crate::live_consume::EnvelopeMeta;
use crate::recorder_common::{AvroCodecChoice, optional_long_value, optional_value};
use crate::rotating_writer::{
    RotatingAvroWriter, RotatingWriterSpec, recover_unfinalized_files_under,
};
use anyhow::{Context, Result, anyhow, ensure};
use apache_avro::{Schema as AvroSchema, types::Value as AvroValue};
use monte_core::Timestamp;
use monte_engine::MarketDataPacket;
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::LazyLock,
    time::Duration,
};

pub const CANONICAL_MARKET_EVENT_SCHEMA: &str =
    include_str!("../../schemas/canonical_market_event.avsc");

static SCHEMA: LazyLock<AvroSchema> = LazyLock::new(|| {
    AvroSchema::parse_str(CANONICAL_MARKET_EVENT_SCHEMA)
        .expect("canonical_market_event.avsc must be valid Avro schema")
});

pub(crate) fn canonical_schema() -> &'static AvroSchema {
    &SCHEMA
}

/// Distinguishes per-message validation failures (which the archiver logs and
/// skips so a single bad message cannot crash archival of healthy feeds) from
/// fatal archive I/O or rotation errors (which fail fast).
#[derive(Debug)]
pub(crate) enum WritePacketError {
    InvalidMessage(anyhow::Error),
    ArchiveIo(anyhow::Error),
}

/// Sanitize a single directory component for the `external/` archive layout.
/// Refuses empty strings and any leading-dot name (`.` / `..` / `.writer.lock` / `.hidden`).
pub(crate) fn sanitize_path_component(raw: &str, label: &str) -> Result<String> {
    let sanitized: String = raw
        .trim()
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('_')
        .to_owned();
    ensure!(
        !sanitized.is_empty() && !sanitized.starts_with('.'),
        "invalid {label} path component: {raw:?}"
    );
    Ok(sanitized)
}

/// Channel names must round-trip exactly through archive selection.
pub(crate) fn sanitize_channel_component(raw: &str) -> Result<String> {
    ensure!(
        !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_lowercase()
            || b.is_ascii_digit() || matches!(b, b'_' | b'-')),
        "invalid channel path component: {raw:?}"
    );
    Ok(raw.to_owned())
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PartitionId {
    exchange_dir: String,
    instrument_dir: String,
    channel_dir: String,
}

#[derive(Debug, Default)]
pub(crate) struct SequenceTracker {
    last_session_id: Option<String>,
    last_publisher_sequence: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SequenceGap {
    pub(crate) expected: u64,
    pub(crate) actual: u64,
    pub(crate) missed: u64,
}

impl SequenceTracker {
    /// Track per-session `publisher_sequence` continuity. Resets cleanly when
    /// `publisher_session_id` changes and reports a gap whenever `sequence`
    /// jumps past `last + 1` within the same session.
    pub(crate) fn observe(
        &mut self,
        session_id: Option<&str>,
        sequence: Option<u64>,
    ) -> Option<SequenceGap> {
        if self.last_session_id.as_deref() != session_id {
            self.last_session_id = session_id.map(str::to_owned);
            self.last_publisher_sequence = sequence;
            return None;
        }
        let seq = sequence?;
        match self.last_publisher_sequence {
            Some(prev) if seq > prev.saturating_add(1) => {
                let expected = prev.saturating_add(1);
                let missed = seq - expected;
                self.last_publisher_sequence = Some(seq);
                Some(SequenceGap {
                    expected,
                    actual: seq,
                    missed,
                })
            }
            Some(prev) if seq > prev => {
                self.last_publisher_sequence = Some(seq);
                None
            }
            Some(_) => None,
            None => {
                self.last_publisher_sequence = Some(seq);
                None
            }
        }
    }
}

struct StreamWriter {
    canonical_instrument: String,
    writer: RotatingAvroWriter,
    last_row_ts_ns: i64,
    last_wall_ns: i64,
}

impl StreamWriter {
    fn estimated_now_ns(&self, wall_now_ns: i64) -> i64 {
        self.last_row_ts_ns
            .saturating_add(wall_now_ns.saturating_sub(self.last_wall_ns).max(0))
    }
}

/// Manages one UTC-aligned [`RotatingAvroWriter`] per archived
/// `(exchange, instrument, channel)` stream under `MARKET_DATA_ROOT/external/`.
pub(crate) struct EnvelopeArchiveWriters {
    archive_dir: PathBuf,
    segment_duration: Option<Duration>,
    codec: AvroCodecChoice,
    streams: BTreeMap<PartitionId, StreamWriter>,
    sequences: BTreeMap<PartitionId, SequenceTracker>,
    sequence_gaps_detected: u64,
}

impl EnvelopeArchiveWriters {
    pub(crate) fn new(
        archive_dir: PathBuf,
        segment_duration: Option<Duration>,
        codec: AvroCodecChoice,
    ) -> Self {
        recover_unfinalized_files_under(&archive_dir, codec.codec(), "EnvelopeArchiver");
        Self {
            archive_dir,
            segment_duration,
            codec,
            streams: BTreeMap::new(),
            sequences: BTreeMap::new(),
            sequence_gaps_detected: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn sequence_gaps_detected(&self) -> u64 {
        self.sequence_gaps_detected
    }

    /// Observe an empty-updates `Data` envelope so `publisher_sequence`
    /// tracking stays continuous without creating an empty Avro segment.
    pub(crate) fn observe_empty_envelope(&mut self, meta: &EnvelopeMeta) {
        if let Ok((_, _, partition)) = partition_for_meta(meta) {
            self.check_sequence(&partition, meta);
        }
    }

    fn check_sequence(&mut self, partition: &PartitionId, meta: &EnvelopeMeta) {
        let tracker = self.sequences.entry(partition.clone()).or_default();
        if let Some(gap) = tracker.observe(
            meta.publisher_session_id.as_deref(),
            meta.publisher_sequence,
        ) {
            self.sequence_gaps_detected = self.sequence_gaps_detected.saturating_add(1);
            eprintln!(
                "envelope_archiver: sequence gap on {}/{} (session={}): expected {}, got {} (missed {})",
                meta.instrument,
                partition.channel_dir,
                meta.publisher_session_id.as_deref().unwrap_or("<none>"),
                gap.expected,
                gap.actual,
                gap.missed
            );
        }
    }

    pub(crate) fn write_packet(
        &mut self,
        meta: &EnvelopeMeta,
        packet: &MarketDataPacket,
        wall_now_ns: i64,
    ) -> std::result::Result<(), WritePacketError> {
        let (exchange_upper, _, partition) =
            partition_for_meta(meta).map_err(WritePacketError::InvalidMessage)?;
        // Replay filters rows by packet time, even for non-flat updates
        // whose embedded timestamp differs from the envelope receive time.
        let packet_ns = i64::try_from(packet.timestamp())
            .context("packetTimestampNs exceeds i64")
            .map_err(WritePacketError::InvalidMessage)?;
        let received_timestamp_ns = i64::try_from(
            meta.received_ts_ns.unwrap_or_else(|| packet.timestamp()),
        )
        .context("receivedTimestampNs exceeds i64")
        .map_err(WritePacketError::InvalidMessage)?;
        let event_timestamp_ns =
            i64::try_from(meta.event_ts_ns.unwrap_or_else(|| packet.timestamp()))
                .context("eventTimestampNs exceeds i64")
                .map_err(WritePacketError::InvalidMessage)?;
        let normalized_timestamp_ns = meta
            .normalized_ts_ns
            .map(i64::try_from)
            .transpose()
            .context("normalizedTimestampNs exceeds i64")
            .map_err(WritePacketError::InvalidMessage)?;
        let publisher_sequence = meta
            .publisher_sequence
            .map(i64::try_from)
            .transpose()
            .context("publisherSequence exceeds i64")
            .map_err(WritePacketError::InvalidMessage)?;
        let canonical_instrument = monte_core::canonical_id(meta.instrument.as_str()).into_owned();
        if let Some(existing) = self.streams.get(&partition) {
            if existing.canonical_instrument != canonical_instrument {
                return Err(WritePacketError::InvalidMessage(anyhow!(
                    "partition {}/{}/{} already archives {} and cannot also archive {}",
                    partition.exchange_dir,
                    partition.instrument_dir,
                    partition.channel_dir,
                    existing.canonical_instrument,
                    canonical_instrument
                )));
            }
            if let Some(cutoff_ns) = existing.writer.monotonic_cutoff_ns()
                && packet_ns < cutoff_ns
            {
                return Err(WritePacketError::InvalidMessage(anyhow!(
                    "late packet for {}/{} has packetTimestampNs {} before segment cutoff {}",
                    meta.instrument,
                    partition.channel_dir,
                    packet_ns,
                    cutoff_ns
                )));
            }
        }
        let wire_updates = crate::live_publish::flat_live_updates_for_timestamp(
            packet.updates().to_vec(),
            Some(received_timestamp_ns as Timestamp),
        );
        let updates_json = crate::live_publish::encode_live_updates(&wire_updates)
            .context("failed to serialize canonical LiveMarketDataUpdate array")
            .map_err(WritePacketError::InvalidMessage)?;
        self.check_sequence(&partition, meta);

        let row = AvroValue::Record(vec![
            ("packetTimestampNs".to_owned(), AvroValue::Long(packet_ns)),
            (
                "receivedTimestampNs".to_owned(),
                AvroValue::Long(received_timestamp_ns),
            ),
            (
                "eventTimestampNs".to_owned(),
                AvroValue::Long(event_timestamp_ns),
            ),
            (
                "normalizedTimestampNs".to_owned(),
                optional_long_value(normalized_timestamp_ns),
            ),
            (
                "exchange".to_owned(),
                AvroValue::String(exchange_upper.clone()),
            ),
            (
                "instrument".to_owned(),
                AvroValue::String(meta.instrument.to_string()),
            ),
            (
                "channel".to_owned(),
                AvroValue::String(partition.channel_dir.clone()),
            ),
            (
                "marketType".to_owned(),
                optional_value(meta.market_type.clone().map(AvroValue::String)),
            ),
            (
                "publisherSequence".to_owned(),
                optional_long_value(publisher_sequence),
            ),
            (
                "publisherSessionId".to_owned(),
                optional_value(meta.publisher_session_id.clone().map(AvroValue::String)),
            ),
            ("updatesJson".to_owned(), AvroValue::String(updates_json)),
        ]);

        let stream = self.streams.entry(partition.clone()).or_insert_with(|| {
            let dataset_dir = self
                .archive_dir
                .join(&partition.exchange_dir)
                .join(&partition.instrument_dir);
            let market_definition = json!({
                "schema_version": 1,
                "instrument": meta.instrument.as_str(),
                "exchange": exchange_upper,
                "channel": partition.channel_dir,
            })
            .to_string();
            let metadata = vec![
                ("dataset_kind".to_owned(), "events".to_owned()),
                ("exchange".to_owned(), partition.exchange_dir.clone()),
                ("instrument".to_owned(), meta.instrument.to_string()),
                ("channel".to_owned(), partition.channel_dir.clone()),
                ("schema_version".to_owned(), "v1".to_owned()),
                ("market_definition".to_owned(), market_definition),
            ];
            let writer = RotatingAvroWriter::new(RotatingWriterSpec {
                schema: canonical_schema(),
                codec: self.codec.codec(),
                dataset_dir,
                market_dir: partition.channel_dir.clone(),
                metadata,
                recording_start_ns: received_timestamp_ns.min(packet_ns),
                segment_duration: self.segment_duration,
                label: "EnvelopeArchiver",
            });
            StreamWriter {
                canonical_instrument,
                writer,
                last_row_ts_ns: packet_ns,
                last_wall_ns: wall_now_ns,
            }
        });

        stream
            .writer
            .append(packet_ns, row)
            .map_err(WritePacketError::ArchiveIo)?;
        stream.last_row_ts_ns = stream.last_row_ts_ns.max(packet_ns);
        stream.last_wall_ns = wall_now_ns;
        Ok(())
    }

    pub(crate) fn close_expired(&mut self, wall_now_ns: i64) -> Result<()> {
        for stream in self.streams.values_mut() {
            let estimated_now = stream.estimated_now_ns(wall_now_ns);
            stream.writer.close_expired(estimated_now)?;
        }
        Ok(())
    }

    pub(crate) fn close_all(&mut self, wall_now_ns: i64) -> Result<()> {
        let mut first_error = None;
        for stream in self.streams.values_mut() {
            let estimated_now = stream.estimated_now_ns(wall_now_ns);
            if let Err(error) = stream.writer.close_at(estimated_now.max(stream.last_row_ts_ns.saturating_add(1)))
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

fn partition_for_meta(meta: &EnvelopeMeta) -> Result<(String, String, PartitionId)> {
    let (exchange_upper, symbol_upper) = split_canonical_instrument(meta);
    let partition = PartitionId {
        exchange_dir: sanitize_path_component(&exchange_upper, "exchange")?,
        instrument_dir: sanitize_path_component(&symbol_upper, "instrument")?,
        channel_dir: sanitize_channel_component(&meta.channel)?,
    };
    Ok((exchange_upper, symbol_upper, partition))
}

fn split_canonical_instrument(meta: &EnvelopeMeta) -> (String, String) {
    match meta.instrument.as_str().split_once('.') {
        Some((exchange, symbol)) if !exchange.is_empty() && !symbol.is_empty() => {
            (exchange.to_ascii_uppercase(), symbol.to_ascii_uppercase())
        }
        _ => (
            meta.exchange.to_ascii_uppercase(),
            meta.instrument.as_str().to_ascii_uppercase(),
        ),
    }
}
