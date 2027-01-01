use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, LevelEvent, load_level_packets_with_segment_transform};
use super::recorded_markets::{MARKET_DEFINITION_KEY, find_market_dir};
use crate::level_events::ArchivedTradeSide;
use anyhow::{Context, Result, anyhow};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use monte_venues::kalshi::MarketDefinition;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    book_trade_type: None,
    // The Kalshi recorder writes a full book snapshot on subscribe and every minute.
    seeds_from_snapshot: true,
};

pub(crate) struct KalshiHistoricalSource;

impl KalshiHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        load_level_packets_with_segment_transform(
            &ARCHIVE,
            &market_dir(market_data_root, instrument)?,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            scale_segment_events,
            #[cfg(feature = "profiling")]
            profile,
        )
    }
}

/// Read `contract_size` from this segment's own `market_definition` header and
/// normalize raw wire contract prices/sizes into base units (`price / cs`,
/// `size * cs`). Because this runs per segment, replay stays continuous even
/// across a `contract_size` change between segments.
fn scale_segment_events(path: &Path, events: &mut [LevelEvent]) -> Result<()> {
    let contract_size = segment_contract_size(path)?;
    if (contract_size - 1.0).abs() <= 1e-12 {
        return Ok(());
    }
    for event in events {
        event.scale_by_contract_size(contract_size);
    }
    Ok(())
}

fn segment_contract_size(path: &Path) -> Result<f64> {
    let raw = crate::avro_decode::read_header_metadata(path, MARKET_DEFINITION_KEY)
        .with_context(|| {
            format!(
                "failed to read Avro header metadata from {}",
                path.display()
            )
        })?
        .ok_or_else(|| {
            anyhow!(
                "Kalshi Avro segment {} is missing {MARKET_DEFINITION_KEY} header metadata",
                path.display()
            )
        })?;
    let def: MarketDefinition = serde_json::from_slice(&raw).with_context(|| {
        format!(
            "failed to parse Kalshi market_definition header in {}",
            path.display()
        )
    })?;
    def.contract_size_f64()
        .map_err(|e| anyhow!("invalid contract_size in {}: {e}", path.display()))
}

/// The market directory `instrument` is recorded in, named by its newest
/// segment's `market_definition` header under `kalshi/event/events/` or
/// `kalshi/perp/events/`.
fn market_dir(market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
    find_market_dir(
        market_data_root,
        "kalshi",
        &["event", "perp"],
        "KALSHI",
        instrument.as_str(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::{Codec, Schema, Writer, types::Value};
    use monte_engine::MarketDataUpdatePayload;
    use monte_venues::kalshi::KalshiCategory;
    use std::fs::{self, File};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn write_kalshi_perp_segment(
        dir: &Path,
        start_ns: i64,
        end_ns: i64,
        contract_size: &str,
        wire_bid: f64,
        wire_ask: f64,
        wire_qty: f64,
    ) {
        let schema = Schema::parse_str(include_str!("../../schemas/kalshi_market_event.avsc"))
            .expect("schema must parse");
        let def = MarketDefinition {
            schema_version: 1,
            instrument: "KALSHI.PERP.BTCUSDP".to_owned(),
            category: KalshiCategory::Perp,
            ticker: "KXBTCPERP".to_owned(),
            market_id: None,
            event_ticker: None,
            kind: "perp".to_owned(),
            quote: "USD".to_owned(),
            tick_size: "0.0001".to_owned(),
            price_ranges: Vec::new(),
            fractional_trading_enabled: false,
            min_order_size: "1.00".to_owned(),
            contract_size: Some(contract_size.to_owned()),
            underlying_multiplier: Some("1.000000".to_owned()),
            exchange_index: Some(0),
            market_version: Some(1),
        };
        let seg_dir = dir.join("2026/12/14");
        fs::create_dir_all(&seg_dir).unwrap();
        let file = File::create(seg_dir.join(format!("{start_ns}_{end_ns}.avro"))).unwrap();
        let mut writer = Writer::with_codec(&schema, file, Codec::Null);
        writer
            .add_user_metadata(
                MARKET_DEFINITION_KEY.to_owned(),
                serde_json::to_string(&def).unwrap(),
            )
            .unwrap();
        let row = Value::Record(vec![
            (
                "eventType".to_owned(),
                Value::Enum(1, "Snapshot".to_owned()),
            ),
            ("sequenceNumber".to_owned(), Value::Long(1)),
            (
                "sourceSequence".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "exchangeClock".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("timestampNs".to_owned(), Value::Long(start_ns)),
            (
                "eventTimestampNs".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "receivedTimestampNs".to_owned(),
                Value::Long(start_ns + 1_000),
            ),
            ("ticker".to_owned(), Value::String("KXBTCPERP".to_owned())),
            (
                "symbol".to_owned(),
                Value::String("PERP.BTCUSDP".to_owned()),
            ),
            (
                "snapshotKind".to_owned(),
                Value::Long(crate::kalshi::VENUE_SNAPSHOT),
            ),
            (
                "payload".to_owned(),
                Value::Union(
                    0,
                    Box::new(Value::Record(vec![
                        (
                            "bids".to_owned(),
                            Value::Array(vec![Value::Record(vec![
                                ("price".to_owned(), Value::Double(wire_bid)),
                                ("size".to_owned(), Value::Double(wire_qty)),
                            ])]),
                        ),
                        (
                            "asks".to_owned(),
                            Value::Array(vec![Value::Record(vec![
                                ("price".to_owned(), Value::Double(wire_ask)),
                                ("size".to_owned(), Value::Double(wire_qty)),
                            ])]),
                        ),
                    ])),
                ),
            ),
        ]);
        writer.append(row).unwrap();
        writer.flush().unwrap();
    }

    #[test]
    fn per_segment_contract_size_stays_continuous_across_spec_change() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("kalshi-cs-test-{}-{nonce}", std::process::id()));
        let partition = root.join("kalshi/perp/events/BTCUSDP");
        let t0: i64 = 1_797_206_400_000_000_000;
        let t1: i64 = t0 + 10_000_000_000;
        let t2: i64 = t1 + 10_000_000_000;

        // Segment 1: contract_size = 0.0001 BTC -> wire 4.4945 / 4.4946, 237 contracts
        write_kalshi_perp_segment(&partition, t0, t1, "0.000100", 4.4945, 4.4946, 237.0);
        // Segment 2: contract_size changed 10x to 0.001 BTC -> wire 44.945 / 44.946, 23.7 contracts
        write_kalshi_perp_segment(&partition, t1, t2, "0.001000", 44.945, 44.946, 23.7);

        let packets = KalshiHistoricalSource
            .load_packets(
                &root,
                &InstrumentId::from("KALSHI.PERP.BTCUSDP"),
                t0 as u64,
                t2 as u64,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        let _ = fs::remove_dir_all(&root);
        assert_eq!(packets.len(), 2);
        for pkt in &packets {
            let MarketDataUpdatePayload::Snapshot(monte_feed::SnapshotUpdate::BookSnapshot(snap)) =
                &pkt.updates()[0].payload
            else {
                panic!("expected BookSnapshot");
            };
            assert!((snap.bids[0].price - 44_945.0).abs() < 1e-6);
            assert!((snap.asks[0].price - 44_946.0).abs() < 1e-6);
            assert!((snap.bids[0].quantity() - 0.0237).abs() < 1e-12);
        }
    }
}
