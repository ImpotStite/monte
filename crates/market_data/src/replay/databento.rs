mod direct;

#[cfg(test)]
pub(crate) use direct::{check_databento_events, check_databento_snapshots};

use super::continuation::ReplayContinuation;
use super::recorded_markets::market_dir_name;
use super::segments::Segments;
use direct::read_snapshots_while;
use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_avro_files_cover_start,
    ensure_partition_covers_end,
};
use crate::databento::{
    ArchivedMboSnapshot, DatabentoTradeSideInferer, MboBookState, MboRecord, carries_trade,
};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use monte_feed::{BookOrder, FeedBookLevel, TradeUpdate};
use monte_venues::databento;
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{archived_optional_side, collect_packets};

pub(crate) struct DatabentoHistoricalSource;

impl DatabentoHistoricalSource {
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        mut continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let (market_dir, snapshots_dir, dataset) =
            self.market_dirs_for_instrument(market_data_root, instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        if dataset.book_schema.is_order_by_order() {
            return self.load_mbo_packets(
                &market_dir,
                &snapshots_dir,
                dataset,
                instrument,
                start_ns_i64,
                end_ns_i64,
                require_end_coverage,
                continuation,
                #[cfg(feature = "profiling")]
                profile,
            );
        }
        let mut raw_events = Vec::new();
        #[cfg(feature = "profiling")]
        let raw_events_before = raw_events.len();
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());
        let mut transient = Segments::transient();
        let segments = match continuation.as_deref_mut() {
            Some(state) => state.segments(),
            None => &mut transient,
        };
        self.read_events(
            segments,
            &market_dir,
            dataset,
            start_ns_i64,
            end_ns_i64,
            instrument.as_str(),
            None,
            require_end_coverage,
            &mut raw_events,
        )?;
        raw_events.sort_by_key(|event| (event.timestamp_ns, event.sequence_number));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            avro_start,
            raw_events.len().saturating_sub(raw_events_before),
        );

        let mut local_state = DatabentoTradeSideInferer::default();
        let side_inferer = match continuation {
            Some(state) => state.book::<DatabentoTradeSideInferer>(),
            None => &mut local_state,
        };
        collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            end_ns_i64,
            |event| event.apply_to_updates(instrument.clone(), side_inferer),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn load_mbo_packets(
        &self,
        events_dir: &Path,
        snapshots_dir: &Path,
        dataset: &databento::Dataset,
        instrument: &InstrumentId,
        start_ns_i64: i64,
        end_ns_i64: i64,
        require_end_coverage: bool,
        mut continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let mut local_book = MboBookState::default();
        let mut transient = Segments::transient();
        let seed_snapshot = if !continuation
            .as_deref_mut()
            .is_some_and(|state| state.book::<MboBookState>().is_complete())
        {
            find_seed_snapshot(snapshots_dir, start_ns_i64, end_ns_i64)?
        } else {
            None
        };

        let event_read_start = seed_snapshot
            .as_ref()
            .map_or(start_ns_i64, |snap| snap.snapshot_timestamp_ns.min(start_ns_i64));
        let require_start_coverage = seed_snapshot
            .as_ref()
            .map(|snap| snap.snapshot_timestamp_ns);

        let mut raw_events = Vec::new();
        #[cfg(feature = "profiling")]
        let raw_events_before = raw_events.len();
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());
        let segments = match continuation.as_deref_mut() {
            Some(state) => state.segments(),
            None => &mut transient,
        };
        self.read_events(
            segments,
            events_dir,
            dataset,
            event_read_start,
            end_ns_i64,
            instrument.as_str(),
            require_start_coverage,
            require_end_coverage,
            &mut raw_events,
        )?;
        raw_events.sort_by_key(|event| (event.timestamp_ns, event.sequence_number));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            avro_start,
            raw_events.len().saturating_sub(raw_events_before),
        );

        let book = match continuation {
            Some(state) => state.book::<MboBookState>(),
            None => &mut local_book,
        };

        let mut packets = Vec::new();
        let mut replay_events = Vec::new();
        if let Some(snap) = seed_snapshot {
            book.seed_from_snapshot(&snap);
            let snap_ts = snap.snapshot_timestamp_ns;
            let snap_seq = snap.sequence_number;
            let emit_ts = snap_ts.max(start_ns_i64);
            for event in raw_events {
                if event.timestamp_ns < snap_ts
                    || (event.timestamp_ns == snap_ts && event.sequence_number <= snap_seq)
                {
                    continue;
                }
                if event.timestamp_ns < emit_ts {
                    if let DatabentoRawEventKind::Mbo {
                        action,
                        side,
                        order_id,
                        price,
                        size,
                        flags,
                    } = &event.kind
                    {
                        book.apply_record(
                            instrument,
                            &MboRecord {
                                timestamp_ns: event.timestamp_ns,
                                action,
                                side: *side,
                                order_id,
                                price: *price,
                                size: *size,
                                flags: u8::try_from(*flags).unwrap_or(0),
                            },
                        );
                    }
                } else {
                    replay_events.push(event);
                }
            }
            if let Ok(ts) = Timestamp::try_from(emit_ts) {
                packets.push(MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
                    book.to_book_snapshot(ts, instrument.clone()),
                )]));
            }
        } else {
            replay_events = raw_events;
        }

        let mut event_packets = collect_packets(
            replay_events,
            |event| event.timestamp_ns,
            end_ns_i64,
            |event| match event.kind {
                DatabentoRawEventKind::Mbo {
                    action,
                    side,
                    order_id,
                    price,
                    size,
                    flags,
                } => {
                    let mut updates = book.apply_record(
                        instrument,
                        &MboRecord {
                            timestamp_ns: event.timestamp_ns,
                            action: &action,
                            side,
                            order_id: &order_id,
                            price,
                            size,
                            flags: u8::try_from(flags).unwrap_or(0),
                        },
                    );
                    super::mark_venue_time(&mut updates, event.venue_timestamp_ns);
                    Ok(updates)
                }
                _ => Ok(Vec::new()),
            },
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )?;
        packets.append(&mut event_packets);
        Ok(packets)
    }

    #[allow(clippy::too_many_arguments)]
    fn read_events(
        &self,
        segments: &mut Segments,
        partition_root: &Path,
        dataset: &databento::Dataset,
        start_ns: i64,
        end_ns: i64,
        dataset_name: &str,
        require_start_coverage_ns: Option<i64>,
        require_end_coverage: bool,
        events: &mut Vec<DatabentoRawEvent>,
    ) -> Result<()> {
        let paths = discover_avro_files(partition_root, start_ns, end_ns)?;
        if let Some(cover_start_ns) = require_start_coverage_ns {
            ensure_avro_files_cover_start(&paths, cover_start_ns, dataset_name)?;
        }
        if require_end_coverage {
            ensure_partition_covers_end(partition_root, &paths, end_ns, dataset_name)?;
        }
        segments.retain(&paths);
        for path in &paths {
            let rows = segments.rows_with(path, direct::compile, direct::decode)?;
            read_events(rows, dataset, start_ns, end_ns, events);
        }
        Ok(())
    }

    /// The market event and snapshot directories `instrument` is recorded in,
    /// and its dataset: under the dataset's tree (`db/equsm/events` for
    /// `DB.EQUSM.SPY`, `xnas/dbmbp10/events` for `XNAS.DBMBP10.ANT`), the one its
    /// newest segment header names.
    fn market_dirs_for_instrument(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
    ) -> Result<(PathBuf, PathBuf, &'static databento::Dataset)> {
        let dataset = databento::dataset_for_instrument(instrument.as_str()).ok_or_else(|| {
            anyhow!(
                "{instrument} is not a Databento instrument: <venue>.<namespace>.<symbol>, \
                 with a (venue, namespace) one of {}",
                databento::DATASETS
                    .iter()
                    .map(|dataset| format!("{}.{}", dataset.venue, dataset.namespace))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })?;
        let namespace_root = market_data_root
            .join(dataset.archive_dir())
            .join(databento::archive_namespace_dir(dataset));
        let events = namespace_root.join("events");
        let dir = market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no Databento market recorded under {} for instrument {instrument}",
                events.display()
            )
        })?;
        let snapshots = namespace_root.join("snapshots").join(&dir);
        Ok((events.join(dir), snapshots, dataset))
    }

    #[cfg(test)]
    fn market_dir_for_instrument(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
    ) -> Result<(PathBuf, &'static databento::Dataset)> {
        let (events_dir, _, dataset) =
            self.market_dirs_for_instrument(market_data_root, instrument)?;
        Ok((events_dir, dataset))
    }
}

/// Find the latest MBO snapshot at or before `start_ns`; if none exists, fall
/// back to the earliest snapshot inside `[start_ns, end_ns)`.
fn find_seed_snapshot(
    snapshots_dir: &Path,
    start_ns: i64,
    end_ns: i64,
) -> Result<Option<ArchivedMboSnapshot>> {
    if !snapshots_dir.exists() {
        return Ok(None);
    }
    let before_paths = discover_avro_files_at_or_before(snapshots_dir, start_ns)?;
    let mut latest_before: Option<ArchivedMboSnapshot> = None;
    for path in &before_paths {
        read_snapshots_while(path, |row| {
            if row.snapshot_timestamp_ns <= start_ns {
                latest_before = Some(row);
                Ok(true)
            } else {
                Ok(false)
            }
        })?;
        if latest_before.is_some() {
            return Ok(latest_before);
        }
    }

    let in_range_paths = discover_avro_files(snapshots_dir, start_ns, end_ns)?;
    let mut earliest_in_range: Option<ArchivedMboSnapshot> = None;
    for path in &in_range_paths {
        read_snapshots_while(path, |row| {
            if row.snapshot_timestamp_ns < start_ns {
                return Ok(true);
            }
            if row.snapshot_timestamp_ns < end_ns {
                earliest_in_range = Some(row);
            }
            Ok(false)
        })?;
        if earliest_in_range.is_some() {
            return Ok(earliest_in_range);
        }
    }
    Ok(None)
}

#[derive(Clone, Debug)]
struct DatabentoRawEvent {
    timestamp_ns: i64,
    venue_timestamp_ns: Option<i64>,
    sequence_number: i64,
    kind: DatabentoRawEventKind,
}

impl DatabentoRawEvent {
    fn apply_to_updates(
        self,
        instrument: InstrumentId,
        side_inferer: &mut DatabentoTradeSideInferer,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(self.timestamp_ns).context("market-data timestamp is negative")?;
        let mut updates = match self.kind {
            DatabentoRawEventKind::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            } => {
                side_inferer.observe_bbo(bid_price, ask_price);
                vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    feed_levels(Side::Buy, bid_price, bid_size),
                    feed_levels(Side::Sell, ask_price, ask_size),
                ))]
            }
            DatabentoRawEventKind::Trade { side, price, size } => side_inferer
                .side_for_trade(side, price)
                .map(|side| {
                    vec![MarketDataUpdate::trade_update(
                        instrument,
                        TradeUpdate::new(timestamp, side, price, size),
                    )]
                })
                .unwrap_or_default(),
            DatabentoRawEventKind::Book { bids, asks } => {
                if let (Some(best_bid), Some(best_ask)) = (bids.first(), asks.first()) {
                    side_inferer.observe_bbo(best_bid.price, best_ask.price);
                }
                vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    feed_levels_from_slice(Side::Buy, &bids),
                    feed_levels_from_slice(Side::Sell, &asks),
                ))]
            }
            DatabentoRawEventKind::Mbo { .. } => Vec::new(),
        };
        super::mark_venue_time(&mut updates, self.venue_timestamp_ns);
        Ok(updates)
    }
}

#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
struct ArchivedBookLevel {
    price: f64,
    size: f64,
}

/// The archived payload union, read by branch index in declaration order.
#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all_fields = "camelCase")]
enum DatabentoRawEventKind {
    Bbo {
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    },
    Trade {
        /// `None` for a trade Databento could not attribute.
        #[serde(deserialize_with = "archived_optional_side")]
        side: Option<Side>,
        price: f64,
        size: f64,
    },
    Book {
        bids: Vec<ArchivedBookLevel>,
        asks: Vec<ArchivedBookLevel>,
    },
    Mbo {
        action: String,
        #[serde(deserialize_with = "archived_optional_side")]
        side: Option<Side>,
        order_id: String,
        price: f64,
        size: f64,
        flags: i32,
    },
}

/// An archived record, as far as replay reads it.
#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRecord {
    sequence_number: i64,
    ts_event_ns: i64,
    ts_recv_ns: i64,
    publisher_id: i32,
    payload: DatabentoRawEventKind,
}

fn read_events(
    records: &[ArchivedRecord],
    dataset: &databento::Dataset,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<DatabentoRawEvent>,
) {
    for record in records {
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = record.ts_recv_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        // A trade from a publisher the instrument does not carry (a TRF
        // print in Nasdaq Basic) is archived but is not its market data: it
        // must not move the side inferer's last trade either.
        if matches!(record.payload, DatabentoRawEventKind::Trade { .. })
            && !carries_trade(dataset, record.publisher_id)
        {
            continue;
        }
        events.push(DatabentoRawEvent {
            timestamp_ns,
            venue_timestamp_ns: super::venue_time(record.ts_event_ns, timestamp_ns),
            sequence_number: record.sequence_number,
            kind: record.payload.clone(),
        });
    }
}

fn feed_levels(side: Side, price: f64, size: f64) -> Vec<FeedBookLevel> {
    if !price.is_finite() || size <= 0.0 {
        return Vec::new();
    }
    vec![feed_level(side, price, size)]
}

fn feed_levels_from_slice(side: Side, levels: &[ArchivedBookLevel]) -> Vec<FeedBookLevel> {
    levels
        .iter()
        .filter(|level| level.price.is_finite() && level.size > 0.0)
        .map(|level| feed_level(side, level.price, level.size))
        .collect()
}

fn feed_level(side: Side, price: f64, size: f64) -> FeedBookLevel {
    FeedBookLevel::new(
        price,
        vec![BookOrder::new(
            format!("databento-{}:{price:.12}", side_name(side)),
            size,
        )],
    )
}

fn side_name(side: Side) -> &'static str {
    match side {
        Side::Buy => "bid",
        Side::Sell => "ask",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_market_is_found_in_its_dataset_tree() {
        let root = std::env::temp_dir().join(format!("databento_market_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        crate::replay::recorded_markets::write_legacy_market(
            &root.join("db/equsm/events/BRK.B"),
            "db",
            "DB.EQUSM.BRKB",
            serde_json::json!({"raw_symbol": "BRK.B"}),
            serde_json::json!({}),
        );
        let source = DatabentoHistoricalSource;
        assert_eq!(
            source
                .market_dir_for_instrument(&root, &InstrumentId::from("DB.EQUSM.BRKB"))
                .unwrap()
                .0,
            root.join("db/equsm/events/BRK.B")
        );
        for missing in ["DB.EQUSM.QQQ", "DB.NOPE.BRKB", "DB.BRKB"] {
            assert!(
                source
                    .market_dir_for_instrument(&root, &InstrumentId::from(missing))
                    .is_err(),
                "{missing}"
            );
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn bbo_replays_as_top_of_book_snapshot() {
        let event = DatabentoRawEvent {
            timestamp_ns: 100,
            venue_timestamp_ns: Some(90),
            sequence_number: 0,
            kind: DatabentoRawEventKind::Bbo {
                bid_price: 500.0,
                bid_size: 100.0,
                ask_price: 500.01,
                ask_size: 200.0,
            },
        };

        let mut side_inferer = DatabentoTradeSideInferer::default();
        let updates = event
            .apply_to_updates(InstrumentId::from("DB.EQUSM.SPY"), &mut side_inferer)
            .unwrap();

        assert_eq!(updates[0].header.venue_timestamp_ns, Some(90));
        let snapshot = updates[0]
            .as_book_snapshot()
            .expect("expected book snapshot");
        assert_eq!(snapshot.bids[0].price, 500.0);
        assert_eq!(snapshot.bids[0].quantity(), 100.0);
        assert_eq!(snapshot.asks[0].price, 500.01);
        assert_eq!(snapshot.asks[0].quantity(), 200.0);
    }

    #[test]
    fn trade_replays_with_aggressor_side() {
        let event = DatabentoRawEvent {
            timestamp_ns: 2,
            venue_timestamp_ns: None,
            sequence_number: 1,
            kind: DatabentoRawEventKind::Trade {
                side: Some(Side::Buy),
                price: 501.0,
                size: 10.0,
            },
        };

        let mut side_inferer = DatabentoTradeSideInferer::default();
        let updates = event
            .apply_to_updates(InstrumentId::from("DB.EQUSM.SPY"), &mut side_inferer)
            .unwrap();

        let trade = updates[0].as_trade_update().expect("expected trade update");
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.price, 501.0);
        assert_eq!(trade.size, 10.0);
    }

    #[test]
    fn unknown_side_trade_uses_bbo_midpoint() {
        let mut side_inferer = DatabentoTradeSideInferer::default();
        DatabentoRawEvent {
            timestamp_ns: 1,
            venue_timestamp_ns: None,
            sequence_number: 0,
            kind: DatabentoRawEventKind::Bbo {
                bid_price: 759.31,
                bid_size: 100.0,
                ask_price: 759.34,
                ask_size: 200.0,
            },
        }
        .apply_to_updates(InstrumentId::from("DB.EQUSM.SPY"), &mut side_inferer)
        .unwrap();
        let event = DatabentoRawEvent {
            timestamp_ns: 2,
            venue_timestamp_ns: None,
            sequence_number: 1,
            kind: DatabentoRawEventKind::Trade {
                side: None,
                price: 759.32,
                size: 40.0,
            },
        };

        let updates = event
            .apply_to_updates(InstrumentId::from("DB.EQUSM.SPY"), &mut side_inferer)
            .unwrap();

        let trade = updates[0].as_trade_update().expect("expected trade update");
        assert_eq!(trade.side, Side::Sell);
        assert_eq!(trade.price, 759.32);
        assert_eq!(trade.size, 40.0);
    }

    #[test]
    fn unknown_side_trade_uses_tick_rule_after_first_trade() {
        let mut side_inferer = DatabentoTradeSideInferer::default();
        DatabentoRawEvent {
            timestamp_ns: 1,
            venue_timestamp_ns: None,
            sequence_number: 0,
            kind: DatabentoRawEventKind::Trade {
                side: Some(Side::Sell),
                price: 759.32,
                size: 40.0,
            },
        }
        .apply_to_updates(InstrumentId::from("DB.EQUSM.SPY"), &mut side_inferer)
        .unwrap();
        let event = DatabentoRawEvent {
            timestamp_ns: 2,
            venue_timestamp_ns: None,
            sequence_number: 1,
            kind: DatabentoRawEventKind::Trade {
                side: None,
                price: 759.33,
                size: 10.0,
            },
        };

        let updates = event
            .apply_to_updates(InstrumentId::from("DB.EQUSM.SPY"), &mut side_inferer)
            .unwrap();

        let trade = updates[0].as_trade_update().expect("expected trade update");
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.price, 759.33);
        assert_eq!(trade.size, 10.0);
    }
}
