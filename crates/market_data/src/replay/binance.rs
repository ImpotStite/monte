use super::binance_book::{BinanceBookState, deltas_replay_direct, snapshot_replay_direct};
use super::continuation::ReplayContinuation;
use super::level_archive::ArchivedTradeType;
use super::recorded_markets::find_market_dir;
use super::segments::Segments;
use super::{ArchivedSide, collect_packets};
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::level_events::{BOOK_TRADE_TYPE, Level, LevelChange, RPI_TRADE_TYPE, is_print};
use anyhow::{Context, Result};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_feed::TradeUpdate;
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

/// How far before the start a seed snapshot is looked for: one 15-minute
/// segment, which a recorder writing an image every minute always reaches.
const SEED_LOOKBACK_NS: i64 = 15 * 60 * 1_000_000_000;

/// Replay a Binance archive file through this venue's own normalizer, for the
/// recorder's round-trip test.
#[cfg(test)]
pub(crate) fn replay_archive_file(
    path: &Path,
    instrument: &InstrumentId,
) -> Result<Vec<MarketDataUpdate>> {
    let records = crate::avro_decode::read_all::<ArchivedRecord>(path)?;
    let needs_book_state = records.iter().any(is_overlay_record);
    let mut book_state = BinanceBookState::default();
    let mut updates = Vec::new();
    for record in &records {
        let event = to_event(record);
        updates.extend(event.into_updates(
            needs_book_state.then_some(&mut book_state),
            instrument.clone(),
        )?);
    }
    Ok(updates)
}

/// Load packets from a Binance archive under `market_data_root` as replay
/// does, for the recorder's replay-seeding test. `continuing` stands for a
/// later window of a continuous replay.
#[cfg(test)]
pub(crate) fn load_test_packets(
    market_data_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    continuing: bool,
) -> Result<Vec<MarketDataPacket>> {
    let mut continuation = ReplayContinuation::default();
    continuation.initialized = continuing;
    BinanceHistoricalSource.load_packets(
        market_data_root,
        instrument,
        start_ns,
        end_ns,
        false,
        Some(&mut continuation),
        #[cfg(feature = "profiling")]
        None,
    )
}

pub(crate) struct BinanceHistoricalSource;

impl BinanceHistoricalSource {
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let partition_root = market_dir(market_data_root, instrument)?;
        let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());

        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let mut transient_book = BinanceBookState::default();
        let mut transient_segments = Segments::transient();
        let (book_state, segments) = match continuation {
            Some(state) => state.book_and_segments::<BinanceBookState>(),
            None => (&mut transient_book, &mut transient_segments),
        };
        let start_ns = if !continuing {
            newest_snapshot_ns(&partition_root, segments, start_ns)?.unwrap_or(start_ns)
        } else {
            start_ns
        };
        let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(&partition_root, &paths, end_ns, instrument.as_str())?;
        }
        segments.retain(&paths);

        let mut events = Vec::new();
        let mut has_overlay_events = false;
        for path in &paths {
            let rows = segments.rows_with(
                path,
                super::level_avro_fast::BinancePlan::compile,
                super::level_avro_fast::BinancePlan::decode,
            )?;
            read_events(rows, start_ns, end_ns, &mut events, &mut has_overlay_events);
        }
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

        // Only maintain `BinanceBookState`'s `LocalBook` when the archive
        // actually carries `@bookTicker` (`Bbo`) or `@depth@0ms` (`fast_depth`)
        // overlays, or an earlier window left an active overlay in flight.
        let needs_book_state = has_overlay_events || book_state.has_active_overlay();
        collect_packets(
            events,
            |event| event.timestamp_ns,
            end_ns,
            |event| {
                event.into_updates(
                    needs_book_state.then_some(&mut *book_state),
                    instrument.clone(),
                )
            },
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }
}

/// The receive time of the newest archived snapshot at or before `start_ns`,
/// within [`SEED_LOOKBACK_NS`] of it.
fn newest_snapshot_ns(
    partition_root: &Path,
    segments: &mut Segments,
    start_ns: i64,
) -> Result<Option<i64>> {
    let earliest_ns = start_ns.saturating_sub(SEED_LOOKBACK_NS);
    for path in discover_avro_files(partition_root, earliest_ns, start_ns.saturating_add(1))?
        .iter()
        .rev()
    {
        let newest = segments
            .rows_with::<ArchivedRecord, _>(
                path,
                super::level_avro_fast::BinancePlan::compile,
                super::level_avro_fast::BinancePlan::decode,
            )?
            .iter()
            .filter(|record| {
                matches!(record.payload, ArchivedPayload::Snapshot { .. })
                    && (earliest_ns..=start_ns).contains(&record.received_timestamp_ns)
            })
            .map(|record| record.received_timestamp_ns)
            .max();
        if newest.is_some() {
            return Ok(newest);
        }
    }
    Ok(None)
}

struct BinanceReplayEvent {
    timestamp_ns: i64,
    venue_timestamp_ns: Option<i64>,
    source_sequence: Option<i64>,
    previous_final_update_id: Option<i64>,
    fast_depth: bool,
    kind: BinanceReplayEventKind,
}

enum BinanceReplayEventKind {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        book_trade: bool,
        rpi: bool,
        buyer_is_maker: Option<bool>,
    },
    Bbo {
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    },
}

impl BinanceReplayEvent {
    fn into_updates(
        self,
        book_state: Option<&mut BinanceBookState>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(self.timestamp_ns).context("market-data timestamp is negative")?;
        let venue_timestamp_ns = self.venue_timestamp_ns;
        let mut updates = match (self.kind, book_state) {
            (BinanceReplayEventKind::Snapshot { bids, asks }, Some(book_state)) => book_state
                .apply_snapshot_replay(timestamp, instrument, self.source_sequence, &bids, &asks),
            (BinanceReplayEventKind::Snapshot { bids, asks }, None) => {
                snapshot_replay_direct(timestamp, instrument, &bids, &asks)
            }
            (BinanceReplayEventKind::L2Update { changes }, Some(book_state)) => {
                if self.fast_depth {
                    if let Some(u) = self.source_sequence {
                        book_state.apply_fast_l2_update_replay(
                            timestamp,
                            instrument,
                            u,
                            self.previous_final_update_id,
                            &changes,
                        )
                    } else {
                        Vec::new()
                    }
                } else {
                    book_state.apply_l2_update_replay(
                        timestamp,
                        instrument,
                        self.source_sequence,
                        &changes,
                    )
                }
            }
            (BinanceReplayEventKind::L2Update { changes }, None) => {
                deltas_replay_direct(timestamp, instrument, &changes)
            }
            (
                BinanceReplayEventKind::Bbo {
                    bid_price,
                    bid_size,
                    ask_price,
                    ask_size,
                },
                Some(book_state),
            ) => book_state.apply_bbo_replay(
                timestamp,
                instrument,
                self.source_sequence,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            ),
            (BinanceReplayEventKind::Bbo { .. }, None) => Vec::new(),
            (
                BinanceReplayEventKind::Trade {
                    price,
                    size,
                    book_trade,
                    rpi,
                    ..
                },
                _,
            ) if !is_print(price, size) || !(book_trade || rpi) => Vec::new(),
            (
                BinanceReplayEventKind::Trade {
                    side,
                    price,
                    size,
                    buyer_is_maker,
                    rpi,
                    ..
                },
                _,
            ) => vec![MarketDataUpdate::public_trade_update(
                instrument,
                public_trade(
                    TradeUpdate::new(timestamp, side, price, size),
                    buyer_is_maker,
                    rpi,
                ),
            )],
        };
        super::mark_venue_time(&mut updates, venue_timestamp_ns);
        Ok(updates)
    }
}

/// A Binance trade as live and replay both send it.
pub(crate) fn public_trade(
    trade_update: TradeUpdate,
    buyer_is_maker: Option<bool>,
    rpi: bool,
) -> monte_feed::PublicTradeUpdate {
    if rpi {
        monte_feed::PublicTradeUpdate::Rpi(trade_update)
    } else {
        monte_feed::PublicTradeUpdate::Binance(monte_feed::BinanceTradeUpdate {
            trade_update,
            buyer_is_maker,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ArchivedRecord {
    pub(super) received_timestamp_ns: i64,
    pub(super) timestamp_ns: i64,
    #[serde(default)]
    pub(super) source_sequence: Option<i64>,
    #[serde(default)]
    pub(super) previous_final_update_id: Option<i64>,
    #[serde(default)]
    pub(super) fast_depth: Option<bool>,
    pub(super) payload: ArchivedPayload,
}

/// The Binance Avro payload union, read by branch index in declaration order:
/// 0 = Snapshot, 1 = L2Update, 2 = Trade, 3 = Bbo (added for `@bookTicker` /
/// SBE `@bestBidAsk`; older 3-branch archives decode identically).
#[derive(Deserialize)]
pub(super) enum ArchivedPayload {
    Snapshot {
        bids: Vec<ArchivedLevel>,
        asks: Vec<ArchivedLevel>,
    },
    L2Update {
        changes: Vec<ArchivedLevelChange>,
    },
    Trade {
        side: ArchivedSide,
        price: f64,
        size: f64,
        #[serde(rename = "buyerIsMaker", default)]
        buyer_is_maker: Option<bool>,
        #[serde(rename = "tradeType", default)]
        trade_type: Option<ArchivedTradeType>,
    },
    Bbo {
        #[serde(rename = "bidPrice")]
        bid_price: f64,
        #[serde(rename = "bidSize")]
        bid_size: f64,
        #[serde(rename = "askPrice")]
        ask_price: f64,
        #[serde(rename = "askSize")]
        ask_size: f64,
    },
}

#[derive(Deserialize)]
pub(super) struct ArchivedLevel {
    pub(super) price: f64,
    pub(super) size: f64,
}

#[derive(Deserialize)]
pub(super) struct ArchivedLevelChange {
    pub(super) side: ArchivedSide,
    pub(super) price: f64,
    pub(super) size: f64,
}

#[inline]
fn is_overlay_record(record: &ArchivedRecord) -> bool {
    record.fast_depth == Some(true) || matches!(record.payload, ArchivedPayload::Bbo { .. })
}

fn read_events(
    records: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<BinanceReplayEvent>,
    has_overlay_events: &mut bool,
) {
    for record in records {
        if !*has_overlay_events && is_overlay_record(record) {
            *has_overlay_events = true;
        }
        let timestamp_ns = record.received_timestamp_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        events.push(to_event(record));
    }
}

fn to_event(record: &ArchivedRecord) -> BinanceReplayEvent {
    let timestamp_ns = record.received_timestamp_ns;
    let kind = match &record.payload {
        ArchivedPayload::Snapshot { bids, asks } => BinanceReplayEventKind::Snapshot {
            bids: bids
                .iter()
                .map(|l| Level {
                    price: l.price,
                    size: l.size,
                })
                .collect(),
            asks: asks
                .iter()
                .map(|l| Level {
                    price: l.price,
                    size: l.size,
                })
                .collect(),
        },
        ArchivedPayload::L2Update { changes } => BinanceReplayEventKind::L2Update {
            changes: changes
                .iter()
                .map(|c| LevelChange {
                    side: c.side.into(),
                    price: c.price,
                    size: c.size,
                })
                .collect(),
        },
        ArchivedPayload::Trade {
            side,
            price,
            size,
            buyer_is_maker,
            trade_type,
        } => BinanceReplayEventKind::Trade {
            side: (*side).into(),
            price: *price,
            size: *size,
            book_trade: trade_type
                .as_ref()
                .is_none_or(|kind| kind.matches(BOOK_TRADE_TYPE)),
            rpi: trade_type
                .as_ref()
                .is_some_and(|kind| kind.matches(RPI_TRADE_TYPE)),
            buyer_is_maker: *buyer_is_maker,
        },
        ArchivedPayload::Bbo {
            bid_price,
            bid_size,
            ask_price,
            ask_size,
        } => BinanceReplayEventKind::Bbo {
            bid_price: *bid_price,
            bid_size: *bid_size,
            ask_price: *ask_price,
            ask_size: *ask_size,
        },
    };
    BinanceReplayEvent {
        timestamp_ns,
        venue_timestamp_ns: super::venue_time(record.timestamp_ns, timestamp_ns),
        source_sequence: record.source_sequence,
        previous_final_update_id: record.previous_final_update_id,
        fast_depth: record.fast_depth.unwrap_or(false),
        kind,
    }
}

/// The market directory `instrument` is recorded in, named by its newest
/// segment header or, for segments recorded before the header existed, its
/// sidecar.
fn market_dir(market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
    find_market_dir(
        market_data_root,
        "binance",
        &["spot", "usdm"],
        "Binance",
        instrument.as_str(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        crate::replay::recorded_markets::assert_legacy_market_dir(
            "binance",
            "binance/usdm/events/MONUSDT",
            "BINANCE.MONUSDTP",
            json!({"category": "perp", "symbol": "MONUSDT"}),
            &["BINANCE.MONUSDT", "BINANCE_PERP.MONUSDT"],
            market_dir,
        );
    }
}
