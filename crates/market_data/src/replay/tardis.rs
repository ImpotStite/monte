//! Historical replay reader for Tardis.dev Avro archives (`tardis_market_event.avsc`).
//!
//! Segments live under:
//! `<market_data_root>/tardis/<tardis_exchange>/events/<tardis_symbol>/YYYY/MM/DD/<start>_<end>.avro`
//!
//! Replays `Snapshot`, `L2Update`, `Trade`, and `Bbo` rows into normalized
//! `MarketDataPacket`s under the underlying venue's canonical `InstrumentId`
//! across all 13 Tardis-supported crypto venues.
//!
//! Because Tardis `book_ticker` (`Bbo`) can arrive ahead of throttled L2 depth
//! (`incremental_book_L2`), [`TardisBookState`] overlays fresher `Bbo` updates
//! onto the canonical L2 book (using exchange `timestampNs` for freshness) and
//! reconciles overlaid levels back to the canonical book once L2 depth catches
//! up, keeping the emitted book uncrossed and compact.

mod direct;

use super::binance_book::{deltas_replay_direct, snapshot_replay_direct};
use super::continuation::ReplayContinuation;
use super::recorded_markets::market_dir_name;
use super::segments::Segments;
use super::collect_packets;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::level_events::{Level, LevelChange, is_print};
use crate::local_book::LocalBook;
use anyhow::{Context, Result};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_feed::TradeUpdate;
use monte_venues::tardis::TardisExchange;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

/// How far before the start a seed snapshot is looked for: one 15-minute
/// segment, which Tardis backfill's 1-minute snapshots always reach.
const SEED_LOOKBACK_NS: i64 = 15 * 60 * 1_000_000_000;

/// Find a Tardis market directory under `<market_data_root>/tardis/<exchange>/events/`
/// matching `instrument` (by its segment header `market_definition`), or `None` if
/// no Tardis archive exists for this instrument under `market_data_root`.
pub(super) fn find_tardis_market_dir(
    market_data_root: &Path,
    instrument: &InstrumentId,
) -> Result<Option<PathBuf>> {
    let tardis_root = market_data_root.join("tardis");
    if !tardis_root.is_dir() {
        return Ok(None);
    }
    let Some((venue, _)) = instrument.as_str().split_once('.') else {
        return Ok(None);
    };
    for ex in TardisExchange::for_monte_venue(venue) {
        let events_dir = tardis_root.join(ex.as_str()).join("events");
        if !events_dir.is_dir() {
            continue;
        }
        if let Some(dir) = market_dir_name(&events_dir, instrument.as_str())? {
            return Ok(Some(events_dir.join(dir)));
        }
    }
    Ok(None)
}

pub(crate) struct TardisHistoricalSource;

impl TardisHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        partition_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());

        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let mut transient_book = TardisBookState::default();
        let mut transient_segments = Segments::transient();
        let (book_state, segments) = match continuation {
            Some(state) => state.book_and_segments::<TardisBookState>(),
            None => (&mut transient_book, &mut transient_segments),
        };
        let start_ns = if !continuing {
            newest_snapshot_ns(partition_root, segments, start_ns)?.unwrap_or(start_ns)
        } else {
            start_ns
        };
        let paths = discover_avro_files(partition_root, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(partition_root, &paths, end_ns, instrument.as_str())?;
        }
        segments.retain(&paths);

        let mut events = Vec::new();
        for path in &paths {
            for record in segments.rows_with(path, direct::compile, direct::decode)? {
                if record.received_timestamp_ns < start_ns || record.received_timestamp_ns >= end_ns
                {
                    continue;
                }
                events.push(record.clone());
            }
        }
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

        collect_packets(
            events,
            |record| record.received_timestamp_ns,
            end_ns,
            |record| book_state.apply_record(record, instrument.clone()),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }
}

pub(super) fn newest_snapshot_ns(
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
            .rows_with(path, direct::compile, direct::decode)?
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

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum ArchivedSide {
    Reserved0,
    Buy,
    Sell,
    Unknown,
}

impl ArchivedSide {
    fn to_side(self) -> Option<Side> {
        match self {
            Self::Buy => Some(Side::Buy),
            Self::Sell => Some(Side::Sell),
            Self::Reserved0 | Self::Unknown => None,
        }
    }
}

#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
struct ArchivedLevel {
    price: f64,
    size: f64,
}

#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
struct ArchivedChange {
    side: ArchivedSide,
    price: f64,
    size: f64,
}

/// The Tardis Avro payload union, read by branch index in declaration order:
/// 0 = Snapshot, 1 = L2Update, 2 = Trade, 3 = Bbo.
#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
enum ArchivedPayload {
    Snapshot {
        bids: Vec<ArchivedLevel>,
        asks: Vec<ArchivedLevel>,
    },
    L2Update {
        changes: Vec<ArchivedChange>,
    },
    Trade {
        side: ArchivedSide,
        price: f64,
        size: f64,
    },
    Bbo {
        #[serde(rename = "bidPrice", default)]
        bid_price: Option<f64>,
        #[serde(rename = "bidSize", default)]
        bid_size: Option<f64>,
        #[serde(rename = "askPrice", default)]
        ask_price: Option<f64>,
        #[serde(rename = "askSize", default)]
        ask_size: Option<f64>,
    },
}

#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
struct ArchivedRecord {
    #[serde(rename = "timestampNs")]
    timestamp_ns: i64,
    #[serde(rename = "receivedTimestampNs")]
    received_timestamp_ns: i64,
    payload: ArchivedPayload,
}

/// Map key for `(side, price)`: `false` = Buy, `true` = Sell, paired with IEEE 754 bits.
type PriceKey = (bool, u64);

#[inline]
fn price_key(side: Side, price: f64) -> PriceKey {
    (matches!(side, Side::Sell), price.to_bits())
}

#[inline]
fn key_to_side_price((is_sell, bits): PriceKey) -> (Side, f64) {
    (
        if is_sell { Side::Sell } else { Side::Buy },
        f64::from_bits(bits),
    )
}

#[derive(Clone, Copy, Debug)]
struct SavedBbo {
    venue_ts_ns: i64,
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
}

/// Book normalizer for Tardis archives that maintains the canonical L2 book
/// (`raw_book`) and overlays fresher `book_ticker` (`Bbo`) updates without
/// crossing the book.
#[derive(Default)]
pub(crate) struct TardisBookState {
    raw_book: LocalBook,
    seeded: bool,
    last_depth_ts_ns: Option<i64>,
    last_bbo: Option<SavedBbo>,
    /// Prices where the consumer's current view differs from `raw_book` due to
    /// an active `Bbo` overlay, mapped to the consumer's displayed size.
    overlaid: BTreeMap<PriceKey, f64>,
}

impl TardisBookState {
    fn apply_record(
        &mut self,
        record: ArchivedRecord,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp = Timestamp::try_from(record.received_timestamp_ns)
            .context("Tardis receivedTimestampNs is negative")?;
        let venue_ts_ns = Some(record.timestamp_ns);
        let mut updates = match record.payload {
            ArchivedPayload::Snapshot { bids, asks } => {
                let bids: Vec<Level> = bids
                    .into_iter()
                    .filter(|l| l.price.is_finite() && l.price > 0.0 && l.size > 0.0)
                    .map(|l| Level {
                        price: l.price,
                        size: l.size,
                    })
                    .collect();
                let asks: Vec<Level> = asks
                    .into_iter()
                    .filter(|l| l.price.is_finite() && l.price > 0.0 && l.size > 0.0)
                    .map(|l| Level {
                        price: l.price,
                        size: l.size,
                    })
                    .collect();
                let (out_bids, out_asks) = self.apply_snapshot(record.timestamp_ns, &bids, &asks);
                snapshot_replay_direct(timestamp, instrument, &out_bids, &out_asks)
            }
            ArchivedPayload::L2Update { changes } => {
                let changes: Vec<LevelChange> = changes
                    .into_iter()
                    .filter_map(|c| {
                        let side = c.side.to_side()?;
                        if !c.price.is_finite()
                            || c.price <= 0.0
                            || !c.size.is_finite()
                            || c.size < 0.0
                        {
                            return None;
                        }
                        Some(LevelChange {
                            side,
                            price: c.price,
                            size: c.size,
                        })
                    })
                    .collect();
                let deltas = self.apply_l2_update(record.timestamp_ns, &changes);
                deltas_replay_direct(timestamp, instrument, &deltas)
            }
            ArchivedPayload::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            } => {
                let bid = match (bid_price, bid_size) {
                    (Some(p), Some(s)) if p.is_finite() && p > 0.0 && s.is_finite() && s > 0.0 => {
                        Some((p, s))
                    }
                    _ => None,
                };
                let ask = match (ask_price, ask_size) {
                    (Some(p), Some(s)) if p.is_finite() && p > 0.0 && s.is_finite() && s > 0.0 => {
                        Some((p, s))
                    }
                    _ => None,
                };
                let deltas = self.apply_bbo(record.timestamp_ns, bid, ask);
                deltas_replay_direct(timestamp, instrument, &deltas)
            }
            ArchivedPayload::Trade { side, price, size } => {
                let Some(side) = side.to_side() else {
                    return Ok(Vec::new());
                };
                if !is_print(price, size) {
                    return Ok(Vec::new());
                }
                vec![MarketDataUpdate::public_trade_update(
                    instrument,
                    monte_feed::PublicTradeUpdate::TradeUpdate(TradeUpdate::new(
                        timestamp, side, price, size,
                    )),
                )]
            }
        };
        super::mark_venue_time(&mut updates, venue_ts_ns);
        Ok(updates)
    }

    fn apply_snapshot(
        &mut self,
        venue_ts_ns: i64,
        bids: &[Level],
        asks: &[Level],
    ) -> (Vec<Level>, Vec<Level>) {
        self.raw_book.reset(bids, asks);
        self.seeded = !bids.is_empty() || !asks.is_empty();
        if !self.seeded {
            self.last_depth_ts_ns = None;
            self.last_bbo = None;
            self.overlaid.clear();
            return (Vec::new(), Vec::new());
        }
        self.last_depth_ts_ns = Some(
            self.last_depth_ts_ns
                .map_or(venue_ts_ns, |prev| prev.max(venue_ts_ns)),
        );

        // Preserve a fresher BBO overlay if this snapshot is older than it;
        // otherwise clear any prior overlay.
        let preserved_bbo = self
            .last_bbo
            .filter(|saved| venue_ts_ns < saved.venue_ts_ns);
        self.overlaid.clear();
        if let Some(saved) = preserved_bbo {
            self.rebuild_overlay(saved);
        } else {
            self.last_bbo = None;
        }
        self.merged_image()
    }

    fn apply_l2_update(&mut self, venue_ts_ns: i64, changes: &[LevelChange]) -> Vec<LevelChange> {
        self.raw_book.apply(changes);
        self.last_depth_ts_ns = Some(
            self.last_depth_ts_ns
                .map_or(venue_ts_ns, |prev| prev.max(venue_ts_ns)),
        );

        // If no BBO overlay is active, pass L2 changes straight through.
        let Some(saved) = self.last_bbo else {
            return changes.to_vec();
        };

        // Snapshot previous consumer view at every touched key.
        let mut prev_overlaid = std::mem::take(&mut self.overlaid);
        if venue_ts_ns >= saved.venue_ts_ns {
            // Depth caught up to or passed the BBO: clear overlay and reconcile
            // every previously overlaid price back to `raw_book`, plus emit all
            // depth changes from this update.
            self.last_bbo = None;
            let mut out: BTreeMap<PriceKey, f64> = BTreeMap::new();
            for (key, prev_size) in prev_overlaid {
                let (side, price) = key_to_side_price(key);
                let raw = self.raw_book.size_at(side, price);
                if raw != prev_size {
                    out.insert(key, raw);
                }
            }
            for change in changes {
                out.insert(price_key(change.side, change.price), change.size);
            }
            return out
                .into_iter()
                .map(|(k, size)| {
                    let (side, price) = key_to_side_price(k);
                    LevelChange { side, price, size }
                })
                .collect();
        }

        // Depth is still behind the fresher BBO: rebuild the overlay against
        // the updated `raw_book` and emit only net differences.
        self.rebuild_overlay(saved);
        let mut out: BTreeMap<PriceKey, f64> = BTreeMap::new();
        for change in changes {
            let key = price_key(change.side, change.price);
            let new_size = self
                .overlaid
                .get(&key)
                .copied()
                .unwrap_or_else(|| self.raw_book.size_at(change.side, change.price));
            if prev_overlaid.remove(&key).is_none_or(|p| p != new_size) {
                out.insert(key, new_size);
            }
        }
        for (key, prev_size) in prev_overlaid {
            let (side, price) = key_to_side_price(key);
            let new_size = self
                .overlaid
                .get(&key)
                .copied()
                .unwrap_or_else(|| self.raw_book.size_at(side, price));
            if new_size != prev_size {
                out.insert(key, new_size);
            }
        }
        out.into_iter()
            .map(|(k, size)| {
                let (side, price) = key_to_side_price(k);
                LevelChange { side, price, size }
            })
            .collect()
    }

    fn apply_bbo(
        &mut self,
        venue_ts_ns: i64,
        bid: Option<(f64, f64)>,
        ask: Option<(f64, f64)>,
    ) -> Vec<LevelChange> {
        if !self.seeded || (bid.is_none() && ask.is_none()) {
            return Vec::new();
        }
        // Ignore a crossed/locked BBO.
        if let (Some((bp, _)), Some((ap, _))) = (bid, ask)
            && bp >= ap
        {
            return Vec::new();
        }
        if self
            .last_depth_ts_ns
            .is_some_and(|depth_ts| venue_ts_ns < depth_ts)
        {
            return Vec::new();
        }
        if self
            .last_bbo
            .is_some_and(|prev| venue_ts_ns < prev.venue_ts_ns)
        {
            return Vec::new();
        }

        let prev_overlaid = std::mem::take(&mut self.overlaid);
        let saved = SavedBbo {
            venue_ts_ns,
            bid,
            ask,
        };
        self.last_bbo = Some(saved);
        self.rebuild_overlay(saved);

        let mut out: BTreeMap<PriceKey, f64> = BTreeMap::new();
        for (key, prev_size) in &prev_overlaid {
            let (side, price) = key_to_side_price(*key);
            let new_size = self
                .overlaid
                .get(key)
                .copied()
                .unwrap_or_else(|| self.raw_book.size_at(side, price));
            if new_size != *prev_size {
                out.insert(*key, new_size);
            }
        }
        for (&key, &new_size) in &self.overlaid {
            let (side, price) = key_to_side_price(key);
            let prev_size = prev_overlaid
                .get(&key)
                .copied()
                .unwrap_or_else(|| self.raw_book.size_at(side, price));
            if new_size != prev_size {
                out.insert(key, new_size);
            }
        }
        out.into_iter()
            .map(|(k, size)| {
                let (side, price) = key_to_side_price(k);
                LevelChange { side, price, size }
            })
            .collect()
    }

    /// Populate `self.overlaid` with every `(side, price)` where applying `saved`
    /// on top of `self.raw_book` produces a different size than `self.raw_book`.
    fn rebuild_overlay(&mut self, saved: SavedBbo) {
        self.overlaid.clear();
        if let Some((bid_price, bid_size)) = saved.bid {
            for better_bid in self.raw_book.levels_better_than(Side::Buy, bid_price) {
                self.overlaid.insert(price_key(Side::Buy, better_bid), 0.0);
            }
            if self.raw_book.size_at(Side::Buy, bid_price) != bid_size {
                self.overlaid
                    .insert(price_key(Side::Buy, bid_price), bid_size);
            }
            // Clear any resting asks at or below the new best bid to avoid crossing.
            for crossed_ask in self.raw_book.levels_better_than(Side::Sell, bid_price) {
                self.overlaid
                    .insert(price_key(Side::Sell, crossed_ask), 0.0);
            }
            if self.raw_book.size_at(Side::Sell, bid_price) > 0.0 {
                self.overlaid.insert(price_key(Side::Sell, bid_price), 0.0);
            }
        }
        if let Some((ask_price, ask_size)) = saved.ask {
            for better_ask in self.raw_book.levels_better_than(Side::Sell, ask_price) {
                self.overlaid.insert(price_key(Side::Sell, better_ask), 0.0);
            }
            if self.raw_book.size_at(Side::Sell, ask_price) != ask_size {
                self.overlaid
                    .insert(price_key(Side::Sell, ask_price), ask_size);
            }
            // Clear any resting bids at or above the new best ask to avoid crossing.
            for crossed_bid in self.raw_book.levels_better_than(Side::Buy, ask_price) {
                self.overlaid
                    .insert(price_key(Side::Buy, crossed_bid), 0.0);
            }
            if self.raw_book.size_at(Side::Buy, ask_price) > 0.0 {
                self.overlaid.insert(price_key(Side::Buy, ask_price), 0.0);
            }
        }
    }

    fn merged_image(&self) -> (Vec<Level>, Vec<Level>) {
        if self.overlaid.is_empty() {
            return self.raw_book.image();
        }
        let mut book = LocalBook::default();
        let (bids, asks) = self.raw_book.image();
        book.reset(&bids, &asks);
        let changes: Vec<LevelChange> = self
            .overlaid
            .iter()
            .map(|(&key, &size)| {
                let (side, price) = key_to_side_price(key);
                LevelChange { side, price, size }
            })
            .collect();
        book.apply(&changes);
        book.image()
    }
}
