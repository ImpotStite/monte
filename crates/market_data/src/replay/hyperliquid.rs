mod direct;

use super::continuation::ReplayContinuation;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::path::{Path, PathBuf};

use super::recorded_markets::market_dir_name;
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{archived_side, collect_packets};

pub(crate) struct HyperliquidHistoricalSource;

impl HyperliquidHistoricalSource {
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
        let coin = self.coin_for_instrument(market_data_root, instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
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
            market_data_root,
            &coin,
            start_ns_i64,
            end_ns_i64,
            instrument.as_str(),
            require_end_coverage,
            &mut raw_events,
        )?;
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            avro_start,
            raw_events.len().saturating_sub(raw_events_before),
        );

        let mut local_state = HyperliquidBookState::default();
        let book = match continuation {
            Some(state) => state.book::<HyperliquidBookState>(),
            None => &mut local_state,
        };
        collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            end_ns_i64,
            |event| book.apply_to_updates(event, instrument.clone()),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn read_events(
        &self,
        segments: &mut Segments,
        market_data_root: &Path,
        coin: &str,
        start_ns: i64,
        end_ns: i64,
        dataset_name: &str,
        require_end_coverage: bool,
        events: &mut Vec<HyperliquidRawEvent>,
    ) -> Result<()> {
        let partition_root = market_dir(market_data_root, coin);
        let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(&partition_root, &paths, end_ns, dataset_name)?;
        }
        segments.retain(&paths);
        for path in &paths {
            let rows = segments.rows_with(path, direct::compile, direct::decode)?;
            read_events(rows, start_ns, end_ns, events);
        }
        Ok(())
    }

    /// The coin `instrument` is recorded under, named by its market
    /// directory's newest segment header or, for segments recorded before
    /// the header existed, its sidecar.
    fn coin_for_instrument(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
    ) -> Result<String> {
        let events = market_data_root.join("hyperliquid").join("events");
        market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no Hyperliquid market recorded under {} for instrument {instrument}",
                events.display()
            )
        })
    }
}

/// One recorded message, on the clock replay runs it on. The recorder builds
/// these too, so its live stream carries exactly what replay builds.
#[derive(Clone, Debug)]
pub(crate) struct HyperliquidRawEvent {
    pub(crate) timestamp_ns: i64,
    /// The venue's time for the event; see `replay::venue_time`.
    pub(crate) venue_timestamp_ns: Option<i64>,
    pub(crate) kind: HyperliquidRawEventKind,
}

/// The archived payload union, read by branch index in declaration order.
#[cfg_attr(test, derive(PartialEq))]
#[derive(Clone, Debug, Deserialize)]
pub(crate) enum HyperliquidRawEventKind {
    L2Book {
        bids: Vec<HyperliquidLevel>,
        asks: Vec<HyperliquidLevel>,
    },
    Bbo {
        bid: Option<HyperliquidLevel>,
        ask: Option<HyperliquidLevel>,
    },
    Trade {
        #[serde(deserialize_with = "archived_side")]
        side: Side,
        price: f64,
        size: f64,
        #[serde(default, deserialize_with = "deserialize_opt_hex_32")]
        hash: Option<[u8; 32]>,
        #[serde(default, deserialize_with = "deserialize_trade_users")]
        users: TradeUsers,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TradeUsers {
    pub(crate) buyer: Option<[u8; 20]>,
    pub(crate) seller: Option<[u8; 20]>,
}

struct HexBytes<const N: usize>(Option<[u8; N]>);

impl<'de, const N: usize> Deserialize<'de> for HexBytes<N> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct HexVisitor<const M: usize>;
        impl<const M: usize> serde::de::Visitor<'_> for HexVisitor<M> {
            type Value = HexBytes<M>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a hex string")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(HexBytes(super::parse_hex_bytes::<M>(v)))
            }
        }
        deserializer.deserialize_str(HexVisitor::<N>)
    }
}

impl<'de> Deserialize<'de> for TradeUsers {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct UsersSeqVisitor;
        impl<'de> serde::de::Visitor<'de> for UsersSeqVisitor {
            type Value = TradeUsers;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a sequence of user hex strings")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let Some(HexBytes(buyer)) = seq.next_element::<HexBytes<20>>()? else {
                    return Ok(TradeUsers::default());
                };
                let Some(HexBytes(seller)) = seq.next_element::<HexBytes<20>>()? else {
                    return Ok(TradeUsers {
                        buyer,
                        seller: None,
                    });
                };
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(TradeUsers { buyer, seller })
            }
        }
        deserializer.deserialize_seq(UsersSeqVisitor)
    }
}

fn deserialize_opt_hex_32<'de, D>(deserializer: D) -> std::result::Result<Option<[u8; 32]>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<HexBytes<32>>::deserialize(deserializer)?.and_then(|h| h.0))
}

fn deserialize_trade_users<'de, D>(deserializer: D) -> std::result::Result<TradeUsers, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<TradeUsers>::deserialize(deserializer)?.unwrap_or_default())
}

use crate::live_publish::{LiveBookLevel, LiveMarketDataUpdate, LiveSide};

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
pub(crate) struct HyperliquidLevel {
    pub(crate) price: f64,
    pub(crate) size: f64,
    #[serde(rename = "numOrders")]
    pub(crate) num_orders: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct SavedBbo {
    venue_ts: i64,
    bid: Option<HyperliquidLevel>,
    ask: Option<HyperliquidLevel>,
}

/// Where an `l2Book` record came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum L2BookSource {
    /// The venue, at its own time where the record kept one.
    Venue(Option<i64>),
    /// The recorder, which writes an empty, untimed book (the venue times
    /// every book) once it loses its connection: no book until the next one's.
    ConnectionLost,
}

impl L2BookSource {
    fn of(venue_ts: Option<i64>, bids: &[HyperliquidLevel], asks: &[HyperliquidLevel]) -> Self {
        match venue_ts {
            None if bids.is_empty() && asks.is_empty() => Self::ConnectionLost,
            venue_ts => Self::Venue(venue_ts),
        }
    }
}

/// One market's book as Hyperliquid's messages build it: each `l2Book`
/// replaces the book's depth, and each `bbo` updates its top. Because `l2Book`
/// and `bbo` arrive on separate subscriptions, when an `l2Book` carries an
/// older venue timestamp than the latest `bbo`, its deeper levels are still
/// applied while the fresher `bbo` top is preserved; a `bbo` older by venue
/// timestamp than the latest book update is ignored. Replay and the recorder's
/// live stream both normalize through it, so a live book changes on every
/// message a replayed one does.
#[derive(Clone, Copy, Debug)]
struct BboDelta {
    side: Side,
    price: f64,
    qty_after: f64,
}

#[derive(Default)]
pub(crate) struct HyperliquidBookState {
    bids: Vec<HyperliquidLevel>,
    asks: Vec<HyperliquidLevel>,
    seeded: bool,
    last_book_venue_ts: Option<i64>,
    last_bbo: Option<SavedBbo>,
    stale_bbo_dropped: u64,
    l2_book_preserved_bbo_top: u64,
}

impl HyperliquidBookState {
    pub(crate) fn apply_to_updates(
        &mut self,
        event: HyperliquidRawEvent,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(event.timestamp_ns).context("market-data timestamp is negative")?;
        let venue_timestamp_ns = event.venue_timestamp_ns;
        let mut updates = self.updates(timestamp, venue_timestamp_ns, event.kind, instrument)?;
        super::mark_venue_time(&mut updates, venue_timestamp_ns);
        Ok(updates)
    }

    /// Apply an `l2Book` snapshot directly for the live stream, emitting a flat
    /// [`LiveMarketDataUpdate::BookSnapshot`] without intermediate
    /// `FeedBookLevel` or `BookSnapshot` copies.
    pub(crate) fn apply_l2_book_live(
        &mut self,
        venue_timestamp_ns: Option<i64>,
        bids: &[HyperliquidLevel],
        asks: &[HyperliquidLevel],
        instrument: &str,
    ) -> LiveMarketDataUpdate {
        self.bids.clear();
        self.bids.extend_from_slice(bids);
        self.asks.clear();
        self.asks.extend_from_slice(asks);
        self.finish_l2_book(venue_timestamp_ns, instrument);
        self.live_book_snapshot()
    }

    /// Apply a `bbo` update directly for the live stream, emitting compact
    /// [`LiveMarketDataUpdate::BookDelta`]s once seeded by an `l2Book`
    /// snapshot (or a small `BookSnapshot` if a `bbo` arrives before the first
    /// `l2Book`). Returns an empty `Vec` when the book did not change.
    pub(crate) fn apply_bbo_live(
        &mut self,
        venue_timestamp_ns: Option<i64>,
        bid: Option<HyperliquidLevel>,
        ask: Option<HyperliquidLevel>,
        instrument: &str,
    ) -> Vec<LiveMarketDataUpdate> {
        let mut deltas = Vec::new();
        if !self.apply_bbo_state_with_deltas(
            venue_timestamp_ns,
            bid,
            ask,
            instrument,
            self.seeded.then_some(&mut deltas),
        ) {
            return Vec::new();
        }
        if !self.seeded {
            return vec![self.live_book_snapshot()];
        }
        deltas
            .into_iter()
            .map(|delta| LiveMarketDataUpdate::BookDelta {
                side: LiveSide::from(delta.side),
                price: delta.price,
                qty_before: None,
                qty_after: delta.qty_after,
                level: None,
            })
            .collect()
    }

    /// Finish replacing the book with an `l2Book`'s levels, already in place.
    fn finish_l2_book(&mut self, venue_timestamp_ns: Option<i64>, instrument: &str) {
        let source = L2BookSource::of(venue_timestamp_ns, &self.bids, &self.asks);
        let L2BookSource::Venue(venue_timestamp_ns) = source else {
            self.forget();
            return;
        };
        self.seeded = true;
        self.sort();
        if let (Some(ts), Some(saved_bbo)) = (venue_timestamp_ns, self.last_bbo)
            && ts < saved_bbo.venue_ts
        {
            self.apply_bbo_level(Side::Buy, saved_bbo.bid);
            self.apply_bbo_level(Side::Sell, saved_bbo.ask);
            self.l2_book_preserved_bbo_top += 1;
            if self.l2_book_preserved_bbo_top == 1
                || self.l2_book_preserved_bbo_top.is_multiple_of(1000)
            {
                eprintln!(
                    "Hyperliquid {instrument}: preserved newer bbo top (venue_ts={}) \
                     over older l2Book (venue_ts={ts}); count={}",
                    saved_bbo.venue_ts, self.l2_book_preserved_bbo_top
                );
            }
        } else if venue_timestamp_ns.is_some() {
            self.last_bbo = None;
        }
        if let Some(ts) = venue_timestamp_ns {
            self.last_book_venue_ts =
                Some(self.last_book_venue_ts.map_or(ts, |last| last.max(ts)));
        }
    }

    /// Forget a lost connection's book, `bbo` and venue time: the next
    /// connection's first snapshot or `bbo`, maybe older, must neither take
    /// the old top back nor be dropped as stale.
    fn forget(&mut self) {
        *self = Self {
            stale_bbo_dropped: self.stale_bbo_dropped,
            l2_book_preserved_bbo_top: self.l2_book_preserved_bbo_top,
            ..Self::default()
        };
    }

    fn apply_bbo_state_with_deltas(
        &mut self,
        venue_timestamp_ns: Option<i64>,
        bid: Option<HyperliquidLevel>,
        ask: Option<HyperliquidLevel>,
        instrument: &str,
        mut deltas: Option<&mut Vec<BboDelta>>,
    ) -> bool {
        // HIP-4 `bbo` reports only direct-side orders while `l2` carries the
        // merged/complemented book, so overlaying `bbo` strips tighter levels.
        if instrument.starts_with("HYPERLIQUID.OUTCOME.") {
            return false;
        }
        if let (Some(ts), Some(last)) = (venue_timestamp_ns, self.last_book_venue_ts)
            && ts < last
        {
            self.stale_bbo_dropped += 1;
            if self.stale_bbo_dropped == 1 || self.stale_bbo_dropped.is_multiple_of(1000) {
                eprintln!(
                    "Hyperliquid {instrument}: dropped stale bbo (venue_ts={ts} < {last}); \
                     count={}",
                    self.stale_bbo_dropped
                );
            }
            return false;
        }
        if let Some(ts) = venue_timestamp_ns {
            self.last_book_venue_ts =
                Some(self.last_book_venue_ts.map_or(ts, |last| last.max(ts)));
            self.last_bbo = Some(SavedBbo {
                venue_ts: ts,
                bid,
                ask,
            });
        } else {
            self.last_bbo = None;
        }
        let bid_changed = self.apply_bbo_level_with_deltas(Side::Buy, bid, deltas.as_deref_mut());
        let ask_changed = self.apply_bbo_level_with_deltas(Side::Sell, ask, deltas);
        bid_changed || ask_changed
    }

    fn live_book_snapshot(&self) -> LiveMarketDataUpdate {
        LiveMarketDataUpdate::BookSnapshot {
            bids: self.live_levels(Side::Buy),
            asks: self.live_levels(Side::Sell),
        }
    }

    fn live_levels(&self, side: Side) -> Vec<LiveBookLevel> {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels
            .iter()
            .map(|level| {
                LiveBookLevel::new(level.price, level.size)
                    .with_order_count(u32::try_from(level.num_orders).ok())
            })
            .collect()
    }

    fn updates(
        &mut self,
        timestamp: Timestamp,
        venue_timestamp_ns: Option<i64>,
        kind: HyperliquidRawEventKind,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        match kind {
            HyperliquidRawEventKind::L2Book { bids, asks } => {
                // Always apply `l2Book` levels so depth below the top stays
                // fresh, but preserve a newer `bbo` top when `l2Book` carries
                // an older venue timestamp across the two subscriptions.
                self.bids = bids;
                self.asks = asks;
                self.finish_l2_book(venue_timestamp_ns, instrument.as_str());
                Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    self.feed_levels(Side::Buy),
                    self.feed_levels(Side::Sell),
                ))])
            }
            HyperliquidRawEventKind::Bbo { bid, ask } => {
                let mut deltas = Vec::new();
                if !self.apply_bbo_state_with_deltas(
                    venue_timestamp_ns,
                    bid,
                    ask,
                    instrument.as_str(),
                    self.seeded.then_some(&mut deltas),
                ) {
                    return Ok(Vec::new());
                }
                if !self.seeded {
                    return Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                        timestamp,
                        instrument,
                        self.feed_levels(Side::Buy),
                        self.feed_levels(Side::Sell),
                    ))]);
                }
                let updates = deltas
                    .into_iter()
                    .map(|delta| {
                        BookUpdate::new(timestamp, delta.side, delta.price, 0.0, delta.qty_after)
                    })
                    .collect();
                Ok(vec![MarketDataUpdate::multi_level_book_update(
                    instrument,
                    MultiLevelBookUpdate::new(timestamp, updates),
                )])
            }
            HyperliquidRawEventKind::Trade {
                side,
                price,
                size,
                hash,
                users,
            } => {
                let tx_hash = hash;
                let TradeUsers { buyer, seller } = users;
                Ok(vec![MarketDataUpdate::public_trade_update(
                    instrument,
                    monte_feed::PublicTradeUpdate::Hyperliquid(monte_feed::HyperliquidTradeUpdate {
                        trade_update: TradeUpdate::new(timestamp, side, price, size),
                        tx_hash,
                        buyer,
                        seller,
                    }),
                )])
            }
        }
    }

    fn apply_bbo_level(&mut self, side: Side, level: Option<HyperliquidLevel>) -> bool {
        self.apply_bbo_level_with_deltas(side, level, None)
    }

    fn apply_bbo_level_with_deltas(
        &mut self,
        side: Side,
        level: Option<HyperliquidLevel>,
        mut deltas: Option<&mut Vec<BboDelta>>,
    ) -> bool {
        let Some(level) = level else {
            return self.clear_side_with_deltas(side, deltas);
        };

        let removed =
            self.remove_levels_better_than_with_deltas(side, level.price, deltas.as_deref_mut());
        let before = self.set_level(side, level);
        let qty_after = if level.size <= 0.0 { 0.0 } else { level.size };
        if before != qty_after
            && let Some(deltas) = deltas
        {
            deltas.push(BboDelta {
                side,
                price: level.price,
                qty_after,
            });
        }
        removed || before != qty_after
    }

    fn clear_side_with_deltas(
        &mut self,
        side: Side,
        deltas: Option<&mut Vec<BboDelta>>,
    ) -> bool {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let was_non_empty = !levels.is_empty();
        if let Some(deltas) = deltas {
            for level in levels.iter() {
                deltas.push(BboDelta {
                    side,
                    price: level.price,
                    qty_after: 0.0,
                });
            }
        }
        levels.clear();
        was_non_empty
    }

    fn remove_levels_better_than_with_deltas(
        &mut self,
        side: Side,
        price: f64,
        deltas: Option<&mut Vec<BboDelta>>,
    ) -> bool {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let before = levels.len();
        if let Some(deltas) = deltas {
            for level in levels.iter() {
                if better_price(side, level.price, price) {
                    deltas.push(BboDelta {
                        side,
                        price: level.price,
                        qty_after: 0.0,
                    });
                }
            }
        }
        levels.retain(|level| !better_price(side, level.price, price));
        levels.len() != before
    }

    fn set_level(&mut self, side: Side, level: HyperliquidLevel) -> f64 {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        // A quantity or order-count change at the best price leaves
        // both sorted sides in place.
        if level.size > 0.0
            && let Some(best) = levels.first_mut()
            && best.price == level.price
        {
            let before = best.size;
            best.size = level.size;
            best.num_orders = level.num_orders;
            return before;
        }
        let before = levels
            .iter()
            .find(|existing| existing.price == level.price)
            .map(|existing| existing.size)
            .unwrap_or(0.0);
        if level.size <= 0.0 {
            levels.retain(|existing| existing.price != level.price);
        } else if let Some(existing) = levels
            .iter_mut()
            .find(|existing| existing.price == level.price)
        {
            existing.size = level.size;
            existing.num_orders = level.num_orders;
        } else {
            levels.push(level);
        }
        self.sort();
        before
    }

    /// A count outside the range a level holds reads as unknown rather than
    /// failing the segment: nothing prices against it, and `None` is the state
    /// every level already takes once the feed changes its quantity. The live
    /// recorder degrades the same way.
    fn feed_levels(&self, side: Side) -> Vec<FeedBookLevel> {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels
            .iter()
            .map(|level| {
                FeedBookLevel::aggregate(level.price, level.size)
                    .with_order_count(u32::try_from(level.num_orders).ok())
            })
            .collect()
    }

    fn sort(&mut self) {
        self.bids.sort_by(|left, right| {
            right
                .price
                .partial_cmp(&left.price)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        self.asks.sort_by(|left, right| {
            left.price
                .partial_cmp(&right.price)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }
}

/// An archived record, as far as replay reads it.
#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRecord {
    received_timestamp_ns: i64,
    /// The venue's time for the event; see `replay::venue_time`.
    timestamp_ns: i64,
    payload: HyperliquidRawEventKind,
}

fn read_events(
    records: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<HyperliquidRawEvent>,
) {
    for record in records {
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = record.received_timestamp_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        events.push(HyperliquidRawEvent {
            timestamp_ns,
            venue_timestamp_ns: super::venue_time(record.timestamp_ns, timestamp_ns),
            kind: record.payload.clone(),
        });
    }
}

fn market_dir(market_data_root: &Path, coin: &str) -> PathBuf {
    market_data_root
        .join("hyperliquid")
        .join("events")
        .join(coin)
}

fn better_price(side: Side, candidate: f64, current: f64) -> bool {
    match side {
        Side::Buy => candidate > current,
        Side::Sell => candidate < current,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn level(price: f64, size: f64) -> HyperliquidLevel {
        HyperliquidLevel {
            price,
            size,
            num_orders: 1,
        }
    }

    fn prices(levels: &[HyperliquidLevel]) -> Vec<f64> {
        levels.iter().map(|level| level.price).collect()
    }

    fn sizes(levels: &[HyperliquidLevel]) -> Vec<f64> {
        levels.iter().map(|level| level.size).collect()
    }

    /// A snapshot replaces both sides and orders each best first.
    #[test]
    fn snapshot_orders_each_side_best_first() {
        let mut book = HyperliquidBookState::default();
        let updates = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 1,
                    venue_timestamp_ns: None,
                    kind: HyperliquidRawEventKind::L2Book {
                        bids: vec![level(99.0, 1.0), level(101.0, 2.0), level(100.0, 3.0)],
                        asks: vec![level(104.0, 1.0), level(102.0, 2.0), level(103.0, 3.0)],
                    },
                },
                InstrumentId::from("HYPERLIQUID.BTCUSDCP"),
            )
            .unwrap();

        assert_eq!(updates.len(), 1);
        assert_eq!(prices(&book.bids), vec![101.0, 100.0, 99.0]);
        assert_eq!(prices(&book.asks), vec![102.0, 103.0, 104.0]);
    }

    /// Every `l2Book` snapshot carries the order count Hyperliquid reported for
    /// each level, and a newer `bbo` top preserved across an older `l2Book`
    /// keeps its reported count too.
    #[test]
    fn snapshots_carry_the_reported_order_counts() {
        let counted = |price, size, num_orders| HyperliquidLevel {
            price,
            size,
            num_orders,
        };
        let counts = |levels: &[FeedBookLevel]| {
            levels
                .iter()
                .map(|level| level.order_count)
                .collect::<Vec<_>>()
        };
        let instrument = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
        let mut book = HyperliquidBookState::default();
        let initial = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 1,
                    venue_timestamp_ns: Some(1_000),
                    kind: HyperliquidRawEventKind::L2Book {
                        bids: vec![counted(101.0, 2.0, 3), counted(100.0, 1.0, 1)],
                        asks: vec![counted(102.0, 4.0, 5)],
                    },
                },
                instrument.clone(),
            )
            .unwrap();
        let snapshot = initial[0].as_book_snapshot().unwrap();
        assert_eq!(counts(&snapshot.bids), [Some(3), Some(1)]);
        assert_eq!(counts(&snapshot.asks), [Some(5)]);

        let bbo_updates = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 2,
                    venue_timestamp_ns: Some(2_000),
                    kind: HyperliquidRawEventKind::Bbo {
                        bid: Some(counted(101.0, 6.0, 4)),
                        ask: Some(counted(102.0, 4.0, 5)),
                    },
                },
                instrument.clone(),
            )
            .unwrap();
        assert!(bbo_updates[0].as_multi_level_book_update().is_some());

        // An older l2Book preserves the fresher BBO top and its order count.
        let preserved = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 3,
                    venue_timestamp_ns: Some(1_500),
                    kind: HyperliquidRawEventKind::L2Book {
                        bids: vec![counted(101.0, 2.0, 3), counted(100.0, 1.0, 1)],
                        asks: vec![counted(102.0, 4.0, 5)],
                    },
                },
                instrument,
            )
            .unwrap();
        let snapshot = preserved[0].as_book_snapshot().unwrap();
        assert_eq!(counts(&snapshot.bids), [Some(4), Some(1)]);
        assert_eq!(counts(&snapshot.asks), [Some(5)]);
    }

    /// The archived count is a `long`, so one outside the range a level holds
    /// reads as unknown. Failing the segment would lose a whole replay window
    /// over a field nothing prices against, and the recorder keeps going.
    #[test]
    fn an_out_of_range_order_count_reads_as_unknown() {
        let mut book = HyperliquidBookState::default();
        let updates = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 1,
                    venue_timestamp_ns: None,
                    kind: HyperliquidRawEventKind::L2Book {
                        bids: vec![HyperliquidLevel {
                            price: 101.0,
                            size: 2.0,
                            num_orders: -1,
                        }],
                        asks: vec![HyperliquidLevel {
                            price: 102.0,
                            size: 4.0,
                            num_orders: i64::from(u32::MAX) + 1,
                        }],
                    },
                },
                InstrumentId::from("HYPERLIQUID.BTCUSDCP"),
            )
            .unwrap();

        let snapshot = updates[0].as_book_snapshot().unwrap();
        assert_eq!(snapshot.bids[0].order_count, None);
        assert_eq!(snapshot.asks[0].order_count, None);
    }

    /// A BBO inside the book drops everything resting better than it.
    #[test]
    fn bbo_drops_levels_better_than_the_new_top() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0), level(99.0, 3.0)];
        book.asks = vec![level(102.0, 1.0), level(103.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(100.5, 5.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![100.5, 100.0, 99.0]);
        assert_eq!(sizes(&book.bids), vec![5.0, 2.0, 3.0]);
    }

    /// The ask side drops levels below a new best ask, keeping ascending order.
    #[test]
    fn bbo_drops_ask_levels_better_than_the_new_top() {
        let mut book = HyperliquidBookState::default();
        book.asks = vec![level(102.0, 1.0), level(103.0, 2.0), level(104.0, 3.0)];

        let changed = book.apply_bbo_level(Side::Sell, Some(level(103.5, 7.0)));

        assert!(changed);
        assert_eq!(prices(&book.asks), vec![103.5, 104.0]);
        assert_eq!(sizes(&book.asks), vec![7.0, 3.0]);
    }

    /// Re-sending the resting top level changes nothing and reports no change.
    #[test]
    fn bbo_repeating_the_top_level_reports_no_change() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(101.0, 1.0)));

        assert!(!changed);
        assert_eq!(prices(&book.bids), vec![101.0, 100.0]);
        assert_eq!(sizes(&book.bids), vec![1.0, 2.0]);
    }

    /// Resizing the resting top level reports a change and keeps its place.
    #[test]
    fn bbo_resizing_the_top_level_reports_a_change() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(101.0, 4.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![101.0, 100.0]);
        assert_eq!(sizes(&book.bids), vec![4.0, 2.0]);
    }

    #[test]
    fn bbo_count_only_change_keeps_the_price_and_size() {
        let mut book = HyperliquidBookState::default();
        book.asks = vec![level(101.0, 2.0), level(102.0, 3.0)];
        let mut top = book.asks[0];
        top.num_orders = 7;
        assert!(!book.apply_bbo_level(Side::Sell, Some(top)));
        assert_eq!(book.asks, vec![top, level(102.0, 3.0)]);
    }

    /// A level sent with no size leaves the book rather than resting at zero.
    /// The levels better than it go too, as they do for any BBO, so a zero at
    /// the top of a two level side empties it.
    #[test]
    fn bbo_with_zero_size_removes_the_level() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0), level(99.0, 3.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(100.0, 0.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![99.0]);
    }

    /// A BBO worse than everything resting takes its place in book order.
    #[test]
    fn bbo_below_the_book_is_inserted_in_order() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(99.5, 6.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![99.5]);
        assert_eq!(sizes(&book.bids), vec![6.0]);
    }

    /// An absent BBO clears the side, and clearing an empty side is no change.
    #[test]
    fn bbo_absent_clears_the_side_once() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0)];

        assert!(book.apply_bbo_level(Side::Buy, None));
        assert!(book.bids.is_empty());
        assert!(!book.apply_bbo_level(Side::Buy, None));
    }

    #[test]
    fn older_l2_book_does_not_overwrite_fresher_bbo() {
        let mut book = HyperliquidBookState::default();
        let inst = InstrumentId::from("HYPERLIQUID.MONUSDCP");

        // Initial l2Book seeds at venue_ts = 1000.
        let seeded = book
            .updates(
                100,
                Some(1_000),
                HyperliquidRawEventKind::L2Book {
                    bids: vec![level(100.0, 10.0)],
                    asks: vec![level(101.0, 10.0)],
                },
                inst.clone(),
            )
            .unwrap();
        assert_eq!(seeded.len(), 1);

        // Fresher bbo arrives at venue_ts = 2000.
        let bbo = book
            .updates(
                200,
                Some(2_000),
                HyperliquidRawEventKind::Bbo {
                    bid: Some(level(100.5, 5.0)),
                    ask: Some(level(101.5, 5.0)),
                },
                inst.clone(),
            )
            .unwrap();
        assert_eq!(bbo.len(), 1);

        // Stale l2Book generated at venue_ts = 1500 arrives late: its deeper
        // levels are applied while the fresher bbo top (100.5 / 101.5) is kept
        // and any stale better levels from the l2Book are stripped.
        let late = book
            .updates(
                300,
                Some(1_500),
                HyperliquidRawEventKind::L2Book {
                    bids: vec![level(100.6, 8.0), level(100.0, 10.0), level(99.5, 20.0)],
                    asks: vec![level(101.4, 8.0), level(101.6, 15.0), level(102.0, 25.0)],
                },
                inst.clone(),
            )
            .unwrap();
        assert_eq!(late.len(), 1);
        assert_eq!(book.l2_book_preserved_bbo_top, 1);
        assert_eq!(
            book.bids.iter().map(|l| (l.price, l.size)).collect::<Vec<_>>(),
            vec![(100.5, 5.0), (100.0, 10.0), (99.5, 20.0)]
        );
        assert_eq!(
            book.asks.iter().map(|l| (l.price, l.size)).collect::<Vec<_>>(),
            vec![(101.5, 5.0), (101.6, 15.0), (102.0, 25.0)]
        );

        // Stale bbo older than the latest book venue_ts (2000) is dropped.
        let stale_bbo = book
            .updates(
                350,
                Some(1_900),
                HyperliquidRawEventKind::Bbo {
                    bid: Some(level(99.0, 1.0)),
                    ask: Some(level(103.0, 1.0)),
                },
                inst.clone(),
            )
            .unwrap();
        assert!(stale_bbo.is_empty());
        assert_eq!(book.stale_bbo_dropped, 1);
        assert_eq!(book.bids[0].price, 100.5);
        assert_eq!(book.asks[0].price, 101.5);

        // Newer l2Book at venue_ts = 2500 replaces both top and depth.
        let newer = book
            .updates(
                400,
                Some(2_500),
                HyperliquidRawEventKind::L2Book {
                    bids: vec![level(100.8, 12.0)],
                    asks: vec![level(101.2, 12.0)],
                },
                inst,
            )
            .unwrap();
        assert_eq!(newer.len(), 1);
        assert_eq!(book.bids[0].price, 100.8);
        assert_eq!(book.asks[0].price, 101.2);
    }

    #[test]
    fn bbo_before_first_l2_book_keeps_fresher_top_and_takes_depth() {
        let mut book = HyperliquidBookState::default();
        let inst = InstrumentId::from("HYPERLIQUID.MONUSDCP");
        let level = |price, size| HyperliquidLevel {
            price,
            size,
            num_orders: 1,
        };

        // BBO arrives first at venue_ts = 2000.
        let bbo = book
            .updates(
                100,
                Some(2_000),
                HyperliquidRawEventKind::Bbo {
                    bid: Some(level(100.5, 5.0)),
                    ask: Some(level(101.5, 5.0)),
                },
                inst.clone(),
            )
            .unwrap();
        assert_eq!(bbo.len(), 1);

        // First l2Book arrives with an older venue_ts = 1500: keep bbo top,
        // take deeper l2Book levels.
        let first_l2 = book
            .updates(
                200,
                Some(1_500),
                HyperliquidRawEventKind::L2Book {
                    bids: vec![level(100.0, 10.0), level(99.5, 20.0)],
                    asks: vec![level(101.0, 10.0), level(102.0, 20.0)],
                },
                inst,
            )
            .unwrap();
        assert_eq!(first_l2.len(), 1);
        assert_eq!(book.l2_book_preserved_bbo_top, 1);
        assert_eq!(
            book.bids.iter().map(|l| (l.price, l.size)).collect::<Vec<_>>(),
            vec![(100.5, 5.0), (100.0, 10.0), (99.5, 20.0)]
        );
        assert_eq!(
            book.asks.iter().map(|l| (l.price, l.size)).collect::<Vec<_>>(),
            vec![(101.5, 5.0), (102.0, 20.0)]
        );
    }

    #[test]
    fn untimed_events_apply_alongside_timed_ones() {
        let mut book = HyperliquidBookState::default();
        let inst = InstrumentId::from("HYPERLIQUID.MONUSDCP");
        let level = |price, size| HyperliquidLevel {
            price,
            size,
            num_orders: 1,
        };

        book.updates(
            100,
            Some(2_000),
            HyperliquidRawEventKind::Bbo {
                bid: Some(level(100.5, 5.0)),
                ask: Some(level(101.5, 5.0)),
            },
            inst.clone(),
        )
        .unwrap();

        // Untimed l2Book applies directly without failing or dropping.
        let untimed_l2 = book
            .updates(
                200,
                None,
                HyperliquidRawEventKind::L2Book {
                    bids: vec![level(100.0, 10.0)],
                    asks: vec![level(101.0, 10.0)],
                },
                inst.clone(),
            )
            .unwrap();
        assert_eq!(untimed_l2.len(), 1);
        assert_eq!(book.bids[0].price, 100.0);

        // Untimed bbo applies directly even when last_book_venue_ts is set.
        let untimed_bbo = book
            .updates(
                300,
                None,
                HyperliquidRawEventKind::Bbo {
                    bid: Some(level(100.2, 4.0)),
                    ask: Some(level(101.2, 4.0)),
                },
                inst,
            )
            .unwrap();
        assert_eq!(untimed_bbo.len(), 1);
        assert_eq!(book.bids[0].price, 100.2);
        assert_eq!(book.asks[0].price, 101.2);
    }

    /// The bid prices of the whole book `state` emits for `kind`, timed
    /// `venue_ts`, in replay or the `live` stream; `None` for changes or none.
    fn whole_book(
        state: &mut HyperliquidBookState,
        live: bool,
        venue_ts: Option<i64>,
        kind: HyperliquidRawEventKind,
    ) -> Option<Vec<f64>> {
        let inst = "HYPERLIQUID.MONUSDCP";
        if !live {
            let updates = state.updates(0, venue_ts, kind, inst.into()).unwrap();
            let book = updates.first()?.as_book_snapshot()?;
            return Some(book.bids.iter().map(|level| level.price).collect());
        }
        let updates = match kind {
            HyperliquidRawEventKind::L2Book { bids, asks } => {
                vec![state.apply_l2_book_live(venue_ts, &bids, &asks, inst)]
            }
            HyperliquidRawEventKind::Bbo { bid, ask } => {
                state.apply_bbo_live(venue_ts, bid, ask, inst)
            }
            HyperliquidRawEventKind::Trade { .. } => unreachable!("books only"),
        };
        let [LiveMarketDataUpdate::BookSnapshot { bids, .. }] = updates.as_slice() else {
            return None;
        };
        Some(bids.iter().map(|level| level.price).collect())
    }

    /// Once a lost connection's empty, untimed book arrives, nothing that
    /// connection left reaches the next one's book, in replay and the live
    /// stream alike, whichever subscription the next one hears from first:
    /// neither the old `bbo` top (venue time 2000) over the new, older
    /// snapshot (1999), nor the old venue time over the new, older `bbo`.
    #[test]
    fn a_lost_connection_leaves_nothing_in_the_next_ones_book() {
        use HyperliquidRawEventKind::{Bbo, L2Book};
        use L2BookSource::{ConnectionLost, Venue};
        let book = |bids: &[f64]| L2Book {
            bids: bids.iter().map(|&bid| level(bid, 7.0)).collect(),
            asks: bids.iter().map(|&bid| level(bid + 3.0, 8.0)).collect(),
        };
        let bbo = |bid, ask| Bbo {
            bid: Some(level(bid, 2.0)),
            ask: Some(level(ask, 2.0)),
        };
        for (live, bbo_first) in [(false, false), (false, true), (true, false), (true, true)] {
            let case = format!("live {live}, bbo first {bbo_first}");
            let mut state = HyperliquidBookState::default();
            let mut take = |venue_ts, kind| whole_book(&mut state, live, venue_ts, kind);
            take(Some(1_000), book(&[100.0]));
            assert_eq!(take(Some(2_000), bbo(100.5, 100.8)), None, "{case}");
            assert_eq!(take(None, book(&[])), Some(vec![]), "{case}");
            if bbo_first {
                let top = take(Some(1_999), bbo(99.5, 100.5));
                assert_eq!(top, Some(vec![99.5]), "{case}");
            }
            let seeded = take(Some(1_999), book(&[99.0]));
            assert_eq!(seeded, Some(vec![99.0]), "{case}");
            assert_eq!(take(Some(2_100), bbo(99.0, 102.0)), None, "{case}");
            let counts = (state.stale_bbo_dropped, state.l2_book_preserved_bbo_top);
            assert_eq!(counts, (0, 0), "{case}");
        }
        // Only an untimed empty book is the recorder's.
        assert_eq!(L2BookSource::of(None, &[], &[]), ConnectionLost);
        assert_eq!(L2BookSource::of(None, &[], &[level(1.0, 1.0)]), Venue(None));
        assert_eq!(L2BookSource::of(Some(5), &[], &[]), Venue(Some(5)));
    }

    #[test]
    fn a_sidecar_names_a_coin_recorded_before_headers() {
        let root = std::env::temp_dir().join(format!("hl_sidecar_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        crate::replay::recorded_markets::write_legacy_market(
            &root.join("hyperliquid/events/MON"),
            "hyperliquid",
            "HYPERLIQUID.MONUSDCP",
            serde_json::json!({"coin": "MON", "symbol": "MONUSDCP"}),
            serde_json::json!({}),
        );
        let source = HyperliquidHistoricalSource;
        let coin = source
            .coin_for_instrument(&root, &InstrumentId::from("HYPERLIQUID.MONUSDCP"))
            .unwrap();
        assert_eq!(coin, "MON");
        assert!(
            source
                .coin_for_instrument(&root, &InstrumentId::from("HYPERLIQUID.MON"))
                .is_err()
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// A coin's older segments can predate the `market_definition` header;
    /// the newest one names the market.
    #[test]
    fn a_market_dir_resolves_from_its_newest_segment() {
        let root = std::env::temp_dir().join(format!("hl_newest_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let market_dir = root.join("hyperliquid/events/xyz:TSLA");
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"Row","fields":[{"name":"x","type":"long"}]}"#,
        )
        .unwrap();
        let write = |day: &str, name: &str, definition: Option<&str>| {
            let dir = market_dir.join(day);
            fs::create_dir_all(&dir).unwrap();
            let mut writer =
                apache_avro::Writer::new(&schema, fs::File::create(dir.join(name)).unwrap());
            if let Some(definition) = definition {
                writer
                    .add_user_metadata("market_definition".to_owned(), definition)
                    .unwrap();
            }
            writer
                .append(apache_avro::types::Value::Record(vec![(
                    "x".to_owned(),
                    apache_avro::types::Value::Long(1),
                )]))
                .unwrap();
            writer.flush().unwrap();
        };
        let definition = serde_json::json!({
            "schema_version": 1,
            "instrument": "HYPERLIQUID.XYZ.TSLAUSDCP",
            "coin": "xyz:TSLA",
            "kind": "perp",
            "dex": "xyz",
            "base": "TSLA",
            "quote": "USDC",
            "sz_decimals": 3,
            "max_price_decimals": 3
        })
        .to_string();
        write("2026/06/01", "100_200.avro", None);
        write("2026/06/02", "300_400.avro", Some(&definition));

        let source = HyperliquidHistoricalSource;
        let coin = source
            .coin_for_instrument(&root, &InstrumentId::from("HYPERLIQUID.XYZ.TSLAUSDCP"))
            .unwrap();
        assert_eq!(coin, "xyz:TSLA");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn bbo_before_first_l2_book_emits_snapshot_then_deltas_after_seeding() {
        let mut replay_book = HyperliquidBookState::default();
        let mut live_book = HyperliquidBookState::default();
        let inst = InstrumentId::from("HYPERLIQUID.MONUSDCP");

        // Before the first l2Book, a BBO emits a compact BookSnapshot in both
        // replay and live.
        let replay_pre = replay_book
            .updates(
                100,
                Some(1_000),
                HyperliquidRawEventKind::Bbo {
                    bid: Some(level(100.0, 5.0)),
                    ask: Some(level(101.0, 6.0)),
                },
                inst.clone(),
            )
            .unwrap();
        assert_eq!(replay_pre.len(), 1);
        assert!(replay_pre[0].as_book_snapshot().is_some());

        let live_pre = live_book.apply_bbo_live(
            Some(1_000),
            Some(level(100.0, 5.0)),
            Some(level(101.0, 6.0)),
            inst.as_str(),
        );
        assert_eq!(live_pre.len(), 1);
        assert!(matches!(live_pre[0], LiveMarketDataUpdate::BookSnapshot { .. }));

        // l2Book seeds the state.
        let replay_l2 = replay_book
            .updates(
                200,
                Some(2_000),
                HyperliquidRawEventKind::L2Book {
                    bids: vec![level(100.0, 5.0), level(99.0, 10.0)],
                    asks: vec![level(101.0, 6.0), level(102.0, 12.0)],
                },
                inst.clone(),
            )
            .unwrap();
        assert!(replay_l2[0].as_book_snapshot().is_some());
        let live_l2 = live_book.apply_l2_book_live(
            Some(2_000),
            &[level(100.0, 5.0), level(99.0, 10.0)],
            &[level(101.0, 6.0), level(102.0, 12.0)],
            inst.as_str(),
        );
        assert!(matches!(live_l2, LiveMarketDataUpdate::BookSnapshot { .. }));

        // Subsequent BBO emits BookDeltas in both replay and live.
        let replay_post = replay_book
            .updates(
                300,
                Some(3_000),
                HyperliquidRawEventKind::Bbo {
                    bid: Some(level(100.0, 8.0)),
                    ask: Some(level(101.0, 6.0)),
                },
                inst.clone(),
            )
            .unwrap();
        let multi = replay_post[0]
            .as_multi_level_book_update()
            .expect("multi-level delta after seeding");
        assert_eq!(multi.updates.len(), 1);
        assert_eq!(
            (
                multi.updates[0].side,
                multi.updates[0].price,
                multi.updates[0].qty_before,
                multi.updates[0].qty_after
            ),
            (Side::Buy, 100.0, 0.0, 8.0)
        );

        let live_post = live_book.apply_bbo_live(
            Some(3_000),
            Some(level(100.0, 8.0)),
            Some(level(101.0, 6.0)),
            inst.as_str(),
        );
        assert_eq!(live_post.len(), 1);
        assert!(matches!(
            live_post[0],
            LiveMarketDataUpdate::BookDelta {
                side: LiveSide::Buy,
                price,
                qty_before: None,
                qty_after: 8.0,
                level: None,
            } if price == 100.0
        ));
    }

    #[test]
    fn bbo_deltas_cover_side_clear_zero_size_and_negative_size() {
        let mut book = HyperliquidBookState::default();
        let inst = InstrumentId::from("HYPERLIQUID.MONUSDCP");
        book.updates(
            100,
            Some(1_000),
            HyperliquidRawEventKind::L2Book {
                bids: vec![level(100.0, 5.0), level(99.0, 10.0)],
                asks: vec![level(101.0, 6.0)],
            },
            inst.clone(),
        )
        .unwrap();

        // Clearing the bid side emits zeroing deltas for every resting bid.
        let cleared = book
            .updates(
                200,
                Some(2_000),
                HyperliquidRawEventKind::Bbo {
                    bid: None,
                    ask: Some(level(101.0, 6.0)),
                },
                inst.clone(),
            )
            .unwrap();
        let multi = cleared[0].as_multi_level_book_update().unwrap();
        assert_eq!(
            multi
                .updates
                .iter()
                .map(|u| (u.side, u.price, u.qty_after))
                .collect::<Vec<_>>(),
            vec![(Side::Buy, 100.0, 0.0), (Side::Buy, 99.0, 0.0)]
        );

        // Zeroing an existing ask level emits a single qty_after=0.0 delta.
        let zeroed = book
            .updates(
                300,
                Some(3_000),
                HyperliquidRawEventKind::Bbo {
                    bid: None,
                    ask: Some(level(101.0, 0.0)),
                },
                inst.clone(),
            )
            .unwrap();
        let multi = zeroed[0].as_multi_level_book_update().unwrap();
        assert_eq!(
            multi
                .updates
                .iter()
                .map(|u| (u.side, u.price, u.qty_after))
                .collect::<Vec<_>>(),
            vec![(Side::Sell, 101.0, 0.0)]
        );

        // A negative size on an absent level is treated as 0.0 -> no change,
        // no empty MultiLevelBookUpdate emitted.
        let negative_noop = book
            .updates(
                400,
                Some(4_000),
                HyperliquidRawEventKind::Bbo {
                    bid: None,
                    ask: Some(level(101.0, -1.0)),
                },
                inst,
            )
            .unwrap();
        assert!(negative_noop.is_empty());
    }

    fn write_hyperliquid_avro(schema_json: &str, records: Vec<apache_avro::types::Value>) -> Vec<u8> {
        let schema = apache_avro::Schema::parse_str(schema_json).unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        for record in records {
            writer.append(record).unwrap();
        }
        writer.into_inner().unwrap()
    }

    fn trade_record(
        seq: i64,
        ts_ns: i64,
        hash: &str,
        users: &[&str],
    ) -> apache_avro::types::Value {
        use apache_avro::types::Value;
        let payload = Value::Record(vec![
            ("side".into(), Value::Enum(1, "Buy".into())),
            ("price".into(), Value::Double(100.5)),
            ("size".into(), Value::Double(2.5)),
            ("hash".into(), Value::String(hash.into())),
            ("tradeId".into(), Value::String(seq.to_string())),
            (
                "users".into(),
                Value::Array(
                    users
                        .iter()
                        .map(|u| Value::String((*u).into()))
                        .collect(),
                ),
            ),
        ]);
        Value::Record(vec![
            ("eventType".into(), Value::Enum(3, "Trade".into())),
            ("sequenceNumber".into(), Value::Long(seq)),
            ("timestampNs".into(), Value::Long(ts_ns)),
            ("receivedTimestampNs".into(), Value::Long(ts_ns)),
            ("payload".into(), Value::Union(2, Box::new(payload))),
        ])
    }

    #[test]
    fn trade_avro_decode_parses_hash_and_users_across_lengths_and_malformed_hex() {
        let schema_json = include_str!("../../schemas/hyperliquid_market_event.avsc");
        let hash_hex = format!("0x{}", "ab".repeat(32));
        let hash_no_prefix = "cd".repeat(32);
        let buyer_hex = format!("0x{}", "11".repeat(20));
        let seller_hex = format!("0x{}", "22".repeat(20));
        let extra_hex = format!("0x{}", "33".repeat(20));

        let bytes = write_hyperliquid_avro(
            schema_json,
            vec![
                // Valid 0x-prefixed hash + 2 users (buyer, seller)
                trade_record(1, 1_000, &hash_hex, &[&buyer_hex, &seller_hex]),
                // Valid unprefixed hash + 0 users
                trade_record(2, 2_000, &hash_no_prefix, &[]),
                // Malformed hash + 1 valid user
                trade_record(3, 3_000, "0x1", &[&buyer_hex]),
                // Valid hash + 3 users (3rd drained cleanly, stream remains aligned)
                trade_record(4, 4_000, &hash_hex, &[&buyer_hex, &seller_hex, &extra_hex]),
                // Invalid buyer + valid seller, followed by another record to confirm alignment
                trade_record(5, 5_000, "", &["not-hex", &seller_hex]),
                // Valid buyer + invalid seller
                trade_record(6, 6_000, &hash_no_prefix, &[&buyer_hex, "0xdead"]),
            ],
        );

        let dir = std::env::temp_dir().join(format!("hl_trade_hex_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("trades.avro");
        fs::write(&path, bytes).unwrap();
        crate::replay::avro_layout::check_rows(&path, direct::compile, direct::decode);
        let records: Vec<ArchivedRecord> = crate::avro_decode::read_all(&path).unwrap();
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(records.len(), 6);

        let mut book = HyperliquidBookState::default();
        let inst = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
        let decoded: Vec<_> = records
            .into_iter()
            .map(|rec| {
                let updates = book
                    .apply_to_updates(
                        HyperliquidRawEvent {
                            timestamp_ns: rec.received_timestamp_ns,
                            venue_timestamp_ns: None,
                            kind: rec.payload,
                        },
                        inst.clone(),
                    )
                    .unwrap();
                match &updates[0].payload {
                    monte_engine::MarketDataUpdatePayload::PublicTrade(
                        monte_feed::PublicTradeUpdate::Hyperliquid(t),
                    ) => (t.tx_hash, t.buyer, t.seller),
                    other => panic!("expected hyperliquid trade update, got {other:?}"),
                }
            })
            .collect();

        assert_eq!(
            decoded,
            vec![
                (Some([0xab; 32]), Some([0x11; 20]), Some([0x22; 20])),
                (Some([0xcd; 32]), None, None),
                (None, Some([0x11; 20]), None),
                (Some([0xab; 32]), Some([0x11; 20]), Some([0x22; 20])),
                (None, None, Some([0x22; 20])),
                (Some([0xcd; 32]), Some([0x11; 20]), None),
            ]
        );
    }

    #[test]
    fn trade_avro_decode_supports_omitted_and_nullable_hash_and_users() {
        use apache_avro::types::Value;

        // Legacy schema omitting hash and users fields altogether.
        let omitted_schema = r#"{
            "type": "record",
            "name": "MarketEvent",
            "fields": [
                {"name": "timestampNs", "type": "long"},
                {"name": "receivedTimestampNs", "type": "long"},
                {"name": "payload", "type": [
                    {"type": "record", "name": "L2BookPayload", "fields": [
                        {"name": "bids", "type": {"type": "array", "items": {"type": "record", "name": "L", "fields": [{"name": "price", "type": "double"}, {"name": "size", "type": "double"}, {"name": "numOrders", "type": "long"}]}}},
                        {"name": "asks", "type": {"type": "array", "items": "L"}}
                    ]},
                    {"type": "record", "name": "BboPayload", "fields": [
                        {"name": "bid", "type": ["null", "L"], "default": null},
                        {"name": "ask", "type": ["null", "L"], "default": null}
                    ]},
                    {"type": "record", "name": "TradePayload", "fields": [
                        {"name": "side", "type": {"type": "enum", "name": "TradeSide", "symbols": ["Reserved0", "Buy", "Sell"]}},
                        {"name": "price", "type": "double"},
                        {"name": "size", "type": "double"}
                    ]}
                ]}
            ]
        }"#;
        let omitted_payload = Value::Record(vec![
            ("side".into(), Value::Enum(2, "Sell".into())),
            ("price".into(), Value::Double(50.0)),
            ("size".into(), Value::Double(1.0)),
        ]);
        let omitted_bytes = write_hyperliquid_avro(
            omitted_schema,
            vec![Value::Record(vec![
                ("timestampNs".into(), Value::Long(1_000)),
                ("receivedTimestampNs".into(), Value::Long(1_000)),
                ("payload".into(), Value::Union(2, Box::new(omitted_payload))),
            ])],
        );

        // Nullable union schema with both null and Some values.
        let nullable_schema = r#"{
            "type": "record",
            "name": "MarketEvent",
            "fields": [
                {"name": "timestampNs", "type": "long"},
                {"name": "receivedTimestampNs", "type": "long"},
                {"name": "payload", "type": [
                    {"type": "record", "name": "L2BookPayload", "fields": [
                        {"name": "bids", "type": {"type": "array", "items": {"type": "record", "name": "L", "fields": [{"name": "price", "type": "double"}, {"name": "size", "type": "double"}, {"name": "numOrders", "type": "long"}]}}},
                        {"name": "asks", "type": {"type": "array", "items": "L"}}
                    ]},
                    {"type": "record", "name": "BboPayload", "fields": [
                        {"name": "bid", "type": ["null", "L"], "default": null},
                        {"name": "ask", "type": ["null", "L"], "default": null}
                    ]},
                    {"type": "record", "name": "TradePayload", "fields": [
                        {"name": "side", "type": {"type": "enum", "name": "TradeSide", "symbols": ["Reserved0", "Buy", "Sell"]}},
                        {"name": "price", "type": "double"},
                        {"name": "size", "type": "double"},
                        {"name": "hash", "type": ["null", "string"], "default": null},
                        {"name": "users", "type": ["null", {"type": "array", "items": "string"}], "default": null}
                    ]}
                ]}
            ]
        }"#;
        let hash_hex = format!("0x{}", "ef".repeat(32));
        let buyer_hex = format!("0x{}", "aa".repeat(20));
        let seller_hex = format!("0x{}", "bb".repeat(20));
        let null_payload = Value::Record(vec![
            ("side".into(), Value::Enum(1, "Buy".into())),
            ("price".into(), Value::Double(51.0)),
            ("size".into(), Value::Double(2.0)),
            ("hash".into(), Value::Union(0, Box::new(Value::Null))),
            ("users".into(), Value::Union(0, Box::new(Value::Null))),
        ]);
        let some_payload = Value::Record(vec![
            ("side".into(), Value::Enum(2, "Sell".into())),
            ("price".into(), Value::Double(52.0)),
            ("size".into(), Value::Double(3.0)),
            (
                "hash".into(),
                Value::Union(1, Box::new(Value::String(hash_hex))),
            ),
            (
                "users".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![
                        Value::String(buyer_hex),
                        Value::String(seller_hex),
                    ])),
                ),
            ),
        ]);
        let nullable_bytes = write_hyperliquid_avro(
            nullable_schema,
            vec![
                Value::Record(vec![
                    ("timestampNs".into(), Value::Long(2_000)),
                    ("receivedTimestampNs".into(), Value::Long(2_000)),
                    ("payload".into(), Value::Union(2, Box::new(null_payload))),
                ]),
                Value::Record(vec![
                    ("timestampNs".into(), Value::Long(3_000)),
                    ("receivedTimestampNs".into(), Value::Long(3_000)),
                    ("payload".into(), Value::Union(2, Box::new(some_payload))),
                ]),
            ],
        );

        let dir = std::env::temp_dir().join(format!("hl_trade_null_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let omitted_path = dir.join("omitted.avro");
        let nullable_path = dir.join("nullable.avro");
        fs::write(&omitted_path, omitted_bytes).unwrap();
        fs::write(&nullable_path, nullable_bytes).unwrap();

        let inst = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
        let mut book = HyperliquidBookState::default();
        let extract = |book: &mut HyperliquidBookState, path: &Path| {
            crate::avro_decode::read_all::<ArchivedRecord>(path)
                .unwrap()
                .into_iter()
                .map(|rec| {
                    let updates = book
                        .apply_to_updates(
                            HyperliquidRawEvent {
                                timestamp_ns: rec.received_timestamp_ns,
                                venue_timestamp_ns: None,
                                kind: rec.payload,
                            },
                            inst.clone(),
                        )
                        .unwrap();
                    match &updates[0].payload {
                        monte_engine::MarketDataUpdatePayload::PublicTrade(
                            monte_feed::PublicTradeUpdate::Hyperliquid(t),
                        ) => (t.tx_hash, t.buyer, t.seller),
                        other => panic!("expected hyperliquid trade update, got {other:?}"),
                    }
                })
                .collect::<Vec<_>>()
        };

        let omitted_decoded = extract(&mut book, &omitted_path);
        let nullable_decoded = extract(&mut book, &nullable_path);
        let _ = fs::remove_dir_all(&dir);

        assert_eq!(omitted_decoded, vec![(None, None, None)]);
        assert_eq!(
            nullable_decoded,
            vec![
                (None, None, None),
                (Some([0xef; 32]), Some([0xaa; 20]), Some([0xbb; 20])),
            ]
        );
    }
}
