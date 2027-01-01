//! Replay for venues that archive absolute level changes: Binance, Bitget,
//! Bybit, CDC, Coinbase, Extended, Gate, Kraken, KuCoin, Lighter, OKX,
//! Polymarket, QFEX, and Upbit.
//!
//! Their event streams share one payload union (snapshot, level changes,
//! trade), so one reader serves them all. Each event replays as the live
//! stream carries it: a venue snapshot of aggregate levels in the order the
//! venue sent them, and level changes with the quantity after and nothing
//! else. The feed builds the book from them, as it does live.
//!
//! A venue whose recorder archives a whole book at least every minute
//! (Binance: every partial-depth message, and the diff-depth recorder's minute
//! image) seeds replay from the newest snapshot at or before the start, so
//! the book is whole from the first packet rather than built up from level
//! changes. That snapshot and the events after it replay from before the
//! start.

use super::continuation::ReplayContinuation;
use super::recorded_markets::market_dir_name;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, is_print};
use crate::trade_order::TradeText;
pub(super) use crate::trade_order::TradeText as ArchivedTradeType;
use anyhow::{Context, Result, anyhow};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate, SourceExchange};
use monte_feed::{
    BookUpdate, BybitTradeUpdate, CoinbaseTradeUpdate, FeedBookLevel, LighterTradeUpdate,
    MultiLevelBookUpdate, OkxTradeUpdate, PublicTradeUpdate, TradeUpdate,
};
use serde::Deserialize;
use std::path::{Path, PathBuf};

use super::{ArchivedSide, collect_packets};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

/// Where a venue's event stream differs: the side its trades carry, and what
/// its archived trade type means. Records are read by field name, so each
/// venue's own fields need no layout here.
pub(super) struct LevelArchive {
    pub trade_side: ArchivedTradeSide,
    /// The archived `tradeType` of a trade that printed on the order book,
    /// for a venue whose trade type says whether one did. `None` where it
    /// does not: Lighter archives a `tradeType` of its own, and reading it
    /// as this one would drop its trades.
    pub book_trade_type: Option<&'static str>,
    /// Whether replay starts from the newest archived snapshot at or before
    /// the start. Only for a venue that archives one at least every minute;
    /// one that snapshots only on subscribe would read back to it.
    pub seeds_from_snapshot: bool,
}

/// How far before the start a seed snapshot is looked for: one segment,
/// which a snapshot every minute always reaches. An older one, from before a
/// gap in the recording, would replay the gap as if nothing had happened.
const SEED_LOOKBACK_NS: i64 = 15 * 60 * 1_000_000_000;

/// Load packets for a single-category venue whose segments live under
/// `<market_data_root>/<venue_dir>/events/<market_dir>/`.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_venue_events_packets(
    archive: &LevelArchive,
    market_data_root: &Path,
    venue_dir: &str,
    venue_label: &str,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    let events = market_data_root.join(venue_dir).join("events");
    let dir = market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
        anyhow!(
            "no {venue_label} market recorded under {} for instrument {instrument}",
            events.display()
        )
    })?;
    load_level_packets(
        archive,
        &events.join(dir),
        instrument,
        start_ns,
        end_ns,
        require_end_coverage,
        continuation,
        #[cfg(feature = "profiling")]
        profile,
    )
}

/// Bitget retains per-depth state across chunks. Other level sources only cache segments.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_level_packets(
    archive: &LevelArchive,
    partition_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    load_level_packets_with_segment_transform(
        archive,
        partition_root,
        instrument,
        start_ns,
        end_ns,
        require_end_coverage,
        continuation,
        |_, _| Ok(()),
        #[cfg(feature = "profiling")]
        profile,
    )
}

/// Same as [`load_level_packets`], but invokes `transform_segment(path, slice)`
/// on the newly decoded [`LevelEvent`] slice from each segment before packet
/// assembly (used by Kalshi to apply per-segment `contract_size` scaling).
#[allow(clippy::too_many_arguments)]
pub(super) fn load_level_packets_with_segment_transform<F>(
    archive: &LevelArchive,
    partition_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    mut transform_segment: F,
    #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>>
where
    F: FnMut(&Path, &mut [LevelEvent]) -> Result<()>,
{
    let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
    let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
    #[cfg(feature = "profiling")]
    let avro_start = replay_profile_start(profile.as_deref());
    // A continuing replay's book already holds everything before this window.
    let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
    let mut transient = Segments::transient();
    let mut transient_book = crate::bitget::book::Book::default();
    let (book, segments) = match continuation {
        Some(state) if SourceExchange::from_instrument(instrument) == SourceExchange::Bitget => {
            state.book_and_segments::<crate::bitget::book::Book>()
        }
        Some(state) => (&mut transient_book, state.segments()),
        None => (&mut transient_book, &mut transient),
    };
    let start_ns = if archive.seeds_from_snapshot && !continuing {
        let seed = if SourceExchange::from_instrument(instrument) == SourceExchange::Phoenix {
            match super::phoenix::opening_asset(partition_root, start_ns, end_ns)? {
                Some(asset) => newest_snapshot_ns(partition_root, segments, start_ns, Some(asset))?,
                None => None,
            }
        } else {
            newest_snapshot_ns(partition_root, segments, start_ns, None)?
        };
        seed.unwrap_or(start_ns)
    } else {
        start_ns
    };
    let paths = discover_avro_files(partition_root, start_ns, end_ns)?;
    if require_end_coverage {
        ensure_covers_end(partition_root, &paths, end_ns, instrument)?;
    }
    segments.retain(&paths);
    let mut events = Vec::new();
    for path in &paths {
        let rows = segments.rows_with(
            path,
            super::level_avro_fast::LevelArchivePlan::compile,
            super::level_avro_fast::LevelArchivePlan::decode,
        )?;
        let before = events.len();
        read_events(archive, rows, start_ns, end_ns, &mut events, book)?;
        if events.len() > before {
            transform_segment(path, &mut events[before..])?;
        }
    }
    #[cfg(feature = "profiling")]
    record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

    order_trade_batches(instrument, &mut events);
    collect_packets(
        events,
        |event| event.timestamp_ns,
        end_ns,
        |event| event.into_updates(instrument.clone()),
        #[cfg(feature = "profiling")]
        profile.as_deref_mut(),
    )
}

/// Check that `paths`, the segments of a replay ending at `end_ns`, reach it.
///
/// A market that matures sends nothing more, so its recorder opens no segment
/// after that. Its archive is then whole once it reaches the maturity, which
/// can be before the window `paths` were found for.
fn ensure_covers_end(
    partition_root: &Path,
    paths: &[PathBuf],
    end_ns: i64,
    instrument: &InstrumentId,
) -> Result<()> {
    let maturity_ns = monte_feed::maturity_ns(instrument).and_then(|at| i64::try_from(at).ok());
    match maturity_ns.filter(|&at| at < end_ns) {
        Some(at) => {
            let paths = discover_avro_files(partition_root, at - 1, at)?;
            ensure_partition_covers_end(partition_root, &paths, at, instrument.as_str())
        }
        None => ensure_partition_covers_end(partition_root, paths, end_ns, instrument.as_str()),
    }
}

#[cfg(test)]
pub(super) fn replay_archive_file(
    archive: &LevelArchive,
    path: &Path,
    instrument: &InstrumentId,
) -> Result<Vec<MarketDataUpdate>> {
    let mut segments = Segments::transient();
    let mut events = Vec::new();
    read_events(
        archive,
        segments.rows(path)?,
        0,
        i64::MAX,
        &mut events,
        &mut Default::default(),
    )?;
    order_trade_batches(instrument, &mut events);
    let mut updates = Vec::new();
    for event in events {
        updates.extend(event.into_updates(instrument.clone())?);
    }
    Ok(updates)
}

/// The receive time of the newest archived snapshot at or before `start_ns`,
/// within [`SEED_LOOKBACK_NS`] of it.
fn newest_snapshot_ns(
    partition_root: &Path,
    segments: &mut Segments,
    start_ns: i64,
    phoenix_asset: Option<u32>,
) -> Result<Option<i64>> {
    let earliest_ns = start_ns.saturating_sub(SEED_LOOKBACK_NS);
    // Read back from the newest segment and stop at the first that holds a
    // snapshot. Segments of one partition do not overlap in time and come
    // sorted, so no earlier one can hold a newer snapshot. The lookback spans
    // a segment boundary, but a recorder writing an image every minute leaves
    // one in the segment the start is in, so the segment before it is reached
    // only when the start lands in the moment before that image or the
    // recorder was out of sync across the boundary. Reading it regardless
    // decoded a whole segment that `Segments::retain` then dropped.
    for path in discover_avro_files(partition_root, earliest_ns, start_ns.saturating_add(1))?
        .iter()
        .rev()
    {
        if let Some(asset) = phoenix_asset
            && super::phoenix::definition(path)?.asset_id != asset
        {
            continue;
        }
        let newest = segments
            .rows_with::<ArchivedRecord, _>(
                path,
                super::level_avro_fast::LevelArchivePlan::compile,
                super::level_avro_fast::LevelArchivePlan::decode,
            )?
            .iter()
            .filter(|record| {
                matches!(record.payload, ArchivedPayload::Snapshot { .. })
                    // A shallow feed snapshot cannot seed the other depths.
                    && record.book_mode.is_none_or(crate::bitget::book::Mode::seeds)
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

#[derive(Clone, Debug)]
pub(crate) struct LevelEvent {
    pub(crate) timestamp_ns: i64,
    /// See [`super::venue_time`].
    pub(crate) venue_timestamp_ns: Option<i64>,
    /// Venue-supplied monotonic sequence (e.g. ATLAS `updateId` on books and
    /// `core:<seq>:<idx>` on trades), propagated onto `MarketUpdateHeader`.
    pub(crate) source_sequence: Option<u64>,
    pub(crate) kind: LevelEventKind,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct LevelTradeExtra {
    gum: Option<Box<GumFill>>,
    bulk: Option<Box<BulkFill>>,
    batch_start: bool,
    trade_id: Option<TradeText>,
    trade_type: Option<ArchivedTradeType>,
    pub(crate) taker_order_id: Option<u128>,
    pub(crate) maker_order_id: Option<u128>,
    pub(crate) block_trade: Option<bool>,
    pub(crate) rpi: Option<bool>,
    pub(crate) count: Option<u32>,
    pub(crate) tx_hash: Option<[u8; 40]>,
    pub(crate) is_maker_ask: Option<bool>,
    pub(crate) ask_account_id: Option<u64>,
    pub(crate) bid_account_id: Option<u64>,
    pub(crate) ask_order_id: Option<u64>,
    pub(crate) bid_order_id: Option<u64>,
}

#[derive(Clone, Debug)]
struct GumFill {
    trade_id: String,
    buyer: String,
    seller: String,
}

#[derive(Clone, Debug)]
struct BulkFill {
    maker: String,
    taker: String,
    maker_fee: f64,
    taker_fee: f64,
    reason_code: i64,
}

impl LevelTradeExtra {
    pub(crate) fn gum(trade_id: &str, buyer: &str, seller: &str) -> Self {
        Self {
            gum: Some(Box::new(GumFill {
                trade_id: trade_id.into(),
                buyer: buyer.into(),
                seller: seller.into(),
            })),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum LevelEventKind {
    Snapshot {
        snapshot_kind: i64,
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        /// The aggressor side.
        side: Side,
        price: f64,
        size: f64,
        /// Whether the venue's archived trade type says the trade printed on
        /// the order book. True for an archive that carries no trade type.
        book_trade: bool,
        extra: LevelTradeExtra,
    },
}

impl LevelEvent {
    /// Convert raw wire contract prices (`$/contract`) and contract quantities
    /// into base-unit prices (`$/base = wire_price / contract_size`) and
    /// base-unit quantities (`base_qty = wire_qty * contract_size`).
    pub(crate) fn scale_by_contract_size(&mut self, contract_size: f64) {
        if (contract_size - 1.0).abs() <= 1e-12 {
            return;
        }
        match &mut self.kind {
            LevelEventKind::Snapshot { bids, asks, .. } => {
                for lvl in bids.iter_mut().chain(asks.iter_mut()) {
                    lvl.price /= contract_size;
                    lvl.size *= contract_size;
                }
            }
            LevelEventKind::L2Update { changes } => {
                for ch in changes.iter_mut() {
                    ch.price /= contract_size;
                    ch.size *= contract_size;
                }
            }
            LevelEventKind::Trade { price, size, .. } => {
                *price /= contract_size;
                *size *= contract_size;
            }
        }
    }

    /// The updates a live consumer builds from the same event's live stream
    /// envelope (`LevelPayload::live_updates`).
    pub(crate) fn into_updates(self, instrument: InstrumentId) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(self.timestamp_ns).context("market-data timestamp is negative")?;
        let venue_timestamp_ns = self.venue_timestamp_ns;
        let source_sequence = self.source_sequence;
        let mut updates = self.updates(timestamp, instrument)?;
        super::mark_venue_time(&mut updates, venue_timestamp_ns);
        if let Some(source_sequence) = source_sequence
            && updates.first().is_some_and(|u| {
                let source = &u.header.source_exchange;
                source.trades_lead_the_book_by_sequence()
                    || *source == SourceExchange::KrakenFutures
            })
        {
            for update in &mut updates {
                update.header.source_sequence = Some(source_sequence);
            }
        }
        Ok(updates)
    }

    fn updates(
        self,
        timestamp: Timestamp,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        match self.kind {
            LevelEventKind::Snapshot {
                bids,
                asks,
                snapshot_kind,
            } => {
                let book =
                    BookSnapshot::new(timestamp, instrument, feed_levels(bids), feed_levels(asks));
                let update = if SourceExchange::from_instrument(&book.instrument)
                    == SourceExchange::Kalshi
                {
                    // Older gap markers have a subscription sequence and no
                    // venue time. Leave ambiguous empty rows invalidated.
                    let kind = match snapshot_kind {
                        0 if self.venue_timestamp_ns.is_some() => crate::kalshi::VENUE_SNAPSHOT,
                        0 if self.source_sequence.is_none()
                            && !(book.bids.is_empty() && book.asks.is_empty()) =>
                        {
                            crate::kalshi::MINUTE_SNAPSHOT
                        }
                        other => other,
                    };
                    crate::kalshi::snapshot_update(book, kind)
                } else {
                    MarketDataUpdate::book_snapshot(book)
                };
                Ok(vec![update])
            }
            LevelEventKind::L2Update { changes } => {
                if changes.is_empty() {
                    return Ok(Vec::new());
                }
                let updates = changes
                    .into_iter()
                    .map(|change| {
                        BookUpdate::new(timestamp, change.side, change.price, 0.0, change.size)
                    })
                    .collect::<Vec<_>>();
                Ok(vec![MarketDataUpdate::multi_level_book_update(
                    instrument,
                    MultiLevelBookUpdate::new(timestamp, updates),
                )])
            }
            LevelEventKind::Trade {
                price,
                size,
                book_trade,
                ..
            } if !is_print(price, size) || !book_trade => Ok(Vec::new()),
            LevelEventKind::Trade {
                side,
                price,
                size,
                extra,
                ..
            } => {
                let trade_update = TradeUpdate::new(timestamp, side, price, size);
                let public_trade = match SourceExchange::from_instrument(&instrument) {
                    SourceExchange::Coinbase => PublicTradeUpdate::Coinbase(CoinbaseTradeUpdate {
                        trade_update,
                        taker_order_id: extra.taker_order_id,
                        maker_order_id: extra.maker_order_id,
                    }),
                    SourceExchange::Bybit => PublicTradeUpdate::Bybit(BybitTradeUpdate {
                        trade_update,
                        block_trade: extra.block_trade,
                        rpi: extra.rpi,
                    }),
                    SourceExchange::Kalshi if extra.block_trade == Some(true) => {
                        PublicTradeUpdate::KalshiBlock(trade_update)
                    }
                    SourceExchange::Bitget | SourceExchange::Kucoin if extra.rpi == Some(true) => {
                        PublicTradeUpdate::Rpi(trade_update)
                    }
                    SourceExchange::Okx => PublicTradeUpdate::Okx(OkxTradeUpdate {
                        trade_update,
                        count: extra.count,
                        rpi: extra.rpi,
                    }),
                    SourceExchange::Gum => {
                        let fill = extra.gum.context("missing Gum fill metadata")?;
                        PublicTradeUpdate::Gum(monte_feed::GumTradeUpdate {
                            trade_update,
                            trade_id: fill.trade_id,
                            buyer: fill.buyer,
                            seller: fill.seller,
                        })
                    }
                    SourceExchange::Bulk => {
                        let fill = extra.bulk.context("missing BULK fill metadata")?;
                        PublicTradeUpdate::Bulk(monte_feed::BulkTradeUpdate {
                            trade_update,
                            maker: fill.maker,
                            taker: fill.taker,
                            maker_fee: fill.maker_fee,
                            taker_fee: fill.taker_fee,
                            reason_code: fill.reason_code,
                        })
                    }
                    SourceExchange::Lighter => PublicTradeUpdate::Lighter(LighterTradeUpdate {
                        trade_id: self.source_sequence,
                        trade_type: extra.trade_type.map(ArchivedTradeType::into_string),
                        trade_update,
                        tx_hash: extra.tx_hash,
                        is_maker_ask: extra.is_maker_ask,
                        ask_account_id: extra.ask_account_id,
                        bid_account_id: extra.bid_account_id,
                        ask_order_id: extra.ask_order_id,
                        bid_order_id: extra.bid_order_id,
                    }),
                    _ => PublicTradeUpdate::TradeUpdate(trade_update),
                };
                Ok(vec![MarketDataUpdate::public_trade_update(
                    instrument,
                    public_trade,
                )])
            }
        }
    }
}

fn feed_levels(levels: Vec<Level>) -> Vec<FeedBookLevel> {
    levels
        .into_iter()
        .map(|level| FeedBookLevel::aggregate(level.price, level.size))
        .collect()
}

/// An archived record, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ArchivedRecord {
    #[serde(default)]
    pub(super) snapshot_kind: i64,
    pub(super) received_timestamp_ns: i64,
    /// The venue's time for the event; see [`super::venue_time`].
    pub(super) timestamp_ns: i64,
    #[serde(default)]
    pub(super) source_sequence: Option<i64>,
    #[serde(default)]
    pub(super) book_mode: Option<crate::bitget::book::Mode>,
    #[serde(default, deserialize_with = "crate::bitget::book::channel")]
    pub(super) source_channel: Option<crate::bitget::book::BookChannel>,
    #[serde(default)]
    pub(super) previous_final_update_id: Option<i64>,
    pub(super) payload: ArchivedPayload,
}

/// The payload union, read by branch index: snapshot, level changes, trade.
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
        #[serde(rename = "tradeId", default)]
        trade_id: Option<TradeText>,
        #[serde(skip)]
        trade_id_core_seq: Option<u64>,
        #[serde(default)]
        buyer: Option<Box<str>>,
        #[serde(default)]
        seller: Option<Box<str>>,
        #[serde(default)]
        maker: Option<Box<str>>,
        #[serde(default)]
        taker: Option<Box<str>>,
        #[serde(rename = "makerFee", default)]
        maker_fee: Option<f64>,
        #[serde(rename = "takerFee", default)]
        taker_fee: Option<f64>,
        #[serde(rename = "reasonCode", default)]
        reason_code: Option<i64>,
        #[serde(rename = "batchStart", default)]
        batch_start: bool,
        /// The venue's own trade type, which only
        /// [`LevelArchive::book_trade_type`] gives a meaning.
        #[serde(rename = "tradeType", default)]
        trade_type: Option<ArchivedTradeType>,
        #[serde(rename = "takerOrderId", default)]
        taker_order_id: Option<ArchivedUuidU128>,
        #[serde(rename = "makerOrderId", default)]
        maker_order_id: Option<ArchivedUuidU128>,
        #[serde(rename = "blockTrade", alias = "isBlockTrade", default)]
        block_trade: Option<bool>,
        #[serde(default)]
        rpi: Option<bool>,
        #[serde(default)]
        count: Option<i64>,
        #[serde(rename = "txHash", default)]
        tx_hash: Option<ArchivedHex40>,
        #[serde(rename = "isMakerAsk", default)]
        is_maker_ask: Option<bool>,
        #[serde(rename = "askAccountId", default)]
        ask_account_id: Option<i64>,
        #[serde(rename = "bidAccountId", default)]
        bid_account_id: Option<i64>,
        #[serde(rename = "askOrderId", default)]
        ask_order_id: Option<i64>,
        #[serde(rename = "bidOrderId", default)]
        bid_order_id: Option<i64>,
    },
}

/// An archived UUID string (e.g. Coinbase order ID), parsed inline without
/// allocating a `String`.
#[derive(Clone, Copy)]
pub(super) struct ArchivedUuidU128(pub(super) Option<u128>);

impl ArchivedUuidU128 {
    #[inline]
    pub(super) fn from_str_inline(value: &str) -> Self {
        Self(super::parse_uuid_u128(value))
    }
}

impl<'de> Deserialize<'de> for ArchivedUuidU128 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UuidVisitor;
        impl serde::de::Visitor<'_> for UuidVisitor {
            type Value = ArchivedUuidU128;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an archived UUID string")
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(ArchivedUuidU128::from_str_inline(value))
            }
        }
        deserializer.deserialize_str(UuidVisitor)
    }
}

/// An archived 40-byte hex string (e.g. Lighter `txHash`), parsed inline
/// without allocating a `String`.
#[derive(Clone, Copy)]
pub(super) struct ArchivedHex40(pub(super) Option<[u8; 40]>);

impl ArchivedHex40 {
    #[inline]
    pub(super) fn from_str_inline(value: &str) -> Self {
        Self(super::parse_hex_bytes::<40>(value))
    }
}

impl<'de> Deserialize<'de> for ArchivedHex40 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Hex40Visitor;
        impl serde::de::Visitor<'_> for Hex40Visitor {
            type Value = ArchivedHex40;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an archived 40-byte hex string")
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(ArchivedHex40::from_str_inline(value))
            }
        }
        deserializer.deserialize_str(Hex40Visitor)
    }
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

fn order_trade_batches(instrument: &InstrumentId, events: &mut [LevelEvent]) {
    let source = SourceExchange::from_instrument(instrument);
    if source != SourceExchange::Lighter && !crate::trade_order::uses_raw_batches(&source) {
        return;
    }
    for batch in events.chunk_by_mut(|a, b| {
        a.timestamp_ns == b.timestamp_ns
            && matches!(a.kind, LevelEventKind::Trade { .. })
            && matches!(&b.kind, LevelEventKind::Trade { extra, .. } if !extra.batch_start)
    }) {
        let LevelEventKind::Trade { extra, .. } = &batch[0].kind else {
            continue;
        };
        if source == SourceExchange::Lighter {
            // Older Lighter recordings were already newest first.
            crate::level_events::order_lighter_trades(batch, |event| event.source_sequence);
        } else if extra.batch_start {
            crate::trade_order::order_batch(&source, batch, |event| {
                let LevelEventKind::Trade { extra, .. } = &event.kind else {
                    unreachable!("trade batch");
                };
                (
                    event.venue_timestamp_ns.unwrap_or(event.timestamp_ns),
                    extra.trade_id.as_ref(),
                )
            });
        }
    }
}

fn read_events(
    archive: &LevelArchive,
    records: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<LevelEvent>,
    book: &mut crate::bitget::book::Book,
) -> Result<()> {
    for record in records {
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = record.received_timestamp_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        let source_sequence = record
            .source_sequence
            .and_then(|seq| u64::try_from(seq).ok())
            .or_else(|| match &record.payload {
                ArchivedPayload::Trade {
                    trade_id_core_seq,
                    trade_id,
                    ..
                } => trade_id_core_seq.or_else(|| {
                    trade_id
                        .as_ref()
                        .map(TradeText::as_str)
                        .and_then(crate::atlas::parse_trade_core_seq)
                }),
                _ => None,
            });
        let mut kind = event_kind(archive, &record.payload);
        if let Some(mode) = record.book_mode {
            let Some(merged) = book.apply(
                mode,
                record.source_channel,
                record.source_sequence,
                record.previous_final_update_id,
                kind,
            )?
            else {
                continue;
            };
            kind = merged;
        }
        if let LevelEventKind::Snapshot { snapshot_kind, .. } = &mut kind {
            *snapshot_kind = record.snapshot_kind;
        }
        events.push(LevelEvent {
            timestamp_ns,
            venue_timestamp_ns: super::venue_time(record.timestamp_ns, timestamp_ns),
            source_sequence,
            kind,
        });
    }
    Ok(())
}

fn event_kind(archive: &LevelArchive, payload: &ArchivedPayload) -> LevelEventKind {
    match payload {
        ArchivedPayload::Snapshot { bids, asks } => LevelEventKind::Snapshot {
            snapshot_kind: 0,
            bids: levels(bids),
            asks: levels(asks),
        },
        ArchivedPayload::L2Update { changes } => LevelEventKind::L2Update {
            changes: changes
                .iter()
                .map(|change| LevelChange {
                    side: change.side.into(),
                    price: change.price,
                    size: change.size,
                })
                .collect(),
        },
        ArchivedPayload::Trade {
            side,
            price,
            size,
            trade_id_core_seq: _,
            trade_id,
            buyer,
            seller,
            maker,
            taker,
            maker_fee,
            taker_fee,
            reason_code,
            batch_start,
            trade_type,
            taker_order_id,
            maker_order_id,
            block_trade,
            rpi,
            count,
            tx_hash,
            is_maker_ask,
            ask_account_id,
            bid_account_id,
            ask_order_id,
            bid_order_id,
        } => LevelEventKind::Trade {
            side: archive.trade_side.aggressor_side((*side).into()),
            price: *price,
            size: *size,
            book_trade: match archive.book_trade_type {
                Some(expected) => trade_type
                    .as_ref()
                    .is_none_or(|kind| kind.matches(expected)),
                None => true,
            },
            extra: LevelTradeExtra {
                gum: match (trade_id, buyer, seller) {
                    (Some(id), Some(buyer), Some(seller)) => Some(Box::new(GumFill {
                        trade_id: id.as_str().to_owned(),
                        buyer: buyer.to_string(),
                        seller: seller.to_string(),
                    })),
                    _ => None,
                },
                bulk: match (maker, taker, maker_fee, taker_fee, reason_code) {
                    (
                        Some(maker),
                        Some(taker),
                        Some(maker_fee),
                        Some(taker_fee),
                        Some(reason_code),
                    ) => Some(Box::new(BulkFill {
                        maker: maker.to_string(),
                        taker: taker.to_string(),
                        maker_fee: *maker_fee,
                        taker_fee: *taker_fee,
                        reason_code: *reason_code,
                    })),
                    _ => None,
                },
                batch_start: *batch_start,
                trade_id: if buyer.is_none() {
                    trade_id.clone()
                } else {
                    None
                },
                trade_type: trade_type.clone(),
                taker_order_id: taker_order_id.and_then(|v| v.0),
                maker_order_id: maker_order_id.and_then(|v| v.0),
                block_trade: *block_trade,
                rpi: *rpi,
                count: count.and_then(|c| u32::try_from(c).ok()),
                tx_hash: tx_hash.and_then(|v| v.0),
                is_maker_ask: *is_maker_ask,
                ask_account_id: ask_account_id.and_then(|v| u64::try_from(v).ok()),
                bid_account_id: bid_account_id.and_then(|v| u64::try_from(v).ok()),
                ask_order_id: ask_order_id.and_then(|v| u64::try_from(v).ok()),
                bid_order_id: bid_order_id.and_then(|v| u64::try_from(v).ok()),
            },
        },
    }
}

fn levels(levels: &[ArchivedLevel]) -> Vec<Level> {
    levels
        .iter()
        .map(|level| Level {
            price: level.price,
            size: level.size,
        })
        .collect()
}

#[cfg(test)]
#[path = "level_archive_tests.rs"]
mod tests;
