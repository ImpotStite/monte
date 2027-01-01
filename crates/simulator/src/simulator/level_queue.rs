//! Queue position on a venue that sends aggregate levels rather than orders.
//!
//! Such a venue never says which order left a level, so an order of ours
//! keeps an estimate of the real quantity ahead of it instead of a place
//! behind a named order. See
//! `docs/concepts/simulator-fill-model/level-venues.md`.

mod reconciliation;

use super::{CrossedRealLiquidity, LevelKey};
use crate::{
    LevelQueueModel,
    util::{QTY_EPSILON, side_rank},
};
use monte_core::{Side, Timestamp};
use monte_engine::{BookSnapshot, SourceExchange};
use monte_feed::{BookUpdate, CrossingEvidence, FeedBookLevel, evidence_crosses_itself};
use reconciliation::{Matched, Pending, QueueDrops, ShownDrops, Traded};
use std::{
    collections::BTreeMap,
    ops::Bound,
    sync::{Arc, LazyLock},
};

/// How the simulator places an order of ours in a level's queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QueueModel {
    /// Behind the venue's last named order at the price.
    OrderByOrder,
    /// Behind the level's quantity, which shrinks by trades and by a share of
    /// each cancel.
    Levels(LevelFeed),
    /// Concentrated-liquidity AMM pool (Uniswap v3 / v4): IOC swaps walk the
    /// pre-fee tick levels, and resting range orders fill on crossing
    /// with no FIFO queue ahead of them.
    Clmm,
    /// Pendle V2 AMM pool: drawn PT/YT books already include the time-varying
    /// swap fee in each marginal telescoping level price. IOC swaps walk the
    /// level book directly, consumed liquidity persists across pure time-decay
    /// and `pyIndex` redraws, the book invalidates at maturity, and passive
    /// resting orders are rejected because the AMM holds no resting limit orders.
    PendleAmm(super::pendle_amm::PendleAmmModel),
    /// Pendle Limit Order Book (`PENDLELOB`): resting limit orders live at
    /// fixed implied APY rather than fixed PT/YT price, so `LevelBook` keys
    /// levels, trades, and resting queues by canonical APY bucket while
    /// executing fills at real `accountingAsset` prices.
    PendleLob(super::pendle_lob::PendleLobModel),
}

impl QueueModel {
    /// The model for a venue's instrument, or `None` where neither fits. For trade
    /// ordering measurements and provisional assumptions see
    /// `docs/concepts/simulator-fill-model/level-venue-measurements.md`.
    pub(super) fn for_instrument(instrument: &monte_core::InstrumentId) -> Option<Self> {
        let source = SourceExchange::from_instrument(instrument);
        let levels = |images, book_lead_ns| {
            Some(Self::Levels(LevelFeed {
                images,
                is_kalshi: source == SourceExchange::Kalshi,
                book_lead_ns,
                drop_merge_ns: book_lead_ns,
                matching: match source {
                    SourceExchange::Atlas => Matching::Sequence,
                    SourceExchange::Upbit => Matching::SnapshotInterval,
                    SourceExchange::Hyperliquid if book_lead_ns > 0 => Matching::Exact,
                    // A trade and the update it causes share an engine time.
                    SourceExchange::Arcus => Matching::Exact,
                    SourceExchange::Bullet => Matching::NetChanges,
                    _ => Matching::ReceiveTime,
                },
                is_kraken_futures: false,
                crossing_spares_canceling: false,
            }))
        };
        match source {
            SourceExchange::AftermathPerps
            | SourceExchange::Kuru
            | SourceExchange::Kuru2
            | SourceExchange::Crystal => Some(Self::OrderByOrder),
            // Based and Travix fixtures have no trades to measure a lead.
            // Based offers both partial images and diffs like Binance.
            SourceExchange::Based => levels(true, 0),
            SourceExchange::Travix => levels(false, 0),
            // Windows fitted to matching level drops in December 2026.
            // See level-venue-measurements.md for the cancellation tradeoff.
            SourceExchange::Upbit => levels(true, 60 * NS_PER_MS),
            SourceExchange::Atlas => levels(false, 15 * NS_PER_MS),
            // KuCoin futures drops led matching prints by up to 5.4 ms.
            SourceExchange::Kucoin if monte_core::is_perp_instrument(instrument.as_str()) => {
                levels(false, 10 * NS_PER_MS)
            }
            // Binance recordings from its 20-level partial stream are images;
            // its diff-depth recordings send changes, and `apply_changes`
            // reads the feed as one once the first arrives.
            SourceExchange::Binance => levels(true, BBO_BOOK_LEAD_NS),
            SourceExchange::HelloTrade => levels(true, 0),
            // Measured 2026-12-22 on live wss://perp-api.phoenix.trade/v1/ws across
            // 5 markets (SOL, BTC, ZEC, NEAR, MSTR; 218,861 l2Book images, 8,690 trades):
            // 8,690/8,690 trades arrived before the first l2Book at or after their Solana
            // slot (3,960/3,960 exact-drop matches trades-first, 0 book-first, median
            // 378-428 ms lead). Backfill `history/v1/` also emits end-of-slot images after
            // that slot's fills. See level-venue-measurements.md.
            SourceExchange::Phoenix => levels(true, 0),
            // Measured 2026-12-12 on live wss://mds.qfex.com: `level2` sends a
            // 20-level full book image every 500 ms while `trade` prints in
            // real time (167-497 ms before the next L2 image that reflects it),
            // so `images: true` and `book_lead_ns: 0`.
            SourceExchange::Ondo | SourceExchange::Qfex => levels(true, 0),
            SourceExchange::Hyperliquid => {
                if instrument.as_str().starts_with("HYPERLIQUID.OUTCOME.") {
                    // HIP-4 outcomes record l2 (~540 ms images) + per-block
                    // trades without `bbo`, so trades are not led by a per-block
                    // book update.
                    levels(true, 0)
                } else {
                    levels(true, HYPERLIQUID_BOOK_LEAD_NS)
                }
            }
            // Measured 2026-12-11 on live BTC-USD (7-min recording, 9 seeded trades):
            // 7/9 trades arrived 5.6-13.2 ms before the 10 ms BBO update, while 2/9
            // arrived 0.7-3.2 ms after the BBO update that already reflected them.
            SourceExchange::Extended => levels(false, 5_000_000),
            // Event and Perp publish incremental depth and separate trades.
            // Provisionally allow a short book lead in either feed until
            // live recordings establish the distribution.
            SourceExchange::Kalshi => levels(false, 5 * NS_PER_MS),
            SourceExchange::Coinbase => levels(false, COINBASE_BOOK_LEAD_NS),
            // PF_XBTUSD, 2026-12-20. Two prints in one delayed batch
            // followed their exact same-venue-time reductions by 52.314 ms.
            SourceExchange::KrakenFutures => Some(Self::Levels(LevelFeed {
                images: false,
                is_kalshi: false,
                book_lead_ns: 53 * NS_PER_MS,
                // Only group by receive time when venue time is absent.
                drop_merge_ns: 6 * NS_PER_MS,
                matching: Matching::Exact,
                is_kraken_futures: true,
                crossing_spares_canceling: false,
            })),
            // EdgeX BTCUSDC incremental depth, 2026-12-21. See level-venue-measurements.
            SourceExchange::EdgeX => levels(false, 0),
            SourceExchange::Gate => levels(false, GATE_BOOK_LEAD_NS),
            // Measured 2026-12-11 (123 & 376 trades): book leads 90–95% of trades (p50 21.6 ms, p90 39.5 ms).
            SourceExchange::Polymarket => levels(false, 50_000_000),
            SourceExchange::Bitget => levels(false, BBO_BOOK_LEAD_NS),
            SourceExchange::Bybit
            | SourceExchange::Cdc
            | SourceExchange::Kucoin
            | SourceExchange::Kraken
            | SourceExchange::Okx => levels(false, 0),
            // `ticker` shows most trades first, by up to 13.7 ms on 2026-12-26.
            SourceExchange::Lighter => Some(Self::Levels(LevelFeed {
                images: false,
                is_kalshi: false,
                book_lead_ns: 15 * NS_PER_MS,
                drop_merge_ns: 15 * NS_PER_MS,
                matching: Matching::ReceiveTime,
                is_kraken_futures: false,
                crossing_spares_canceling: true,
            })),
            SourceExchange::Univ3 | SourceExchange::Univ4 => Some(Self::Clmm),
            SourceExchange::Pendle => {
                super::pendle_amm::PendleAmmModel::from_instrument(instrument).map(Self::PendleAmm)
            }
            SourceExchange::PendleLob => super::pendle_lob::PendleLobModel::from_instrument(
                instrument,
                LevelFeed {
                    images: true,
                    is_kalshi: false,
                    book_lead_ns: PENDLE_LOB_BOOK_LEAD_NS,
                    drop_merge_ns: PENDLE_LOB_BOOK_LEAD_NS,
                    matching: Matching::ReceiveTime,
                    is_kraken_futures: false,
                    crossing_spares_canceling: false,
                },
            )
            .map(Self::PendleLob),
            // Measured 2026-12-28 on live wss://api.arcus.xyz/v1/ws: the book
            // arrives first for 563 of 786 trades, by up to 20.5 ms. See
            // level-venue-measurements.md.
            SourceExchange::Arcus => levels(false, ARCUS_BOOK_LEAD_NS),
            // Aggregate trades may already be reflected in Aster depth.
            SourceExchange::Aster => None,
            // Measured 2026-12-26 on live wss://tradingapi.bullet.xyz/ws:
            // 98.4% (1,314/1,336, 5 markets) and 98.7% (863/874, 3 markets) of
            // exact-drop matches arrived trade-first (median 49-54 ms before the
            // 100 ms conflated @depth100 update), and 0 ms minimizes mismatches.
            // See level-venue-measurements.md.
            SourceExchange::Bullet => levels(false, 0),
            // BULK is market data only: its ~25 ms taker delay and rebates are not modelled.
            SourceExchange::Bulk => None,
            // Gum's image leads the print it shows by a few milliseconds. The
            // lead needs a longer recording before a queue model relies on it.
            SourceExchange::Gum => None,
            // Slipstream has dynamic fees, while Clmm assumes a static rate.
            SourceExchange::Slipstream
            | SourceExchange::DatabentoMbo(_)
            | SourceExchange::Other(_) => None,
        }
    }
}

/// Hyperliquid sends a block's book image about a tenth of a millisecond
/// before that block's trades, so 5 ms covers the lead with room to spare.
const HYPERLIQUID_BOOK_LEAD_NS: Timestamp = 5 * NS_PER_MS;
/// Arcus sends each event's trades and book change on separate channels, either
/// one first. The book led by up to 20.5 ms (99 in 100 by under 11.3 ms) on
/// 2026-12-28. They pair by engine time, so a wide window costs little.
const ARCUS_BOOK_LEAD_NS: Timestamp = 50 * NS_PER_MS;
/// Binance's `@bookTicker` and Bitget's `books1` show many trades first, 99 in
/// 100 of them by under 7.5 ms on 2026-12-26.
const BBO_BOOK_LEAD_NS: Timestamp = 10 * NS_PER_MS;
/// Coinbase's book shows most trades before the trade arrives: by 14 ms at the
/// median, and under 90 ms for 99 in 100.
const COINBASE_BOOK_LEAD_NS: Timestamp = 100 * NS_PER_MS;
/// Gate's OBU stream stays at ~47 ms delay while its trade stream lags in
/// bursts, so 28-49% of trades arrive after the OBU update that showed them
/// (p95 book lead 120-162 ms across spot and USDT perpetuals). Capped at 200 ms
/// rather than the 380-645 ms perp trade-lag tail so a 20 ms book does not
/// misclassify genuine cancels as shown trades.
const GATE_BOOK_LEAD_NS: Timestamp = 200 * NS_PER_MS;
/// Pendle Limit Order Book publishes Socket.IO book snapshots on a ~4-5 s
/// cadence while on-chain `OrderFilledV2` logs arrive within ~1 s of block
/// inclusion, so trades lead the book snapshots (`0` ns book lead).
const PENDLE_LOB_BOOK_LEAD_NS: Timestamp = 0;
/// How long a trade on a venue that sends level changes stands in for the
/// change that will show it. Changes follow their trades within 150 ms on
/// Bybit, OKX and Lighter, 4 ms on Kraken, and 600 ms on Coinbase. One that never comes was
/// a trade the book had already shown.
const TRADE_SHOWN_WITHIN_NS: Timestamp = 1_000 * NS_PER_MS;
const NS_PER_MS: Timestamp = 1_000_000;

/// Public information linking a trade to a reduction. Receive time still
/// bounds retention, independently of how the venue labels a batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Matching {
    #[default]
    ReceiveTime,
    Exact,
    Sequence,
    SnapshotInterval,
    /// Each book message, a snapshot or a delta, holds every change up to its
    /// venue time. One at or after a trade's venue time includes the trade,
    /// even if it is a delta that leaves out the level for ending where it
    /// began. An earlier one does not, even if it arrives later. A snapshot
    /// without a venue time is the recorder repeating the book it holds, and
    /// so includes no more trades than the last message did.
    NetChanges,
}

impl Matching {
    pub(super) fn batch(self, update: &monte_engine::MarketDataUpdate) -> Option<u64> {
        match self {
            Self::ReceiveTime => None,
            Self::Exact if update.as_book_snapshot().is_some() => None,
            Self::Exact | Self::SnapshotInterval | Self::NetChanges => {
                update.header.venue_timestamp_ns
            }
            Self::Sequence => update.header.source_sequence,
        }
    }
}

/// How a level venue's feed shows its levels.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct LevelFeed {
    /// Each book message is an image of every level the venue shows, rather
    /// than changes to the levels that moved.
    pub(super) images: bool,
    /// How long a level's drop can come before the trades it shows. Zero on
    /// a venue whose trades come before the book message that shows them.
    pub(super) book_lead_ns: Timestamp,
    /// Maximum gap between successive drops to combine at a price.
    /// A delayed trade can still explain the latest batch for book_lead_ns.
    pub(super) drop_merge_ns: Timestamp,
    pub(super) matching: Matching,
    pub(super) is_kraken_futures: bool,
    pub(super) is_kalshi: bool,
    /// Whether a book message showing the other side at or through an order
    /// of ours leaves it unfilled while a cancel or modify of it is in
    /// flight. On Lighter, makers moving their quotes onto ours as the book
    /// slides, with no trade printing, are post-only: a post-only order pays
    /// no speed bump there, where any other waits 300 ms on a Standard
    /// account. We were racing that order, and the venue would have refused
    /// it on meeting ours.
    pub(super) crossing_spares_canceling: bool,
}

impl LevelFeed {
    /// Wire dollars divided by contract size and orders computed from a tick
    /// can differ by a few ulps. Use the same 14 significant decimal digits
    /// for keys and strict trade-through comparisons on both paths.
    pub(super) fn matching_price(self, price: f64) -> f64 {
        if !self.is_kalshi || !(1e-12..1e14).contains(&price) {
            return price;
        }
        let scale = 10_f64.powi(13 - libm::log10(price).floor() as i32);
        (price * scale).round() / scale
    }
}

/// The share of a level's canceled quantity that was ahead of an order of
/// ours with `ahead_share` of the level in front of it: `ahead_share ^
/// exponent`. Above 1 this is below `ahead_share` everywhere, so cancels
/// come more from the back of the queue, where the newest orders are.
pub(super) fn cancel_share_ahead(ahead_share: f64, exponent: f64) -> f64 {
    libm::pow(ahead_share.clamp(0.0, 1.0), exponent)
}

/// The share of an unexplained cancellation attributed ahead of our resting
/// order under `model`.
pub(super) fn cancel_share_ahead_for_model(
    model: LevelQueueModel,
    ahead: f64,
    level_quantity: f64,
) -> f64 {
    match model {
        LevelQueueModel::Power {
            cancel_ahead_exponent,
        } => cancel_share_ahead(ahead / level_quantity, cancel_ahead_exponent),
        LevelQueueModel::RiskAverse | LevelQueueModel::PendleFront => 0.0,
    }
}

/// Where an order of ours stands in its level's queue.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum LevelQueuePosition {
    /// The order rests beyond the deepest level the venue has shown since it
    /// joined, so nothing is known yet about the quantity ahead of it.
    OutOfView,
    InView {
        /// Real quantity ahead of the order.
        ahead: f64,
        /// The level's real quantity as last shown, less the trades at its
        /// price since. The next image's quantity below this is canceled.
        level_quantity: f64,
        /// On a venue whose book can show a trade before the trade arrives,
        /// the drops counted as cancels lately, in case a trade turns out to
        /// explain them.
        drops: QueueDrops,
        /// The latest rises of the level since the order joined: orders
        /// that joined behind it.
        joins_behind: JoinsBehind,
    },
}

/// How many of the latest joins behind an order of ours are remembered.
const REMEMBERED_JOINS: usize = 8;
/// How close a drop must come to a join behind us, as a share of the join,
/// to be taken as that order leaving again. A level's change nets every
/// order that moved since the last message, so a requote can come back a
/// little off its size.
const JOIN_MATCH_SHARE: f64 = 0.01;

/// The sizes of the latest orders to join a level behind an order of ours.
///
/// A market maker requoting between two prices leaves a level and comes back
/// again and again, each time at the back of the queue. Its first exit may
/// have been from ahead of ours, but every later one is from behind, and a
/// drop the size of a join behind us is taken as that order leaving again.
/// Without it, each exit would take a share of the queue ahead of ours, and
/// a few round trips would move ours to the front.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct JoinsBehind {
    sizes: [f64; REMEMBERED_JOINS],
    len: usize,
}

impl JoinsBehind {
    fn push(&mut self, size: f64) {
        if self.len == REMEMBERED_JOINS {
            self.sizes.copy_within(1.., 0);
            self.len -= 1;
        }
        self.sizes[self.len] = size;
        self.len += 1;
    }

    fn remove(&mut self, index: usize) {
        self.sizes.copy_within(index + 1..self.len, index);
        self.len -= 1;
    }

    /// Takes the latest join whose size `canceled` matches, if any.
    fn take_match(&mut self, canceled: f64) -> bool {
        let found = (0..self.len).rev().find(|&index| {
            (self.sizes[index] - canceled).abs() <= self.sizes[index] * JOIN_MATCH_SHARE
        });
        if let Some(index) = found {
            self.remove(index);
        }
        found.is_some()
    }

    /// Forgets the oldest joins until they fit in the quantity `behind`: the
    /// rest left, or were never all behind us.
    fn fit(&mut self, behind: f64) {
        while self.len > 0 && self.sizes[..self.len].iter().sum::<f64>() > behind + QTY_EPSILON {
            self.remove(0);
        }
    }
}

impl LevelQueuePosition {
    /// An order joining the back of a level that shows `quantity`, or one out
    /// of view.
    pub(super) fn joining(quantity: Option<f64>) -> Self {
        match quantity {
            Some(quantity) => Self::in_view(quantity, quantity),
            None => Self::OutOfView,
        }
    }

    /// An order joining a PENDLELOB level that shows `quantity`, on the side of
    /// it that `model` says, or one out of view.
    pub(super) fn joining_pendle(quantity: Option<f64>, model: LevelQueueModel) -> Self {
        match (quantity, model) {
            (Some(quantity), LevelQueueModel::PendleFront) => Self::in_view(0.0, quantity),
            _ => Self::joining(quantity),
        }
    }

    /// The order's level was traded through, so the taker took everything
    /// real on it on the way to the price it printed at.
    pub(super) fn clear_through(&mut self, batch: Option<Timestamp>, cutoff: Option<u64>) {
        if let Self::InView {
            ahead,
            drops,
            level_quantity,
            joins_behind,
        } = self
        {
            *ahead = 0.;
            if let Some(at) = batch {
                drops.clear_through(at, cutoff);
            } else {
                *level_quantity = 0.;
                *joins_behind = JoinsBehind::default();
            }
        } else {
            *self = Self::cleared();
        }
    }

    pub(super) fn cleared() -> Self {
        Self::in_view(0.0, 0.0)
    }

    fn in_view(ahead: f64, level_quantity: f64) -> Self {
        Self::InView {
            ahead,
            level_quantity,
            drops: QueueDrops::default(),
            joins_behind: JoinsBehind::default(),
        }
    }

    /// Reclassify any reduction the book already showed as a trade, then
    /// take the remaining quantity from the front of the current queue.
    /// Returns how much of the print reached this order.
    pub(super) fn on_trade(&mut self, quantity: f64, matched: Option<Matched>) -> f64 {
        let Self::InView {
            ahead,
            level_quantity,
            drops,
            ..
        } = self
        else {
            return 0.0;
        };
        if let Some(group) = matched {
            return drops.on_trade(ahead, quantity, group);
        }
        // A trade arriving before its own book change can still use
        // depth that older, as yet unreported trades would encounter.
        drops.consume_front(*ahead, quantity.min(*ahead));
        let reached = (quantity - *ahead).max(0.0);
        *ahead = (*ahead - quantity).max(0.0);
        *level_quantity = (*level_quantity - quantity).max(0.0);
        reached
    }

    /// The level now shows `quantity`. A drop the trades since did not
    /// explain was canceled. One the size of an order that joined behind us
    /// is that order leaving again, from behind. Otherwise
    /// `cancel_share_ahead_for_model` determines how much of it was ahead of
    /// us, within what the queue allows: no more than was ahead, and at least
    /// what was more than the quantity behind. A rise is orders joining behind
    /// us. Where the book can lead its trades, group nearby drops for
    /// `on_trade`.
    pub(super) fn on_level(
        &mut self,
        quantity: f64,
        model: LevelQueueModel,
        pending: Option<Pending<'_>>,
    ) {
        let Self::InView {
            ahead: current,
            level_quantity: held,
            drops,
            joins_behind,
        } = self
        else {
            *self = Self::joining(Some(quantity));
            return;
        };
        let (ahead, level_quantity) = (*current, *held);
        let canceled = level_quantity - quantity;
        let mut next_ahead = ahead;
        if canceled > QTY_EPSILON {
            if !joins_behind.take_match(canceled) {
                let behind = (level_quantity - ahead).max(0.0);
                let share = cancel_share_ahead_for_model(model, ahead, level_quantity);
                let most = canceled.min(ahead);
                // `canceled - behind` is `ahead - quantity`, which rounding can
                // put a hair above `ahead`.
                let least = (canceled - behind).clamp(0.0, most);
                next_ahead -= (share * canceled).clamp(least, most);
            }
        } else if -canceled > QTY_EPSILON {
            joins_behind.push(-canceled);
        }
        next_ahead = next_ahead.clamp(0.0, quantity);
        joins_behind.fit(quantity - next_ahead);
        if canceled > QTY_EPSILON
            && let Some(group) = pending
        {
            drops.record(group, canceled, ahead, next_ahead, model);
        }
        *current = next_ahead;
        *held = quantity;
    }

    pub(crate) fn ahead(&self) -> Option<f64> {
        match self {
            Self::OutOfView => None,
            Self::InView { ahead, .. } => Some(*ahead),
        }
    }
}

/// Whether one side of a book was ever lost, as when the recorder's connection
/// drops, and when the recorder received what seeded it again.
#[derive(Clone, Copy, Debug, Default)]
enum Reseed {
    #[default]
    NeverLost,
    Lost,
    ReceivedAt(Timestamp),
}

/// The venue's levels as its book messages showed them, what trades took
/// from them since, and what our own aggressive orders took.
#[derive(Clone, Debug)]
pub(super) struct LevelBook {
    /// After a gap, one side can recover from deltas before the other.
    awaiting_seed: [bool; 2],
    reseeds: [Reseed; 2],
    feed: LevelFeed,
    quantities: Arc<BTreeMap<LevelKey, f64>>,
    /// On a venue that sends images, each side's deepest price in the last
    /// one, or `None` for a side it showed empty. A price beyond it is out of
    /// view, not empty. A venue that sends changes has no such edge but the
    /// deepest level it has shown.
    deepest_bid: Option<f64>,
    deepest_ask: Option<f64>,
    /// Upper bound on the highest bid price in `quantities`; `None` only if
    /// there are no bids.
    best_bid_bound: Option<f64>,
    /// Lower bound on the lowest ask price in `quantities`; `None` only if
    /// there are no asks.
    best_ask_bound: Option<f64>,
    /// Quantity trades took from each level since the book last showed it,
    /// infinite for a level a trade printed through, and when.
    traded: BTreeMap<LevelKey, Traded>,
    /// Lower bound on the oldest timestamp in `traded`, so `expire` skips
    /// scanning `traded` when no entry can have expired yet.
    earliest_traded_ts: Option<Timestamp>,
    /// On a venue whose book can lead its trades, each level's drops that no
    /// trade has explained yet, and when the latest was shown.
    shown_drops: ShownDrops,
    pub(super) next_order_sequence: u64,
    /// Quantity our aggressive orders took from each level. The venue's
    /// images do not know about our orders, so it is taken off what they show
    /// until a level shrinks below it.
    aggressed: BTreeMap<LevelKey, f64>,
}

impl LevelBook {
    pub(super) fn new(feed: LevelFeed) -> Self {
        Self {
            feed,
            // Kalshi deltas cannot establish depth at untouched prices.
            awaiting_seed: [feed.is_kalshi; 2],
            reseeds: Default::default(),
            quantities: Arc::default(),
            deepest_bid: None,
            deepest_ask: None,
            best_bid_bound: None,
            best_ask_bound: None,
            traded: BTreeMap::new(),
            earliest_traded_ts: None,
            shown_drops: ShownDrops::default(),
            next_order_sequence: 1,
            aggressed: BTreeMap::new(),
        }
    }

    pub(super) fn shares_depth(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.quantities, &other.quantities)
    }

    // Full snapshots replace all public history. Partial images preserve
    // deeper levels and prints, so only start sharing from an empty book.
    pub(super) fn can_follow_snapshot(&self, source: &Self) -> bool {
        self.feed.images == source.feed.images
            && (!self.feed.images
                || self.shares_depth(source)
                || (self.quantities.is_empty()
                    && source.quantities.is_empty()
                    && self.traded.is_empty()
                    && source.traded.is_empty()))
    }

    // Release all readers before the writer updates depth. No case can
    // run an order against the placeholder between detach and follow.
    pub(super) fn detach_depth(&mut self) {
        static EMPTY: LazyLock<Arc<BTreeMap<LevelKey, f64>>> = LazyLock::new(Arc::default);
        self.quantities = Arc::clone(&EMPTY);
    }

    pub(super) fn follow_depth(&mut self, source: &Self, changes: &[BookUpdate]) {
        debug_assert_eq!(self.feed.book_lead_ns, 0);
        // A diff switches a partial-image feed to incremental depth.
        self.feed.images = source.feed.images;
        self.quantities = Arc::clone(&source.quantities);
        self.best_bid_bound = source.best_bid_bound;
        self.best_ask_bound = source.best_ask_bound;
        self.deepest_bid = source.deepest_bid;
        self.deepest_ask = source.deepest_ask;
        self.awaiting_seed = source.awaiting_seed;
        self.reseeds = source.reseeds;
        // These feeds have no case-specific reduction cutoffs. Only
        // simulated consumption depends on which orders this case sent.
        self.traded.clone_from(&source.traded);
        self.earliest_traded_ts = source.earliest_traded_ts;
        if !self.aggressed.is_empty() {
            // A deletion followed by a refill in one message resets consumption.
            for change in changes {
                let key = LevelKey::new(change.side, self.feed.matching_price(change.price));
                if let Some(taken) = self.aggressed.get_mut(&key) {
                    *taken = taken.min(change.qty_after);
                }
            }
            self.cap_aggressed();
        }
    }

    fn cap_aggressed(&mut self) {
        let quantities = &self.quantities;
        self.aggressed.retain(|key, aggressed| {
            *aggressed = aggressed.min(quantities.get(key).copied().unwrap_or(0.0));
            *aggressed > QTY_EPSILON
        });
    }

    pub(super) fn feed(&self) -> LevelFeed {
        self.feed
    }

    pub(super) fn pending_drop(
        &self,
        key: LevelKey,
        batch: Option<Timestamp>,
        timestamp: Timestamp,
    ) -> Option<Pending<'_>> {
        self.shown_drops.pending(key, batch, timestamp)
    }

    pub(super) fn invalidate(&mut self) {
        *self = Self::new(self.feed);
        self.awaiting_seed = [true; 2];
        self.reseeds = [Reseed::Lost; 2];
    }

    /// Note when the recorder received the update just applied, in case it
    /// seeded a side that was lost.
    pub(super) fn note_reseed(&mut self, received: Timestamp) {
        for (reseed, awaiting) in self.reseeds.iter_mut().zip(self.awaiting_seed) {
            if matches!(reseed, Reseed::Lost) && !awaiting {
                *reseed = Reseed::ReceivedAt(received);
            }
        }
    }

    /// Whether a trade against `side` happened at the venue before that side
    /// was last seeded after a loss. The new book already shows what it took.
    pub(super) fn predates_reseed(&self, side: Side, venue_time: Timestamp) -> bool {
        matches!(self.reseeds[side_rank(side) as usize],
            Reseed::ReceivedAt(at) if venue_time < at)
    }

    pub(super) fn awaiting_seed(&self, side: Side) -> bool {
        self.awaiting_seed[side_rank(side) as usize]
    }

    pub(super) fn recovering(&self) -> bool {
        self.awaiting_seed != [false; 2]
    }

    pub(super) fn apply_image(&mut self, snapshot: &BookSnapshot) {
        self.apply_image_with_origin(snapshot, false);
    }

    pub(super) fn apply_image_with_origin(&mut self, snapshot: &BookSnapshot, recorder: bool) {
        self.apply_snapshot(snapshot, recorder, self.feed.images, None);
    }

    pub(super) fn apply_snapshot(
        &mut self,
        snapshot: &BookSnapshot,
        recorder: bool,
        partial: bool,
        batch: Option<u64>,
    ) {
        // A recorder image repeats the latest book, which can still lag
        // prints. An invalidation already resets the book before reseeding.
        let nets_changes = self.feed.matching == Matching::NetChanges;
        if nets_changes || (recorder && self.feed.is_kalshi) {
            self.expire(snapshot.timestamp);
        }
        if nets_changes && let Some(at) = batch {
            self.traded.retain(|_, traded| traded.retain_after(at));
        }
        self.shown_drops
            .expire(snapshot.timestamp, self.feed.book_lead_ns);
        let preserve_prints =
            (self.feed.is_kraken_futures || nets_changes || (self.feed.is_kalshi && recorder))
                && !self.recovering();
        self.awaiting_seed = [false; 2];
        let mut levels = Vec::with_capacity(snapshot.bids.len() + snapshot.asks.len());
        let deepest_bid = append_side(self.feed, &mut levels, Side::Buy, &snapshot.bids);
        let deepest_ask = append_side(self.feed, &mut levels, Side::Sell, &snapshot.asks);
        // Each side arrives sorted, so building the map at once skips a
        // search per level. The last of two levels at one price wins.
        let mut shown = BTreeMap::from_iter(levels);
        // An image reaches only so deep, so a price past its edge is out of
        // view rather than empty: that level keeps what it last showed, less
        // what trades took from it since, until an image reaches it again. A
        // venue that sends changes has no such edge: its snapshot is the
        // whole book, so every level it holds is covered.
        let images = partial;
        let past_the_edge =
            move |key: &LevelKey| images && !image_reaches(*key, deepest_bid, deepest_ask);
        if self.feed.book_lead_ns > 0 {
            // Only a level the image covers can have dropped, and each of
            // them once: a price new to the image had nothing to lose.
            let mut record_covered_drop = |key: LevelKey, held: f64| {
                let traded = self.traded.get(&key).map_or(0.0, |t| t.quantity);
                self.shown_drops.record(
                    self.feed,
                    snapshot.timestamp,
                    self.next_order_sequence,
                    key,
                    batch,
                    remaining(held, traded).unwrap_or(0.0)
                        - shown.get(&key).copied().unwrap_or(0.0),
                );
            };
            if images {
                for side in [Side::Buy, Side::Sell] {
                    let deepest = match side {
                        Side::Buy => deepest_bid,
                        Side::Sell => deepest_ask,
                    };
                    for (&key, &qty) in self.quantities.range(covered_side_range(side, deepest)) {
                        record_covered_drop(key, qty);
                    }
                }
            } else {
                for (&key, &qty) in self.quantities.iter() {
                    record_covered_drop(key, qty);
                }
            }
        }
        self.shown_drops.observe_snapshot(self.feed, batch);
        if !images {
            self.quantities = Arc::new(shown);
        } else if self.quantities.len() <= shown.len().saturating_mul(2) {
            if let Some(deepest) = deepest_bid {
                for (&key, &qty) in self.quantities.range(LevelKey::range(
                    Side::Buy,
                    (Bound::Unbounded, Bound::Excluded(deepest)),
                )) {
                    shown.insert(key, qty);
                }
            }
            if let Some(deepest) = deepest_ask {
                for (&key, &qty) in self.quantities.range(LevelKey::range(
                    Side::Sell,
                    (Bound::Excluded(deepest), Bound::Unbounded),
                )) {
                    shown.insert(key, qty);
                }
            }
            self.quantities = Arc::new(shown);
        } else {
            let covered = covered_keys(&self.quantities, Some((deepest_bid, deepest_ask)));
            for key in &covered {
                Arc::make_mut(&mut self.quantities).remove(key);
            }
            Arc::make_mut(&mut self.quantities).extend(&shown);
        }
        self.deepest_bid = deepest_bid;
        self.deepest_ask = deepest_ask;
        self.best_bid_bound = self
            .quantities
            .range(LevelKey::range(
                Side::Buy,
                (Bound::Unbounded, Bound::Unbounded),
            ))
            .next_back()
            .map(|(k, _)| k.price());
        self.best_ask_bound = self
            .quantities
            .range(LevelKey::range(
                Side::Sell,
                (Bound::Unbounded, Bound::Unbounded),
            ))
            .next()
            .map(|(k, _)| k.price());
        if !preserve_prints && !self.traded.is_empty() {
            if images {
                self.traded.retain(|key, _| past_the_edge(key));
                self.earliest_traded_ts = self.traded.values().map(|t| t.at).min();
            } else {
                self.traded.clear();
                self.earliest_traded_ts = None;
            }
        }
        self.cap_aggressed();
        self.debug_check_bounds();
    }

    #[cfg(test)]
    fn apply_changes(&mut self, timestamp: Timestamp, changes: &[BookUpdate]) {
        self.apply_changes_at(timestamp, changes, None, |_, _, _| {});
    }

    /// A venue message changing `changes`' levels to the quantities they
    /// give. A level a change leaves resting proves that nothing on the other
    /// side rests through it, so those levels go, as the strategy's feed
    /// drops them (`Feed::apply_multi_level_book_update_uncrossed`).
    pub(super) fn apply_changes_at(
        &mut self,
        timestamp: Timestamp,
        changes: &[BookUpdate],
        batch: Option<Timestamp>,
        mut on_change: impl FnMut(LevelKey, f64, &Self),
    ) {
        // A feed that sends changes is not one of images, whatever its venue
        // sent before: a Binance diff-depth recording's book messages are
        // changes and an image of its whole book every minute, which has no
        // edge past which a level is out of view.
        self.feed.images = false;
        self.expire(timestamp);
        // Before the changes, which can name a level whose trades are newer.
        let nets_until = batch.filter(|_| self.feed.matching == Matching::NetChanges);
        if let Some(at) = nets_until {
            self.traded.retain(|_, traded| traded.retain_after(at));
        }
        for change in changes {
            let price = self.feed.matching_price(change.price);
            let key = LevelKey::new(change.side, price);
            if self.feed.book_lead_ns > 0 {
                self.shown_drops.record(
                    self.feed,
                    timestamp,
                    self.next_order_sequence,
                    key,
                    batch,
                    self.level(key).unwrap_or(0.0) - change.qty_after,
                );
            }
            if let Some(traded) = self.traded.get_mut(&key) {
                let pending = self.feed.is_kraken_futures
                    && batch.is_some_and(|at| {
                        let before = self.quantities.get(&key).copied().unwrap_or_default();
                        traded.reconcile(at, before, change.qty_after)
                    })
                    || nets_until.is_some() && traded.is_timed();
                if !pending {
                    self.traded.remove(&key);
                }
            }
            if change.qty_after > QTY_EPSILON {
                Arc::make_mut(&mut self.quantities).insert(key, change.qty_after);
                match change.side {
                    Side::Buy => {
                        self.best_bid_bound =
                            Some(self.best_bid_bound.map_or(price, |b| b.max(price)));
                    }
                    Side::Sell => {
                        self.best_ask_bound =
                            Some(self.best_ask_bound.map_or(price, |a| a.min(price)));
                    }
                }
            } else {
                Arc::make_mut(&mut self.quantities).remove(&key);
            }
            if self.feed.book_lead_ns > 0 && !self.awaiting_seed(change.side) {
                let size = if self.feed.is_kraken_futures {
                    self.level(key).unwrap_or(0.0)
                } else {
                    change.qty_after
                };
                on_change(key, size, self);
            }
            if let Some(aggressed) = self.aggressed.get_mut(&key) {
                *aggressed = aggressed.min(change.qty_after);
                if *aggressed <= QTY_EPSILON {
                    self.aggressed.remove(&key);
                }
            }
        }
        // All changes in one ATLAS packet use the observation preceding
        // the packet, including a price that was updated more than once.
        if self.feed.matching == Matching::Sequence {
            for change in changes {
                let key = LevelKey::new(change.side, change.price);
                self.shown_drops
                    .observe_delta(key, batch, change.qty_after, timestamp);
            }
        }
        if self.recovering() {
            // A deletion alone cannot seed an unknown side.
            for side in [Side::Buy, Side::Sell] {
                if self.awaiting_seed(side) && self.deepest(side).is_some() {
                    self.awaiting_seed[side_rank(side) as usize] = false;
                }
            }
        }
        if !self.refresh_raw_touch_crosses() {
            self.debug_check_bounds();
            return;
        }
        let evidence = changes
            .iter()
            .filter_map(|change| {
                let price = self.feed.matching_price(change.price);
                self.quantities
                    .contains_key(&LevelKey::new(change.side, price))
                    .then_some(CrossingEvidence::RestingOrder {
                        side: change.side,
                        price,
                    })
            })
            .collect::<Vec<_>>();
        // A message whose own levels cross says both sides at once, and so
        // nothing about which is stale. The feed leaves it crossed too.
        if evidence_crosses_itself(&evidence) {
            self.debug_check_bounds();
            return;
        }
        for evidence in evidence {
            for side in [Side::Buy, Side::Sell] {
                let Some(prices) = evidence.crossed_prices(side) else {
                    continue;
                };
                let stale = self
                    .quantities
                    .range(LevelKey::range(side, prices))
                    .map(|(key, _)| *key)
                    .collect::<Vec<_>>();
                for key in stale {
                    Arc::make_mut(&mut self.quantities).remove(&key);
                    self.traded.remove(&key);
                    if self.feed.matching == Matching::Sequence {
                        self.shown_drops.observe_delta(key, batch, 0., timestamp);
                    }
                    // The level is gone, so what our orders took from it is
                    // too, as it is when a change or an image empties one.
                    self.aggressed.remove(&key);
                }
                if self.traded.is_empty() {
                    self.earliest_traded_ts = None;
                }
            }
        }
        self.debug_check_bounds();
    }

    pub(super) fn matching_batches(
        &self,
        key: LevelKey,
        batch: Option<u64>,
        timestamp: Timestamp,
    ) -> impl Iterator<Item = Option<u64>> + use<> {
        self.shown_drops
            .matching_batches(self.feed, key, batch, timestamp)
    }

    /// Take up to `quantity` from the oldest outstanding drop at `key`,
    /// stopping at the first change of order cutoff. No cutoff means
    /// there are no more drops to explain this trade.
    pub(super) fn take_shown_drop(
        &mut self,
        timestamp: Timestamp,
        key: LevelKey,
        quantity: f64,
        batch: Option<Timestamp>,
    ) -> (f64, Option<Matched>) {
        self.shown_drops
            .take(self.feed, timestamp, key, batch, quantity)
    }

    /// A trade of `quantity` on `resting_side` at `price` that the book has
    /// not shown yet. It took the levels priced better than it and `quantity`
    /// of its own, which the next book message will show, so they are gone
    /// until then: a new order of ours joins behind what is left, and a
    /// post-only order is not rejected against liquidity already traded.
    pub(super) fn apply_trade(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
        batch: Option<Timestamp>,
    ) {
        self.expire(timestamp);
        if quantity <= QTY_EPSILON {
            return;
        }
        self.apply_print_depth(timestamp, resting_side, price, quantity, batch);
    }

    // A valid print can clear better levels even if its exact price has no depth.
    pub(super) fn apply_print_depth(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
        batch: Option<Timestamp>,
    ) {
        let mut inserted_traded = false;
        let better_batch = batch.filter(|_| self.feed.matching == Matching::NetChanges);
        let may_have_better = match resting_side {
            Side::Buy => self.best_bid_bound.is_some_and(|b| b > price),
            Side::Sell => self.best_ask_bound.is_some_and(|a| a < price),
        };
        if may_have_better {
            let better = match resting_side {
                Side::Buy => (Bound::Excluded(price), Bound::Unbounded),
                Side::Sell => (Bound::Unbounded, Bound::Excluded(price)),
            };
            let mut found_better = false;
            for (&key, _) in self.quantities.range(LevelKey::range(resting_side, better)) {
                self.traded
                    .entry(key)
                    .or_default()
                    .add(timestamp, better_batch, f64::INFINITY);
                inserted_traded = true;
                found_better = true;
            }
            if !found_better {
                match resting_side {
                    Side::Buy => self.best_bid_bound = Some(price),
                    Side::Sell => self.best_ask_bound = Some(price),
                }
            }
        }
        let key = LevelKey::new(resting_side, price);
        if quantity > QTY_EPSILON && (batch.is_some() || self.quantities.contains_key(&key)) {
            self.traded
                .entry(key)
                .or_default()
                .add(timestamp, batch, quantity);
            inserted_traded = true;
        }
        if inserted_traded {
            self.earliest_traded_ts = Some(
                self.earliest_traded_ts
                    .map_or(timestamp, |t| t.min(timestamp)),
            );
        }
        self.debug_check_bounds();
    }

    /// The level's real quantity, zero for an empty level in view, or `None`
    /// for a price beyond the deepest level shown.
    pub(super) fn visible_quantity(&self, key: LevelKey) -> Option<f64> {
        if self.awaiting_seed(key.side()) {
            return None;
        }
        if let Some(quantity) = self.level(key) {
            return Some(quantity);
        }
        // A seeded Kalshi snapshot covers the full book, including prices
        // beyond the last occupied level and levels subsequently deleted.
        if self.feed.is_kalshi {
            return Some(0.0);
        }
        // A Kraken print can exhaust the last known level before the
        // corresponding delta arrives. Its queue is known to be empty.
        if self.feed.is_kraken_futures && self.quantities.contains_key(&key) {
            return Some(0.0);
        }
        let price = key.price();
        let (deepest_bid, deepest_ask) = if self.feed.images {
            (self.deepest_bid, self.deepest_ask)
        } else {
            (self.deepest(Side::Buy), self.deepest(Side::Sell))
        };
        let in_view = match key.side() {
            Side::Buy => deepest_bid.is_none_or(|deepest| price > deepest),
            Side::Sell => deepest_ask.is_none_or(|deepest| price < deepest),
        };
        in_view.then_some(0.0)
    }

    /// The level's quantity less what trades took from it since the book
    /// last showed it, or `None` where nothing is left.
    fn level(&self, key: LevelKey) -> Option<f64> {
        remaining(*self.quantities.get(&key)?, self.traded_at(key))
    }

    /// Keep a trade of `quantity` made at `at` off a level whose new
    /// image does not show it yet.
    pub(super) fn keep_trade(&mut self, key: LevelKey, at: Timestamp, quantity: f64) {
        self.traded.entry(key).or_default().add(at, None, quantity);
        self.earliest_traded_ts = Some(self.earliest_traded_ts.map_or(at, |t| t.min(at)));
    }

    fn traded_at(&self, key: LevelKey) -> f64 {
        self.traded.get(&key).map_or(0.0, |t| t.quantity)
    }

    /// The deepest price shown on `side`.
    fn deepest(&self, side: Side) -> Option<f64> {
        let mut levels = self
            .quantities
            .range(LevelKey::range(side, (Bound::Unbounded, Bound::Unbounded)))
            .map(|(key, _)| key.price());
        match side {
            Side::Buy => levels.next(),
            Side::Sell => levels.next_back(),
        }
    }

    /// In debug builds, that the cached bounds still bound what they cache:
    /// `best_bid_bound` at or above every bid, `best_ask_bound` at or below
    /// every ask, and each earliest timestamp at or before every entry.
    fn debug_check_bounds(&self) {
        if !cfg!(debug_assertions) {
            return;
        }
        let best = |side| {
            let mut levels = self
                .quantities
                .range(LevelKey::range(side, (Bound::Unbounded, Bound::Unbounded)))
                .map(|(key, _)| key.price());
            match side {
                Side::Buy => levels.next_back(),
                Side::Sell => levels.next(),
            }
        };
        if let Some(bid) = best(Side::Buy) {
            debug_assert!(
                self.best_bid_bound.is_some_and(|bound| bound >= bid),
                "best_bid_bound {:?} below best bid {bid}",
                self.best_bid_bound
            );
        }
        if let Some(ask) = best(Side::Sell) {
            debug_assert!(
                self.best_ask_bound.is_some_and(|bound| bound <= ask),
                "best_ask_bound {:?} above best ask {ask}",
                self.best_ask_bound
            );
        }
        if let Some(oldest) = self.traded.values().map(|t| t.at).min() {
            debug_assert!(
                self.earliest_traded_ts.is_some_and(|at| at <= oldest),
                "earliest_traded_ts {:?} after oldest trade {oldest}",
                self.earliest_traded_ts
            );
        }
        self.shown_drops.debug_check_bounds();
    }

    /// Trades a venue that sends changes has not shown within
    /// `TRADE_SHOWN_WITHIN_NS` were already in the book, so the levels stand
    /// as it shows them. Drops no trade explained within the venue's book
    /// lead were cancels.
    fn expire(&mut self, timestamp: Timestamp) {
        if !self.feed.images
            && self
                .earliest_traded_ts
                .is_some_and(|earliest| timestamp.saturating_sub(earliest) > TRADE_SHOWN_WITHIN_NS)
        {
            self.traded
                .retain(|_, traded| timestamp.saturating_sub(traded.at) <= TRADE_SHOWN_WITHIN_NS);
            self.earliest_traded_ts = self.traded.values().map(|t| t.at).min();
        }
        self.shown_drops.expire(timestamp, self.feed.book_lead_ns);
    }

    /// The best level `taker_side` at `limit_price` crosses that still has
    /// quantity our orders have not taken, and that quantity.
    pub(super) fn next_crossed_level(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<(LevelKey, f64)> {
        self.crossed_levels(taker_side, limit_price)
            .map(|(key, quantity)| (key, quantity - self.aggressed_at(key)))
            .find(|(_, available)| *available > QTY_EPSILON)
    }

    /// The level crossing an order of ours resting on `side` at `price` that
    /// is nearest its price and still has quantity our orders have not
    /// taken, and that quantity.
    pub(super) fn nearest_level_crossing(&self, side: Side, price: f64) -> Option<(LevelKey, f64)> {
        self.crossed_levels(side, price)
            .map(|(key, quantity)| (key, quantity - self.aggressed_at(key)))
            .filter(|(_, available)| *available > QTY_EPSILON)
            .last()
    }

    #[inline]
    fn touch_may_cross(&self) -> bool {
        matches!(
            (self.best_bid_bound, self.best_ask_bound),
            (Some(bid), Some(ask)) if bid >= ask
        )
    }

    /// Whether raw `quantities` currently has a bid at or above an ask,
    /// tightening stale `best_bid_bound` / `best_ask_bound` only when the
    /// cached bounds overlap.
    fn refresh_raw_touch_crosses(&mut self) -> bool {
        if !self.touch_may_cross() {
            return false;
        }
        let best_bid = self
            .quantities
            .range(LevelKey::range(
                Side::Buy,
                (Bound::Unbounded, Bound::Unbounded),
            ))
            .next_back()
            .map(|(key, _)| key.price());
        let best_ask = self
            .quantities
            .range(LevelKey::range(
                Side::Sell,
                (Bound::Unbounded, Bound::Unbounded),
            ))
            .next()
            .map(|(key, _)| key.price());
        self.best_bid_bound = best_bid;
        self.best_ask_bound = best_ask;
        self.touch_may_cross()
    }

    /// Whether the venue's own best bid is at or above its best ask.
    pub(super) fn crosses_itself(&self) -> bool {
        if !self.touch_may_cross() {
            return false;
        }
        let best_bid = self
            .quantities
            .range(LevelKey::range(
                Side::Buy,
                (Bound::Unbounded, Bound::Unbounded),
            ))
            .rev()
            .find(|(key, _)| self.level(**key).is_some());
        best_bid
            .is_some_and(|(key, _)| self.crossed_levels(Side::Buy, key.price()).next().is_some())
    }

    pub(super) fn crossed_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        let mut simulated_only = false;
        for (key, quantity) in self.crossed_levels(taker_side, limit_price) {
            if quantity - self.aggressed_at(key) > QTY_EPSILON {
                return Some(CrossedRealLiquidity::MarketData);
            }
            simulated_only |= quantity > QTY_EPSILON;
        }
        simulated_only.then_some(CrossedRealLiquidity::SimulatedOnly)
    }

    /// Walk the raw levels in IOC execution order, including exhausted levels.
    pub(super) fn curve_levels(&self, side: Side) -> impl Iterator<Item = (LevelKey, f64)> + '_ {
        let mut levels = self
            .quantities
            .range(LevelKey::range(side, (Bound::Unbounded, Bound::Unbounded)));
        std::iter::from_fn(move || {
            let (&key, &qty) = match side {
                Side::Buy => levels.next_back(),
                Side::Sell => levels.next(),
            }?;
            Some((key, qty))
        })
    }

    /// Whether `snapshot` shows exactly the levels held here.
    pub(super) fn shows(&self, snapshot: &BookSnapshot) -> bool {
        let same = |side, levels: &[monte_feed::FeedBookLevel]| {
            let shown = levels.iter().map(|level| (level.price, level.quantity()));
            self.curve_levels(side)
                .map(|(key, quantity)| (key.price(), quantity))
                .eq(shown)
        };
        same(Side::Buy, &snapshot.bids) && same(Side::Sell, &snapshot.asks)
    }

    pub(super) fn clear_aggressed(&mut self) {
        self.aggressed.clear();
    }

    /// A fee change alters gross base per unit of curve liquidity on bids.
    /// Preserve the net base already consumed before capping to new depth.
    pub(super) fn rescale_clmm_bid(&mut self, key: LevelKey, old: Option<u32>, new: Option<u32>) {
        if key.side() == Side::Buy
            && old != new
            && let (Some(old), Some(new)) = (old, new)
            && new < 1_000_000
            && old < 1_000_000
            && let Some(taken) = self.aggressed.get_mut(&key)
        {
            *taken *= f64::from(1_000_000 - old) / f64::from(1_000_000 - new);
        }
    }

    pub(super) fn aggress(&mut self, key: LevelKey, quantity: f64) {
        *self.aggressed.entry(key).or_default() += quantity;
    }

    pub(super) fn aggressed_at(&self, key: LevelKey) -> f64 {
        self.aggressed.get(&key).copied().unwrap_or(0.0)
    }

    pub(super) fn has_aggressed(&self) -> bool {
        !self.aggressed.is_empty()
    }

    pub(super) fn has_levels(&self) -> bool {
        !self.quantities.is_empty()
    }

    pub(super) fn aggressed_entries(&self) -> Vec<(LevelKey, f64)> {
        self.aggressed.iter().map(|(&k, &v)| (k, v)).collect()
    }

    pub(super) fn level_keys(&self) -> std::collections::BTreeSet<LevelKey> {
        self.quantities.keys().copied().collect()
    }

    pub(super) fn raw_quantity(&self, key: LevelKey) -> Option<f64> {
        self.quantities.get(&key).copied()
    }

    /// The resting levels `taker_side` at `limit_price` crosses, best first,
    /// with what trades have left of them.
    fn crossed_levels(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Box<dyn Iterator<Item = (LevelKey, f64)> + '_> {
        let levels = |side, prices| {
            self.quantities
                .range(LevelKey::range(side, prices))
                .filter_map(|(key, _)| self.level(*key).map(|quantity| (*key, quantity)))
        };
        match taker_side {
            Side::Buy => Box::new(levels(
                Side::Sell,
                (Bound::Unbounded, Bound::Included(limit_price)),
            )),
            Side::Sell => {
                Box::new(levels(Side::Buy, (Bound::Included(limit_price), Bound::Unbounded)).rev())
            }
        }
    }
}

/// Append one side's levels to `shown`; returns its deepest price.
fn append_side(
    feed: LevelFeed,
    shown: &mut Vec<(LevelKey, f64)>,
    side: Side,
    levels: &[FeedBookLevel],
) -> Option<f64> {
    let mut deepest: Option<f64> = None;
    for level in levels {
        let price = feed.matching_price(level.price);
        let quantity = level.quantity();
        if quantity > QTY_EPSILON {
            shown.push((LevelKey::new(side, price), quantity));
        }
        deepest = Some(match (side, deepest) {
            (_, None) => price,
            (Side::Buy, Some(deepest)) => deepest.min(price),
            (Side::Sell, Some(deepest)) => deepest.max(price),
        });
    }
    deepest
}

/// Whether an image whose sides reach `deepest_bid` and `deepest_ask` covers
/// `key`'s price. A side it showed empty covers every price on it.
fn image_reaches(key: LevelKey, deepest_bid: Option<f64>, deepest_ask: Option<f64>) -> bool {
    match key.side() {
        Side::Buy => deepest_bid.is_none_or(|deepest| key.price() >= deepest),
        Side::Sell => deepest_ask.is_none_or(|deepest| key.price() <= deepest),
    }
}

/// What is left of a level that held `quantity` once trades took `traded`,
/// or `None` where nothing is.
fn remaining(quantity: f64, traded: f64) -> Option<f64> {
    let left = quantity - traded;
    (left > QTY_EPSILON).then_some(left)
}

fn covered_side_range(side: Side, deepest: Option<f64>) -> (Bound<LevelKey>, Bound<LevelKey>) {
    let prices = match (side, deepest) {
        (_, None) => (Bound::Unbounded, Bound::Unbounded),
        (Side::Buy, Some(deepest)) => (Bound::Included(deepest), Bound::Unbounded),
        (Side::Sell, Some(deepest)) => (Bound::Unbounded, Bound::Included(deepest)),
    };
    LevelKey::range(side, prices)
}

/// The levels `image_reaches` covers, as one range a side rather than a walk
/// of a book that can hold far more than an image shows. Every level, for a
/// snapshot that is the whole book rather than an image.
fn covered_keys(
    quantities: &BTreeMap<LevelKey, f64>,
    edges: Option<(Option<f64>, Option<f64>)>,
) -> Vec<LevelKey> {
    let Some((deepest_bid, deepest_ask)) = edges else {
        return quantities.keys().copied().collect();
    };
    quantities
        .range(covered_side_range(Side::Buy, deepest_bid))
        .chain(quantities.range(covered_side_range(Side::Sell, deepest_ask)))
        .map(|(key, _)| *key)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const POWER: LevelQueueModel = power(2.0);

    const fn power(cancel_ahead_exponent: f64) -> LevelQueueModel {
        LevelQueueModel::Power {
            cancel_ahead_exponent,
        }
    }

    const IMAGES: LevelFeed = LevelFeed {
        images: true,
        book_lead_ns: 0,
        drop_merge_ns: 0,
        matching: Matching::ReceiveTime,
        is_kraken_futures: false,
        is_kalshi: false,
        crossing_spares_canceling: false,
    };

    /// Images from a venue whose book can lead its trades, as Hyperliquid's
    /// does.
    const LEADING_IMAGES: LevelFeed = LevelFeed {
        images: true,
        book_lead_ns: 5 * NS_PER_MS,
        drop_merge_ns: 5 * NS_PER_MS,
        matching: Matching::ReceiveTime,
        is_kraken_futures: false,
        is_kalshi: false,
        crossing_spares_canceling: false,
    };

    /// Changes from a venue whose trades lead its book, as Bybit's do.
    const CHANGES: LevelFeed = LevelFeed {
        images: false,
        book_lead_ns: 0,
        drop_merge_ns: 0,
        matching: Matching::ReceiveTime,
        is_kraken_futures: false,
        is_kalshi: false,
        crossing_spares_canceling: false,
    };

    #[test]
    fn partial_images_keep_deeper_levels_private_until_histories_match() {
        let mut first = LevelBook::new(IMAGES);
        let mut second = LevelBook::new(IMAGES);
        assert!(second.can_follow_snapshot(&first));
        first.apply_image(&image(&[(98.0, 5.0)], &[]));
        second.apply_image(&image(&[(98.0, 3.0)], &[]));
        assert!(!second.can_follow_snapshot(&first));
        let shallow = image(&[(99.0, 2.0)], &[]);
        first.apply_image(&shallow);
        second.apply_image(&shallow);
        let key = LevelKey::new(Side::Buy, 98.0);
        assert_eq!(first.level(key), Some(5.0));
        assert_eq!(second.level(key), Some(3.0));

        // Once both feeds switch to diffs, a full snapshot can reunite them.
        let change = BookUpdate::new(1, Side::Buy, 99.0, 2.0, 1.0);
        first.apply_changes(1, std::slice::from_ref(&change));
        assert!(!second.can_follow_snapshot(&first));
        second.apply_changes(1, &[change]);
        assert!(second.can_follow_snapshot(&first));
    }

    #[test]
    fn shared_depth_keeps_consumption_private_across_deletes_and_refills() {
        let mut first = LevelBook::new(CHANGES);
        let mut second = LevelBook::new(CHANGES);
        let key = LevelKey::new(Side::Sell, 10.0);
        let ask = |qty| BookUpdate::new(0, Side::Sell, 10.0, 0.0, qty);
        first.apply_changes(0, &[ask(8.0)]);
        second.follow_depth(&first, &[]);
        first.aggress(key, 1.0);
        second.aggress(key, 6.0);
        for (qty, expected) in [(4.0, 4.0), (0.0, 0.0)] {
            let changes = [ask(qty), ask(8.0)];
            second.detach_depth();
            assert_eq!(Arc::strong_count(&first.quantities), 1);
            first.apply_changes(1, &changes);
            second.follow_depth(&first, &changes);
            assert!(second.shares_depth(&first));
            assert_eq!(second.aggressed_at(key), expected);
            assert_eq!(first.aggressed_at(key), qty.min(1.0));
        }
        // An independently replayed case must leave the group on write.
        second.apply_changes(2, &[ask(3.0)]);
        assert!(!second.shares_depth(&first));
        assert_eq!(first.level(key), Some(8.0));
        assert_eq!(second.level(key), Some(3.0));
    }

    fn in_view(ahead: f64, level_quantity: f64) -> LevelQueuePosition {
        LevelQueuePosition::in_view(ahead, level_quantity)
    }

    #[test]
    fn cancel_share_ahead_is_sublinear_above_exponent_one() {
        assert!((cancel_share_ahead(0.1, 2.0) - 0.01).abs() < 1e-12);
        assert!((cancel_share_ahead(0.5, 2.0) - 0.25).abs() < 1e-12);
        assert!((cancel_share_ahead(0.9, 2.0) - 0.81).abs() < 1e-12);
        assert!((cancel_share_ahead(0.3, 1.0) - 0.3).abs() < 1e-12);
        assert_eq!(cancel_share_ahead(1.5, 2.0), 1.0);
    }

    /// Nothing has joined behind a new order, so every cancel was ahead of
    /// it, whatever the exponent says.
    #[test]
    fn a_cancel_with_nothing_behind_is_all_ahead() {
        let mut position = LevelQueuePosition::joining(Some(100.0));
        position.on_level(90.0, POWER, None);
        assert_eq!(position, in_view(90.0, 90.0));
    }

    #[test]
    fn a_cancel_splits_by_the_share_ahead() {
        let mut position = LevelQueuePosition::joining(Some(100.0));
        position.on_level(150.0, POWER, None);
        assert_eq!(position.ahead(), Some(100.0));
        // 100 of 150 ahead: (2/3)^2 = 4/9 of the 30 canceled was ahead.
        position.on_level(120.0, POWER, None);
        let ahead = position.ahead().unwrap();
        assert!((ahead - (100.0 - 30.0 * 4.0 / 9.0)).abs() < 1e-9, "{ahead}");
    }

    /// A cancel larger than the quantity behind took the rest from ahead.
    #[test]
    fn a_cancel_larger_than_the_quantity_behind_takes_the_rest_from_ahead() {
        let mut position = in_view(100.0, 110.0);
        position.on_level(50.0, POWER, None);
        assert_eq!(position, in_view(50.0, 50.0));
    }

    /// The image after a trade shows the trade too; only the rest is a cancel.
    #[test]
    fn a_trade_is_not_counted_again_as_a_cancel() {
        let mut position = in_view(40.0, 100.0);
        assert_eq!(position.on_trade(10.0, None), 0.0);
        assert_eq!(position, in_view(30.0, 90.0));
        position.on_level(90.0, POWER, None);
        assert_eq!(position, in_view(30.0, 90.0));
    }

    /// A market maker requoting between two prices: its first exit was from
    /// ahead of ours, but it comes back behind us, so each later exit of the
    /// same size leaves the queue ahead as it was. The level's change nets
    /// other orders too, so the size need only come within 1%.
    #[test]
    fn an_order_that_joined_behind_us_leaves_from_behind() {
        let mut position = LevelQueuePosition::joining(Some(360_000.0));
        position.on_level(114_000.0, POWER, None);
        assert_eq!(position.ahead(), Some(114_000.0));
        for _ in 0..4 {
            position.on_level(359_800.0, POWER, None);
            position.on_level(114_100.0, POWER, None);
            assert_eq!(position.ahead(), Some(114_000.0));
        }
        // A drop no join behind us explains still splits by the share ahead.
        position.on_level(359_800.0, POWER, None);
        position.on_level(300_000.0, POWER, None);
        let ahead = position.ahead().unwrap();
        assert!(ahead < 114_000.0 && ahead > 100_000.0, "{ahead}");
    }

    /// Joins are forgotten once the level holds less behind us than they
    /// add up to: they cannot all still be there.
    #[test]
    fn joins_behind_fit_in_the_quantity_behind() {
        let mut position = LevelQueuePosition::joining(Some(100.0));
        position.on_level(150.0, POWER, None);
        position.on_level(180.0, POWER, None);
        // 80 behind, of joins of 50 and 30; then everything behind leaves.
        position.on_level(100.0, power(1e9), None);
        assert_eq!(position.ahead(), Some(100.0));
        // No join behind is left to take a drop of 30, so it is from ahead.
        position.on_level(70.0, POWER, None);
        assert_eq!(position.ahead(), Some(70.0));
    }

    #[test]
    fn a_trade_past_the_quantity_ahead_reaches_the_order() {
        let mut position = in_view(3.0, 10.0);
        assert_eq!(position.on_trade(5.0, None), 2.0);
        assert_eq!(position, in_view(0.0, 5.0));
    }

    /// `level - (level - ahead)` rounds above `ahead` here; the bounds on the
    /// share canceled ahead must still hold.
    #[test]
    fn an_emptied_level_survives_rounding_in_the_quantity_behind() {
        let mut position = in_view(7e-5, 0.0020300000000000006);
        position.on_level(0.0, POWER, None);
        assert_eq!(position, in_view(0.0, 0.0));
    }

    #[test]
    fn an_order_out_of_view_joins_the_back_once_its_level_is_shown() {
        let mut position = LevelQueuePosition::joining(None);
        assert_eq!(position.on_trade(5.0, None), 0.0);
        position.on_level(20.0, POWER, None);
        assert_eq!(position, in_view(20.0, 20.0));
    }

    fn image(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BookSnapshot {
        let levels = |levels: &[(f64, f64)]| {
            levels
                .iter()
                .map(|(price, quantity)| FeedBookLevel::aggregate(*price, *quantity))
                .collect::<Vec<_>>()
        };
        BookSnapshot::new(0, "HELLOTRADE.BTCUSDCP", levels(bids), levels(asks))
    }

    /// Building the book at once must not depend on levels arriving sorted or
    /// naming each price once.
    #[test]
    fn an_image_can_list_levels_in_any_order_and_the_last_at_a_price_wins() {
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(
            &[(98.0, 2.0), (100.0, 1.0), (99.0, 4.0), (100.0, 5.0)],
            &[(103.0, 6.0), (101.0, 3.0), (103.0, 7.0)],
        ));
        let expected = [
            (Side::Buy, 98.0, 2.0),
            (Side::Buy, 99.0, 4.0),
            (Side::Buy, 100.0, 5.0),
            (Side::Sell, 101.0, 3.0),
            (Side::Sell, 103.0, 7.0),
        ]
        .map(|(side, price, quantity)| (LevelKey::new(side, price), quantity));
        assert_eq!(*book.quantities, BTreeMap::from(expected));
        assert_eq!(
            (book.deepest_bid, book.deepest_ask),
            (Some(98.0), Some(103.0))
        );
    }

    #[test]
    fn a_price_past_the_deepest_level_is_out_of_view() {
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(&[(100.0, 1.0), (98.0, 2.0)], &[(101.0, 3.0)]));
        let bid = |price| book.visible_quantity(LevelKey::new(Side::Buy, price));
        let ask = |price| book.visible_quantity(LevelKey::new(Side::Sell, price));
        assert_eq!(bid(100.0), Some(1.0));
        assert_eq!(bid(99.0), Some(0.0));
        assert_eq!(bid(100.5), Some(0.0));
        assert_eq!(bid(97.0), None);
        assert_eq!(ask(101.0), Some(3.0));
        assert_eq!(ask(102.0), None);
    }

    #[test]
    fn curve_reprice_preserves_each_consumed_prefix_across_splits_and_merges() {
        let mut book = LevelBook::new(LevelFeed::default());
        book.apply_image(&image(&[(0.4, 10.0)], &[(0.6, 2.0), (0.7, 8.0)]));
        book.aggress(LevelKey::new(Side::Buy, 0.4), 7.0);
        book.aggress(LevelKey::new(Side::Sell, 0.6), 2.0);
        book.aggress(LevelKey::new(Side::Sell, 0.7), 3.0);
        // Split the bid and merge the asks, retaining one key on each side.
        let mut state = crate::simulator::pendle_amm::PendleAmmState::default();
        state.apply_curve_reprice(
            &mut book,
            1,
            &[
                BookUpdate::new(1, Side::Buy, 0.4, 10.0, 4.0),
                BookUpdate::new(1, Side::Buy, 0.3, 0.0, 6.0),
                BookUpdate::new(1, Side::Sell, 0.6, 2.0, 0.0),
                BookUpdate::new(1, Side::Sell, 0.7, 8.0, 10.0),
            ],
            1,
            crate::simulator::pendle_amm::CurveChange::Scale(1.0),
        );
        assert_eq!(
            book.next_crossed_level(Side::Sell, 0.3),
            Some((LevelKey::new(Side::Buy, 0.3), 3.0))
        );
        assert_eq!(
            book.next_crossed_level(Side::Buy, 0.7),
            Some((LevelKey::new(Side::Sell, 0.7), 5.0))
        );
    }

    #[test]
    fn quiet_redraw_restores_consumed_ranges_after_a_partial_depth_loss() {
        let mut book = LevelBook::new(LevelFeed::default());
        let mut state = crate::simulator::pendle_amm::PendleAmmState::default();
        let best = LevelKey::new(Side::Buy, 0.4);
        let next = LevelKey::new(Side::Buy, 0.3);
        book.apply_image(&image(&[(0.4, 5.0), (0.3, 5.0)], &[]));
        book.aggress(best, 3.0);
        book.aggress(next, 4.0);
        // Only the first six units are visible. One of the four consumed
        // units at the second bid remains visible inside the merged bid.
        state.apply_curve_reprice(
            &mut book,
            1,
            &[
                BookUpdate::new(1, Side::Buy, 0.4, 5.0, 6.0),
                BookUpdate::new(1, Side::Buy, 0.3, 5.0, 0.0),
            ],
            1,
            crate::simulator::pendle_amm::CurveChange::Scale(1.0),
        );
        assert_eq!(book.aggressed_at(best), 4.0);
        book.aggress(best, 1.0);
        state.record_fill(Side::Buy, 1.0);
        state.apply_curve_reprice(
            &mut book,
            2,
            &[
                BookUpdate::new(2, Side::Buy, 0.4, 6.0, 5.0),
                BookUpdate::new(2, Side::Buy, 0.3, 0.0, 5.0),
            ],
            2,
            crate::simulator::pendle_amm::CurveChange::Scale(1.0),
        );
        assert_eq!(book.aggressed_at(best), 4.0);
        assert_eq!(book.aggressed_at(next), 4.0);
    }

    #[test]
    fn aggressed_quantity_stays_taken_until_the_level_shrinks_below_it() {
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(&[], &[(101.0, 3.0), (102.0, 5.0)]));
        book.aggress(LevelKey::new(Side::Sell, 101.0), 3.0);
        assert_eq!(
            book.next_crossed_level(Side::Buy, 102.0),
            Some((LevelKey::new(Side::Sell, 102.0), 5.0))
        );
        assert_eq!(
            book.crossed_liquidity(Side::Buy, 101.0),
            Some(CrossedRealLiquidity::SimulatedOnly)
        );
        // The venue's level shrank to 1: only that much of ours is left to
        // take off it, and none of it is available.
        book.apply_image(&image(&[], &[(101.0, 1.0)]));
        assert_eq!(book.next_crossed_level(Side::Buy, 101.0), None);
        // It grew back: the new quantity is real.
        book.apply_image(&image(&[], &[(101.0, 4.0)]));
        assert_eq!(
            book.next_crossed_level(Side::Buy, 101.0),
            Some((LevelKey::new(Side::Sell, 101.0), 3.0))
        );
    }

    #[test]
    fn a_trade_takes_the_levels_it_printed_through_until_the_next_image() {
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(
            &[(99.0, 1.0)],
            &[(101.0, 0.5), (102.0, 2.0), (103.0, 4.0)],
        ));
        book.apply_trade(0, Side::Sell, 102.0, 0.5, None);
        let ask = |book: &LevelBook, price| book.visible_quantity(LevelKey::new(Side::Sell, price));
        assert_eq!(ask(&book, 101.0), Some(0.0));
        assert_eq!(ask(&book, 102.0), Some(1.5));
        assert_eq!(ask(&book, 103.0), Some(4.0));
        assert_eq!(book.crossed_liquidity(Side::Buy, 101.5), None);
        book.apply_trade(0, Side::Sell, 102.0, 1.5, None);
        assert_eq!(ask(&book, 102.0), Some(0.0));
        book.apply_image(&image(&[(99.0, 1.0)], &[(101.0, 0.5)]));
        assert_eq!(ask(&book, 101.0), Some(0.5));
    }

    /// An image reaches only so deep, so a level it no longer covers did not
    /// empty: it is out of view, and holds what it last showed less the
    /// trades since. One the image still covers and leaves out did empty.
    #[test]
    fn a_level_past_the_edge_of_an_image_keeps_what_it_held() {
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(
            &[(99.0, 1.0), (98.0, 2.0)],
            &[(101.0, 3.0), (102.0, 4.0)],
        ));
        book.apply_trade(0, Side::Sell, 102.0, 1.0, None);
        // The touch moves up, taking 98 and 101 past the image's edges.
        book.apply_image(&image(&[(100.0, 5.0), (99.0, 1.0)], &[(102.0, 3.0)]));
        let bid = |book: &LevelBook, price| book.visible_quantity(LevelKey::new(Side::Buy, price));
        let ask = |book: &LevelBook, price| book.visible_quantity(LevelKey::new(Side::Sell, price));
        assert_eq!(bid(&book, 98.0), Some(2.0), "past the edge, so still 2");
        assert_eq!(ask(&book, 102.0), Some(3.0), "covered, so the image wins");
        // 103 was never shown, so it stays out of view rather than empty.
        assert_eq!(ask(&book, 103.0), None);
        // The level comes back into view empty: the image covers it now.
        book.apply_image(&image(&[(99.0, 1.0), (97.0, 6.0)], &[(102.0, 3.0)]));
        assert_eq!(bid(&book, 98.0), Some(0.0));
    }

    /// Nor is a level past the edge a drop on a venue whose book leads its
    /// trades. Counted as one, a trade there would read as already shown and
    /// move neither the levels it printed through nor an order of ours.
    #[test]
    fn a_level_past_the_edge_of_an_image_is_not_a_drop() {
        let mut book = LevelBook::new(LEADING_IMAGES);
        let bids = |bids: &[(f64, f64)]| {
            BookSnapshot::new(
                NS_PER_MS,
                "HYPERLIQUID.BTCUSDCP",
                bids.iter()
                    .map(|(price, quantity)| FeedBookLevel::aggregate(*price, *quantity))
                    .collect::<Vec<_>>(),
                vec![FeedBookLevel::aggregate(105.0, 1.0)],
            )
        };
        book.apply_image(&bids(&[(100.0, 5.0), (99.0, 7.0)]));
        // The touch moves up, so 99 leaves the image untouched.
        book.apply_image(&bids(&[(101.0, 3.0), (100.0, 5.0)]));
        let key = LevelKey::new(Side::Buy, 99.0);
        assert_eq!(book.take_shown_drop(NS_PER_MS, key, 7.0, None).0, 0.0);
    }

    /// What a trade took from a level stays taken while the level is out of
    /// view: an image that no longer reaches it has not shown it refilled.
    #[test]
    fn a_trade_through_a_level_holds_past_the_edge_of_a_later_image() {
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(&[], &[(101.0, 3.0), (102.0, 4.0), (103.0, 5.0)]));
        book.apply_trade(0, Side::Sell, 102.0, 4.0, None);
        book.apply_image(&image(&[], &[(100.0, 1.0)]));
        let ask = |price| book.visible_quantity(LevelKey::new(Side::Sell, price));
        assert_eq!(ask(101.0), None, "printed through, and out of view");
        assert_eq!(ask(102.0), None, "traded out, and out of view");
        assert_eq!(ask(103.0), Some(5.0), "untouched past the edge");
    }

    /// A level in both the last image and the new one dropped once, however
    /// many of them hold it. Counted twice, a trade of 10 would read as all
    /// drop, and the 4 of it the book has not shown would move nothing.
    #[test]
    fn a_drop_between_two_images_is_counted_once() {
        let mut book = LevelBook::new(LEADING_IMAGES);
        let bid_image = |timestamp, quantity| {
            BookSnapshot::new(
                timestamp,
                "HYPERLIQUID.BTCUSDCP",
                vec![FeedBookLevel::aggregate(100.0, quantity)],
                vec![FeedBookLevel::aggregate(101.0, 1.0)],
            )
        };
        book.apply_image(&bid_image(0, 12.0));
        book.apply_image(&bid_image(NS_PER_MS, 6.0));
        let key = LevelKey::new(Side::Buy, 100.0);
        assert_eq!(book.take_shown_drop(NS_PER_MS, key, 10.0, None).0, 6.0);
    }

    /// A level a crossing change proves stale takes what our orders took
    /// from it with it, as a level a change empties does.
    #[test]
    fn a_stale_level_takes_the_quantity_our_orders_aggressed() {
        let change = |side, price, quantity| BookUpdate::new(0, side, price, 0.0, quantity);
        let mut book = LevelBook::new(CHANGES);
        book.apply_changes(0, &[change(Side::Sell, 101.0, 2.0)]);
        book.aggress(LevelKey::new(Side::Sell, 101.0), 0.5);
        assert_eq!(
            book.next_crossed_level(Side::Buy, 101.0),
            Some((LevelKey::new(Side::Sell, 101.0), 1.5))
        );
        // A bid resting above the ask proves the ask is gone.
        book.apply_changes(NS_PER_MS, &[change(Side::Buy, 101.5, 1.0)]);
        assert_eq!(book.next_crossed_level(Side::Buy, 101.0), None);
        // It comes back: the new quantity is real, none of it ours.
        book.apply_changes(2 * NS_PER_MS, &[change(Side::Sell, 101.0, 2.0)]);
        assert_eq!(
            book.next_crossed_level(Side::Buy, 101.0),
            Some((LevelKey::new(Side::Sell, 101.0), 2.0))
        );
    }

    /// A Binance diff-depth recording sends changes and a whole-book image
    /// each minute. Once a change has come, a trade no change showed within
    /// `TRADE_SHOWN_WITHIN_NS` was already in the book, and an image is the
    /// whole book: a level it leaves out is empty, not past its edge.
    #[test]
    fn an_image_feed_that_sends_changes_reads_as_changes() {
        let change = |side, price, quantity| BookUpdate::new(0, side, price, 0.0, quantity);
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(&[], &[(101.0, 3.0), (102.0, 4.0), (103.0, 5.0)]));
        book.apply_changes(0, &[change(Side::Sell, 101.0, 2.0)]);
        assert!(!book.feed().images);
        book.apply_trade(NS_PER_MS, Side::Sell, 102.0, 1.0, None);
        let ask = |book: &LevelBook, price| book.visible_quantity(LevelKey::new(Side::Sell, price));
        assert_eq!(ask(&book, 102.0), Some(3.0));
        book.apply_changes(
            NS_PER_MS + TRADE_SHOWN_WITHIN_NS + 1,
            &[change(Side::Buy, 100.0, 1.0)],
        );
        assert_eq!(ask(&book, 102.0), Some(4.0), "no change showed the trade");
        book.apply_image(&image(&[(100.0, 1.0)], &[(101.0, 2.0)]));
        assert_eq!(ask(&book, 102.0), None);
        assert_eq!(ask(&book, 103.0), None, "left out of a whole-book image");
    }

    #[test]
    fn a_seller_crosses_the_highest_bid_first() {
        let mut book = LevelBook::new(IMAGES);
        book.apply_image(&image(&[(100.0, 1.0), (99.0, 2.0)], &[]));
        assert_eq!(
            book.next_crossed_level(Side::Sell, 99.0),
            Some((LevelKey::new(Side::Buy, 100.0), 1.0))
        );
        assert_eq!(book.crossed_liquidity(Side::Sell, 100.5), None);
    }

    #[test]
    fn power_model_characterization_boundary_and_scale_cases() {
        // Empty level: ahead stays 0.
        let mut empty = in_view(0.0, 0.0);
        empty.on_level(0.0, POWER, None);
        assert_eq!(empty, in_view(0.0, 0.0));

        // Zero ahead: cancellations never make ahead negative.
        let mut front = in_view(0.0, 100.0);
        front.on_level(40.0, POWER, None);
        assert_eq!(front, in_view(0.0, 40.0));

        // Entire level canceled: ahead drops to 0.
        let mut wiped = in_view(30.0, 100.0);
        wiped.on_level(0.0, POWER, None);
        assert_eq!(wiped, in_view(0.0, 0.0));

        // Scale invariance: multiplying all quantities by 1e6 or 1e-6 preserves relative ahead.
        for scale in [1e-6, 1.0, 1e6] {
            let mut pos = in_view(40.0 * scale, 100.0 * scale);
            pos.on_level(70.0 * scale, POWER, None);
            // share = 0.4^2 = 0.16; canceled = 30; ahead_next = 40 - 4.8 = 35.2
            let expected = 35.2 * scale;
            assert!(
                (pos.ahead().unwrap() - expected).abs() <= 1e-9 * scale,
                "scale={scale} got={:?} expected={expected}",
                pos.ahead()
            );
        }

        // Uniform exponent k=1 spreads cancels proportionally.
        let mut linear = in_view(40.0, 100.0);
        linear.on_level(70.0, power(1.0), None);
        assert!((linear.ahead().unwrap() - 28.0).abs() < 1e-12);
    }

    fn bid_image(at: Timestamp, qty: f64) -> BookSnapshot {
        BookSnapshot::new(
            at,
            "HYPERLIQUID.BTCUSDCP",
            vec![FeedBookLevel::aggregate(100.0, qty)],
            vec![FeedBookLevel::aggregate(101.0, 1.0)],
        )
    }

    #[test]
    fn power_model_characterization_book_lead_restores_provisional_cancel() {
        let mut pos = in_view(40.0, 100.0);
        // Book drops by 20 before the trade arrives: provisional cancel takes 20 * 0.4^2 = 3.2 ahead.
        let mut book = LevelBook::new(LEADING_IMAGES);
        let key = LevelKey::new(Side::Buy, 100.0);
        book.apply_image(&bid_image(0, 100.0));
        book.apply_image(&bid_image(NS_PER_MS, 80.0));
        pos.on_level(80.0, POWER, book.pending_drop(key, None, NS_PER_MS));
        assert!((pos.ahead().unwrap() - 36.8).abs() < 1e-12);
        // Matching trade of 20 arrives within book_lead_ns: restores 3.2 and takes 20 from front -> 20.0.
        let (shown, matched) = book.take_shown_drop(2 * NS_PER_MS, key, 20.0, None);
        assert_eq!(shown, 20.0);
        let reached = pos.on_trade(shown, Some(matched.unwrap()));
        assert_eq!(reached, 0.0);
        assert!((pos.ahead().unwrap() - 20.0).abs() < 1e-12);
    }

    #[test]
    fn risk_averse_model_cancels_behind_first_and_clamps_to_remaining_depth() {
        // 40 ahead, 60 behind (level=100). Cancel 30 <= 60 behind -> ahead stays 40.
        let mut pos = in_view(40.0, 100.0);
        pos.on_level(70.0, LevelQueueModel::RiskAverse, None);
        assert_eq!(pos.ahead(), Some(40.0));

        // Cancel another 50 (level 70 -> 20): 30 behind exhausted, 20 taken from ahead -> 20.
        pos.on_level(20.0, LevelQueueModel::RiskAverse, None);
        assert_eq!(pos.ahead(), Some(20.0));

        // Empty level -> ahead drops to 0.
        pos.on_level(0.0, LevelQueueModel::RiskAverse, None);
        assert_eq!(pos.ahead(), Some(0.0));

        // Book-lead reconciliation: drop of 20 with 60 behind leaves ahead=40,
        // then matching trade of 20 takes from front -> ahead=20.
        let mut leading = in_view(40.0, 100.0);
        let mut book = LevelBook::new(LEADING_IMAGES);
        let key = LevelKey::new(Side::Buy, 100.0);
        book.apply_image(&bid_image(0, 100.0));
        book.apply_image(&bid_image(NS_PER_MS, 80.0));
        leading.on_level(
            80.0,
            LevelQueueModel::RiskAverse,
            book.pending_drop(key, None, NS_PER_MS),
        );
        assert_eq!(leading.ahead(), Some(40.0));
        let (shown, matched) = book.take_shown_drop(2 * NS_PER_MS, key, 20.0, None);
        assert_eq!(shown, 20.0);
        let reached = leading.on_trade(shown, Some(matched.unwrap()));
        assert_eq!(reached, 0.0);
        assert_eq!(leading.ahead(), Some(20.0));
    }

    #[test]
    fn risk_averse_preserves_multi_order_fifo_across_cancels_and_joins() {
        // Two resting orders at the same price with different join histories:
        // RiskAverse always satisfies ahead_1 <= ahead_2 even across JoinsBehind
        // 1%-tolerance matches and arbitrary cancel sizes.
        let mut o1 = LevelQueuePosition::joining(Some(40.0));
        o1.on_level(60.0, LevelQueueModel::RiskAverse, None);
        let mut o2 = LevelQueuePosition::joining(Some(60.0));
        for (ts, qty) in [(2, 100.0), (3, 30.0), (4, 80.0), (5, 25.0), (6, 0.0)] {
            o1.on_level(qty, LevelQueueModel::RiskAverse, None);
            o2.on_level(qty, LevelQueueModel::RiskAverse, None);
            assert!(
                o1.ahead().unwrap() <= o2.ahead().unwrap() + 1e-12,
                "ts={ts} qty={qty} o1={:?} o2={:?}",
                o1.ahead(),
                o2.ahead()
            );
        }
    }

    #[test]
    fn randomized_level_queue_invariants_hold_for_all_models() {
        // Deterministic LCG for reproducible randomized fuzzing across all models & exponents.
        struct Lcg(u64);
        impl Lcg {
            fn next_u64(&mut self) -> u64 {
                self.0 = self
                    .0
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                self.0
            }
            fn next_f64(&mut self) -> f64 {
                ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
            }
        }
        let mut rng = Lcg(0x5EED_CAFE_1234_5678);

        let models = [
            power(0.5),
            power(1.0),
            power(2.0),
            power(5.0),
            LevelQueueModel::RiskAverse,
        ];

        for model in models {
            for trial in 0..50 {
                let init_qty = 0.001 + rng.next_f64() * 1000.0;
                let mut pos = LevelQueuePosition::joining(Some(init_qty));
                let mut ts = 0u64;
                let feed = if trial % 2 == 0 {
                    CHANGES
                } else {
                    LEADING_IMAGES
                };
                let mut book = LevelBook::new(feed);
                let key = LevelKey::new(Side::Buy, 100.0);
                book.apply_image(&bid_image(0, init_qty));
                for _step in 0..60 {
                    ts += (rng.next_u64() % 10) * NS_PER_MS;
                    let prev_ahead = pos.ahead().unwrap();
                    let action = rng.next_u64() >> 62;
                    if action == 0 {
                        // Trade (exercise shown > 0 on book-leading feeds)
                        let qty = rng.next_f64() * 50.0;
                        let (shown, matched) = book.take_shown_drop(ts, key, qty, None);
                        let mut reached = pos.on_trade(shown, matched);
                        if qty > shown {
                            book.apply_trade(ts, Side::Buy, 100.0, qty - shown, None);
                            reached += pos.on_trade(qty - shown, None);
                        }
                        let new_ahead = pos.ahead().unwrap();
                        assert!(reached >= 0.0 && reached.is_finite());
                        // Restoring a provisional cancel can only move ahead by at most `shown`
                        // before subtracting `shown`, so `new_ahead <= prev_ahead` still holds.
                        assert!(new_ahead >= 0.0 && new_ahead <= prev_ahead + 1e-9);
                    } else {
                        // Level update (rise, partial cancel, or wipe)
                        let new_qty = if action == 1 {
                            0.0
                        } else {
                            rng.next_f64() * 1200.0
                        };
                        book.apply_image(&bid_image(ts, new_qty));
                        pos.on_level(new_qty, model, book.pending_drop(key, None, ts));
                        let new_ahead = pos.ahead().unwrap();
                        assert!(
                            new_ahead.is_finite()
                                && new_ahead >= 0.0
                                && new_ahead <= new_qty + 1e-9
                                && new_ahead <= prev_ahead + 1e-9,
                            "model={model:?} prev={prev_ahead} new={new_ahead} qty={new_qty}"
                        );
                    }
                }
            }
        }
    }
}
