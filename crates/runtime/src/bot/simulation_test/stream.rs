//! Per-venue live-stream encoding: turns the simulated market's full public
//! books into the updates each venue's real recorder publishes on NATS.
//!
//! Stream behavior is derived from [`SourceExchange`]'s capability methods
//! (`is_order_by_order`, `is_onchain`, `feed_waits_for_a_snapshot`) plus the
//! small set of venue stream traits they do not encode:
//! - Order-by-order venues (`is_order_by_order`, e.g. `KURU1`, `KURU2`,
//!   `Crystal`, `AftermathPerps`, Databento MBO) send a recorder `BookSnapshot`
//!   carrying each resting order on start, on recorder restart, and every round
//!   UTC minute, with per-order updates between.
//! - All-snapshot venues (`Hyperliquid`, `HelloTrade`, `PENDLELOB`, `QFEX`, `Upbit`, and
//!   unknown venues) send a venue `BookSnapshot` on every book event.
//! - Level-delta venues send an initial snapshot on start and on recorder
//!   restart, followed by `BookDelta` level replacements. Venues with periodic
//!   snapshots (`feed_waits_for_a_snapshot` or `Bybit`) also emit a snapshot
//!   every round UTC minute; on-chain AMM/CLMM venues tag both initial and
//!   periodic snapshots as recorder snapshots, and `Binance` tags its periodic
//!   minute image as a recorder snapshot.

use super::market::Book;
use monte_core::{InstrumentId, OrderId, Side};
use monte_engine::{
    BookSnapshot, CrystalTradeOrderUpdate, Kuru2TradeOrderUpdate, MarketDataUpdate, SourceExchange,
};
use monte_feed::{BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate};
use monte_market_data::live_publish::{
    LiveBookLevel, LiveMarketDataUpdate, LiveSide, live_updates_from_market_data_updates,
};
use std::collections::BTreeMap;

/// Round UTC minute cadence for periodic book snapshots, matching production
/// recorders.
const MINUTE_NS: u64 = 60_000_000_000;

/// Wire updates produced for one simulated public book event.
pub(super) struct EncodedBook {
    pub(super) updates: Vec<LiveMarketDataUpdate>,
    /// Whether `updates` is an initial or post-restart session snapshot on a
    /// stateful (non-all-snapshot) stream.
    pub(super) is_initial_snapshot: bool,
    /// Separate round-UTC-minute snapshot envelope, when the book event crosses
    /// a minute boundary on a periodic-snapshot stream.
    pub(super) minute_snapshot: Option<Vec<LiveMarketDataUpdate>>,
}

/// One instrument's authoritative book inside its simulated recorder, used to
/// diff incremental updates and emit periodic snapshots.
pub(super) struct RecorderStream {
    state: StreamState,
    /// UTC minute (`at_ns / MINUTE_NS`) of the last snapshot in this recorder
    /// session; `None` until the session's initial snapshot is emitted.
    last_snapshot_minute: Option<u64>,
}

enum StreamState {
    AllSnapshots,
    Levels {
        trades_lead: bool,
        periodic: bool,
        initial_recorder_snapshot: bool,
        periodic_recorder_snapshot: bool,
        bids: BTreeMap<u64, (f64, f64)>,
        asks: BTreeMap<u64, (f64, f64)>,
    },
    Orders {
        bids: BTreeMap<u64, (f64, OrderId, f64)>,
        asks: BTreeMap<u64, (f64, OrderId, f64)>,
        next_order_id: u64,
    },
}

impl RecorderStream {
    pub(super) fn for_instrument(instrument: &str) -> Self {
        let exchange = SourceExchange::from_instrument(&InstrumentId::from(instrument));
        let state = if exchange.is_order_by_order() {
            StreamState::Orders {
                bids: BTreeMap::new(),
                asks: BTreeMap::new(),
                next_order_id: 1,
            }
        } else if matches!(
            exchange,
            SourceExchange::Hyperliquid
                | SourceExchange::HelloTrade
                | SourceExchange::PendleLob
                | SourceExchange::Ondo
                | SourceExchange::Gum
                | SourceExchange::Qfex
                | SourceExchange::Upbit
                | SourceExchange::Other(_)
        ) {
            StreamState::AllSnapshots
        } else {
            StreamState::Levels {
                trades_lead: exchange.trades_lead_the_book(),
                periodic: exchange.feed_waits_for_a_snapshot()
                    || matches!(exchange, SourceExchange::Bybit),
                initial_recorder_snapshot: exchange.is_onchain(),
                periodic_recorder_snapshot: exchange.is_onchain()
                    || matches!(exchange, SourceExchange::Binance),
                bids: BTreeMap::new(),
                asks: BTreeMap::new(),
            }
        };
        Self {
            state,
            last_snapshot_minute: None,
        }
    }

    pub(super) fn is_stateful(&self) -> bool {
        !matches!(self.state, StreamState::AllSnapshots)
    }

    /// Clear session book state on a recorder restart so the next book event
    /// emits a fresh snapshot.
    pub(super) fn reset(&mut self) {
        self.last_snapshot_minute = None;
        match &mut self.state {
            StreamState::AllSnapshots => {}
            StreamState::Levels { bids, asks, .. } => {
                bids.clear();
                asks.clear();
            }
            StreamState::Orders { bids, asks, .. } => {
                bids.clear();
                asks.clear();
            }
        }
    }

    /// A tracked maker fill and its public trade form one atomic update.
    /// A crossed fault can leave no maker at the true execution price.
    pub(super) fn maker_fill(
        &mut self,
        instrument: &str,
        at_ns: u64,
        taker_side: Side,
        price: f64,
        filled_size: f64,
    ) -> Option<MarketDataUpdate> {
        let StreamState::Orders { bids, asks, .. } = &mut self.state else {
            return None;
        };
        let exchange = SourceExchange::from_instrument(&InstrumentId::from(instrument));
        if !super::market::reports_maker_fill(&exchange) {
            return None;
        }
        let (maker_side, orders) = match taker_side {
            Side::Buy => (Side::Sell, asks),
            Side::Sell => (Side::Buy, bids),
        };
        let key = price.to_bits();
        let (_, id, size) = orders.get_mut(&key)?;
        let old_size = *size;
        // The market draws quantities to hundredths. Use the same grid for
        // the remaining order so the next diff sees only real changes.
        let remaining_size = ((old_size - filled_size) * 100.0).round().max(0.0) / 100.0;
        let order_id = id.as_str().parse().expect("numeric simulated order id");
        let order_book_update = order_book_update(
            at_ns,
            maker_side,
            price,
            old_size,
            remaining_size,
            id.clone(),
        );
        if remaining_size == 0.0 {
            orders.remove(&key);
        } else {
            *size = remaining_size;
        }
        let trade_update = TradeUpdate::new(at_ns, taker_side, price, filled_size);
        let price_raw = (price / super::plan::TICK_SIZE).round() as u64;
        let filled_size_raw = (filled_size * 100.0).round() as u128;
        let remaining_size_raw = (remaining_size * 100.0).round() as u128;
        let notional = price * filled_size;
        Some(match exchange {
            SourceExchange::Kuru2 => MarketDataUpdate::kuru2_trade_order(
                instrument,
                Kuru2TradeOrderUpdate {
                    order_book_update,
                    trade_update,
                    trade_id: at_ns,
                    order_id,
                    maker_account_id: 1,
                    taker_account_id: 2,
                    maker_side,
                    taker_side,
                    price_raw,
                    price,
                    filled_size_raw,
                    filled_size,
                    remaining_size_raw,
                    remaining_size,
                    notional,
                    maker_fee_pps: 0,
                    maker_fee_quote: 0.0,
                },
            ),
            SourceExchange::Crystal => MarketDataUpdate::crystal_maker_order_filled(
                instrument,
                CrystalTradeOrderUpdate {
                    order_book_update,
                    trade_update,
                    order_id,
                    maker: "simulated-maker".into(),
                    maker_side,
                    taker_side,
                    price_raw: price_raw.into(),
                    price,
                    filled_size_raw,
                    filled_size,
                    remaining_size_raw,
                    remaining_size,
                    notional,
                    received_size_raw: None,
                    fee_quote: None,
                },
            ),
            _ => unreachable!("only venues with maker fills"),
        })
    }

    /// A leading trade can clear better prices and reduce the level it hit.
    /// Force an absolute replacement for each affected level on the next
    /// book, even if replenished to its old quantity. Keep the keys so we
    /// still emit deletions when a level really disappears.
    pub(super) fn note_trade(&mut self, side: Side, price: f64) {
        if let StreamState::Levels {
            trades_lead: true,
            bids,
            asks,
            ..
        } = &mut self.state
        {
            for (p, qty) in bids.values_mut() {
                if *p > price || (*p == price && side == Side::Sell) {
                    *qty = 0.0;
                }
            }
            for (p, qty) in asks.values_mut() {
                if *p < price || (*p == price && side == Side::Buy) {
                    *qty = 0.0;
                }
            }
        }
    }

    /// Turn a full public book into this recorder's wire updates, plus an
    /// optional separate minute-boundary snapshot envelope.
    pub(super) fn encode_book(&mut self, instrument: &str, book: &Book, at_ns: u64) -> EncodedBook {
        let minute = at_ns / MINUTE_NS;
        match &mut self.state {
            StreamState::AllSnapshots => EncodedBook {
                updates: vec![flat_book_snapshot(book)],
                is_initial_snapshot: false,
                minute_snapshot: None,
            },
            StreamState::Levels {
                periodic,
                initial_recorder_snapshot,
                periodic_recorder_snapshot,
                bids,
                asks,
                ..
            } => {
                if self.last_snapshot_minute.is_none() {
                    *bids = level_map(&book.bids);
                    *asks = level_map(&book.asks);
                    self.last_snapshot_minute = Some(minute);
                    return EncodedBook {
                        updates: vec![level_snapshot(
                            instrument,
                            book,
                            at_ns,
                            *initial_recorder_snapshot,
                        )],
                        is_initial_snapshot: true,
                        minute_snapshot: None,
                    };
                }
                let mut deltas = Vec::new();
                diff_level_side(Side::Buy, bids, &book.bids, &mut deltas);
                diff_level_side(Side::Sell, asks, &book.asks, &mut deltas);
                let minute_snapshot = (*periodic && self.last_snapshot_minute != Some(minute))
                    .then(|| {
                        self.last_snapshot_minute = Some(minute);
                        vec![level_snapshot(
                            instrument,
                            book,
                            at_ns,
                            *periodic_recorder_snapshot,
                        )]
                    });
                EncodedBook {
                    updates: deltas,
                    is_initial_snapshot: false,
                    minute_snapshot,
                }
            }
            StreamState::Orders {
                bids,
                asks,
                next_order_id,
            } => {
                if self.last_snapshot_minute.is_none() {
                    *bids = seed_order_side(&book.bids, next_order_id);
                    *asks = seed_order_side(&book.asks, next_order_id);
                    self.last_snapshot_minute = Some(minute);
                    return EncodedBook {
                        updates: vec![recorder_order_snapshot(instrument, bids, asks, at_ns)],
                        is_initial_snapshot: true,
                        minute_snapshot: None,
                    };
                }
                let mut diff = OrderDiff::default();
                diff.apply_side(
                    instrument,
                    at_ns,
                    Side::Buy,
                    bids,
                    &book.bids,
                    next_order_id,
                );
                diff.apply_side(
                    instrument,
                    at_ns,
                    Side::Sell,
                    asks,
                    &book.asks,
                    next_order_id,
                );
                let minute_snapshot = (self.last_snapshot_minute != Some(minute)).then(|| {
                    self.last_snapshot_minute = Some(minute);
                    vec![recorder_order_snapshot(instrument, bids, asks, at_ns)]
                });
                EncodedBook {
                    updates: live_updates_from_market_data_updates(diff.into_updates()),
                    is_initial_snapshot: false,
                    minute_snapshot,
                }
            }
        }
    }
}

fn flat_book_snapshot(book: &Book) -> LiveMarketDataUpdate {
    let levels = |levels: &[(f64, f64)]| {
        levels
            .iter()
            .map(|&(price, quantity)| LiveBookLevel::new(price, quantity))
            .collect()
    };
    LiveMarketDataUpdate::BookSnapshot {
        bids: levels(&book.bids),
        asks: levels(&book.asks),
    }
}

fn recorder_snapshot(
    at_ns: u64,
    instrument: &str,
    bids: Vec<FeedBookLevel>,
    asks: Vec<FeedBookLevel>,
) -> LiveMarketDataUpdate {
    LiveMarketDataUpdate::Update(Box::new(MarketDataUpdate::recorder_book_snapshot(
        BookSnapshot::new(at_ns, instrument, bids, asks),
    )))
}

fn level_snapshot(
    instrument: &str,
    book: &Book,
    at_ns: u64,
    recorder: bool,
) -> LiveMarketDataUpdate {
    if recorder {
        let levels = |levels: &[(f64, f64)]| {
            levels
                .iter()
                .map(|&(price, quantity)| FeedBookLevel::aggregate(price, quantity))
                .collect()
        };
        recorder_snapshot(at_ns, instrument, levels(&book.bids), levels(&book.asks))
    } else {
        flat_book_snapshot(book)
    }
}

fn level_map(levels: &[(f64, f64)]) -> BTreeMap<u64, (f64, f64)> {
    levels
        .iter()
        .map(|&(price, quantity)| (price.to_bits(), (price, quantity)))
        .collect()
}

fn diff_level_side(
    side: Side,
    current: &mut BTreeMap<u64, (f64, f64)>,
    next_levels: &[(f64, f64)],
    out: &mut Vec<LiveMarketDataUpdate>,
) {
    let next = level_map(next_levels);
    let live_side = LiveSide::from(side);
    for (bits, &(price, _)) in current.iter() {
        if !next.contains_key(bits) {
            out.push(LiveMarketDataUpdate::BookDelta {
                side: live_side,
                price,
                qty_before: None,
                qty_after: 0.0,
                level: None,
            });
        }
    }
    for (bits, &(price, new_qty)) in &next {
        if current.get(bits).map(|(_, qty)| *qty) != Some(new_qty) {
            out.push(LiveMarketDataUpdate::BookDelta {
                side: live_side,
                price,
                qty_before: None,
                qty_after: new_qty,
                level: None,
            });
        }
    }
    *current = next;
}

fn alloc_order_id(next_order_id: &mut u64) -> OrderId {
    let id = *next_order_id;
    *next_order_id += 1;
    OrderId::from(id.to_string())
}

fn seed_order_side(
    levels: &[(f64, f64)],
    next_order_id: &mut u64,
) -> BTreeMap<u64, (f64, OrderId, f64)> {
    levels
        .iter()
        .map(|&(price, quantity)| {
            let id = alloc_order_id(next_order_id);
            (price.to_bits(), (price, id, quantity))
        })
        .collect()
}

fn recorder_order_snapshot(
    instrument: &str,
    bids: &BTreeMap<u64, (f64, OrderId, f64)>,
    asks: &BTreeMap<u64, (f64, OrderId, f64)>,
    at_ns: u64,
) -> LiveMarketDataUpdate {
    let to_level = |(price, id, qty): &(f64, OrderId, f64)| {
        FeedBookLevel::new(*price, vec![BookOrder::new(id.clone(), *qty)])
    };
    let bid_levels = bids.values().rev().map(to_level).collect();
    let ask_levels = asks.values().map(to_level).collect();
    recorder_snapshot(at_ns, instrument, bid_levels, ask_levels)
}

fn order_book_update(
    at_ns: u64,
    side: Side,
    price: f64,
    old_qty: f64,
    new_qty: f64,
    order_id: OrderId,
) -> OrderBookUpdate {
    OrderBookUpdate::new(
        BookUpdate::new(at_ns, side, price, old_qty, new_qty),
        order_id,
        new_qty,
    )
}

#[derive(Default)]
struct OrderDiff {
    cancels: Vec<MarketDataUpdate>,
    changes: Vec<MarketDataUpdate>,
    adds: Vec<MarketDataUpdate>,
}

impl OrderDiff {
    fn apply_side(
        &mut self,
        instrument: &str,
        at_ns: u64,
        side: Side,
        current: &mut BTreeMap<u64, (f64, OrderId, f64)>,
        next_levels: &[(f64, f64)],
        next_order_id: &mut u64,
    ) {
        let next = level_map(next_levels);
        for (bits, (price, order_id, old_qty)) in current.iter() {
            if !next.contains_key(bits) {
                self.cancels.push(MarketDataUpdate::order_canceled(
                    instrument,
                    order_book_update(at_ns, side, *price, *old_qty, 0.0, order_id.clone()),
                ));
            }
        }
        let mut updated = BTreeMap::new();
        for (bits, (price, new_qty)) in next {
            if let Some((_, order_id, old_qty)) = current.get(&bits) {
                if *old_qty != new_qty {
                    self.changes.push(MarketDataUpdate::order_changed(
                        instrument,
                        order_book_update(at_ns, side, price, *old_qty, new_qty, order_id.clone()),
                    ));
                }
                updated.insert(bits, (price, order_id.clone(), new_qty));
            } else {
                let id = alloc_order_id(next_order_id);
                self.adds.push(MarketDataUpdate::order_added(
                    instrument,
                    order_book_update(at_ns, side, price, 0.0, new_qty, id.clone()),
                ));
                updated.insert(bits, (price, id, new_qty));
            }
        }
        *current = updated;
    }

    /// Cancels run before adds so a moving touch never crosses a resting order
    /// from the previous book.
    fn into_updates(self) -> Vec<MarketDataUpdate> {
        let mut updates =
            Vec::with_capacity(self.cancels.len() + self.changes.len() + self.adds.len());
        updates.extend(self.cancels);
        updates.extend(self.changes);
        updates.extend(self.adds);
        updates
    }
}
