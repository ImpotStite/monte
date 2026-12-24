//! What the simulator does with a level venue's book messages and trades.
//! See `docs/concepts/simulator-fill-model/level-venues.md`.

use super::pendle_amm::CurveChange;
use super::pendle_lob::{PendleLobKind, PendleLobState};
use super::{LevelKey, LevelQueuePosition, OrderBookExchangeSimulator, QueueModel};
use crate::util::{QTY_EPSILON, limit_price_crosses_resting};
use monte_core::{InternalOrderId, Side, Timestamp};
use monte_engine::BookSnapshot;
use monte_execution::FillLiquidity;
use monte_feed::BookUpdate;

/// Convert a fee-inclusive CLMM book or swap price to its pre-fee pool price.
///
/// Recorded `UNIV3`/`UNIV4` books and trades are net of the pool fee:
/// `bid_book = pool_price * (1 - fee)` and `ask_book = pool_price / (1 - fee)`.
/// De-grossing them into pre-fee pool prices lets `QueueModel::Clmm` match
/// resting limits (which live `ClmmExecutionVenue` places at pre-fee pool
/// ticks) and pay the `-fee` maker rebate exactly once without double-counting.
pub(super) fn clmm_degross_price(book_side: Side, price: f64, fee: f64) -> f64 {
    if fee <= 0.0 {
        return price;
    }
    match book_side {
        Side::Buy => price / (1.0 - fee),
        Side::Sell => price * (1.0 - fee),
    }
}

impl OrderBookExchangeSimulator {
    pub(super) fn clmm_fee_rate(&self) -> f64 {
        (self.config.fees.taker_bps() / 10_000.0).clamp(0.0, 0.9999)
    }

    /// A level venue's book image: each order of ours updates its place in
    /// its own level's queue. Levels without one are not looked at.
    pub(super) fn apply_level_image(
        &mut self,
        snapshot: &BookSnapshot,
        origin: monte_feed::GenericSourceEventType,
        curve_timestamp_ns: Option<Timestamp>,
        batch: Option<u64>,
    ) {
        use monte_feed::GenericSourceEventType::{EmptyBookSeed, RecorderBookSnapshot};
        let recorder = origin == RecorderBookSnapshot;
        if matches!(
            self.queue_model,
            QueueModel::Levels(_) | QueueModel::PendleLob(_) | QueueModel::PendleAmm(_)
        ) && !matches!(origin, RecorderBookSnapshot | EmptyBookSeed)
            && snapshot.bids.is_empty()
            && snapshot.asks.is_empty()
        {
            self.level_book.invalidate();
            self.pendle_lob.clear();
            self.pendle_amm.clear();
            for order in self.live_orders.values_mut() {
                order.level_queue = Some(LevelQueuePosition::OutOfView);
            }
            return;
        }
        self.level_book.next_order_sequence = self.next_order_sequence;
        if let QueueModel::PendleLob(model) = &mut self.queue_model {
            let levels = snapshot.bids.iter().chain(&snapshot.asks);
            model.observe_quantities(levels.map(monte_feed::FeedBookLevel::quantity));
            let model = *model;
            if self.invalidate_if_pendle_expired(snapshot.timestamp) {
                return;
            }
            let mapped = self.pendle_lob.map_snapshot(model, snapshot);
            // Pendle sends full snapshots, including the empty tail.
            self.level_book
                .apply_snapshot(&mapped, recorder, false, None);
        } else if let QueueModel::PendleAmm(model) = self.queue_model {
            if self.invalidate_if_pendle_expired(snapshot.timestamp) {
                return;
            }
            // The recorder repeats the whole book at times. A copy of the book
            // we hold says nothing new, so what we took stays taken, also
            // where fees hide it.
            if origin != EmptyBookSeed
                && !self.level_book.recovering()
                && self.level_book.shows(snapshot)
            {
                return;
            }
            let pre = self.pendle_amm.before_update(&self.level_book);
            self.level_book.apply_image_with_origin(snapshot, recorder);
            self.pendle_amm.after_update(
                model,
                &mut self.level_book,
                pre,
                curve_timestamp_ns.unwrap_or(snapshot.timestamp),
            );
        } else if matches!(self.queue_model, QueueModel::Clmm) {
            let fee = self.clmm_fee_rate();
            let mut degrossed = snapshot.clone();
            for level in &mut degrossed.bids {
                level.price = clmm_degross_price(Side::Buy, level.price, fee);
            }
            for level in &mut degrossed.asks {
                level.price = clmm_degross_price(Side::Sell, level.price, fee);
            }
            self.level_book.apply_image(&degrossed);
        } else {
            let partial = self.level_book.feed().images;
            self.level_book
                .apply_snapshot(snapshot, recorder, partial, batch);
        }
        self.update_level_queues(snapshot.timestamp, batch);
        self.fill_level_crosses(snapshot.timestamp);
    }

    /// A message from a level venue that sends changes to the levels that
    /// moved rather than images.
    pub(super) fn apply_level_changes(
        &mut self,
        timestamp: Timestamp,
        changes: &[BookUpdate],
        batch: Option<Timestamp>,
        redraw: Option<monte_feed::PendleRedraw>,
        pt_out: Option<f64>,
        curve_timestamp_ns: Option<Timestamp>,
    ) {
        if self.level_book.recovering()
            && super::SourceExchange::from_instrument(&self.instrument).feed_waits_for_a_snapshot()
        {
            return;
        }
        if let QueueModel::PendleAmm(model) = self.queue_model {
            if self.invalidate_if_pendle_expired(timestamp) {
                return;
            }
            self.level_book.next_order_sequence = self.next_order_sequence;
            let pricing_ts = curve_timestamp_ns.unwrap_or(timestamp);
            let change = match redraw {
                Some(monte_feed::PendleRedraw::Reprice) => Some(CurveChange::Scale(1.0)),
                Some(monte_feed::PendleRedraw::Liquidity { scale })
                    if scale.is_finite() && scale > 0.0 =>
                {
                    Some(CurveChange::Scale(scale))
                }
                Some(monte_feed::PendleRedraw::Swap) => pt_out
                    .filter(|pt_out| pt_out.is_finite())
                    .map(|pt_out| CurveChange::Swap {
                        asks_taken: match model.kind {
                            PendleLobKind::Pt => pt_out,
                            PendleLobKind::Yt => -pt_out,
                        },
                    }),
                _ => None,
            };
            if let Some(change) = change {
                self.pendle_amm.apply_curve_reprice(
                    &mut self.level_book,
                    timestamp,
                    changes,
                    pricing_ts,
                    change,
                );
                return;
            }
            // Only unclassified updates need price matching. Never project
            // disappeared levels across a swap of unknown size.
            let pre = if redraw.is_none() {
                self.pendle_amm.before_update(&self.level_book)
            } else {
                None
            };
            self.level_book
                .apply_changes_at(timestamp, changes, None, |_, _, _| {});
            self.pendle_amm
                .after_update(model, &mut self.level_book, pre, pricing_ts);
            return;
        }
        self.level_book.next_order_sequence = self.next_order_sequence;
        if matches!(self.queue_model, QueueModel::Clmm) {
            let fee = self.clmm_fee_rate();
            let degrossed: Vec<BookUpdate> = changes
                .iter()
                .map(|c| {
                    let mut u = c.clone();
                    u.price = clmm_degross_price(u.side, u.price, fee);
                    u
                })
                .collect();
            self.level_book
                .apply_changes_at(timestamp, &degrossed, None, |_, _, _| {});
        } else {
            // The same price can appear repeatedly. Advance its queue in
            // wire order, then evaluate crosses on the complete message.
            let model = self.config.level_queue_model;
            if changes.len() > 1
                && self.live_orders.len() > 1
                && self.level_book.feed().book_lead_ns > 0
            {
                // Index each order once for the whole packet. Repeated
                // changes to a price still run in their original order.
                let mut positions = self
                    .live_orders
                    .values_mut()
                    .filter_map(|order| {
                        let key = LevelKey::new(order.side, order.queue_price);
                        Some((key, order.level_queue.as_mut()?))
                    })
                    .collect::<Vec<_>>();
                positions.sort_unstable_by_key(|(key, _)| *key);
                self.level_book
                    .apply_changes_at(timestamp, changes, batch, |key, size, book| {
                        let start = positions.partition_point(|(k, _)| *k < key);
                        for (k, position) in &mut positions[start..] {
                            if *k != key {
                                break;
                            }
                            position.on_level(
                                size,
                                model,
                                book.pending_drop(key, batch, timestamp),
                            );
                        }
                    });
            } else {
                self.level_book
                    .apply_changes_at(timestamp, changes, batch, |key, size, book| {
                        for order in self.live_orders.values_mut() {
                            if LevelKey::new(order.side, order.queue_price) == key
                                && let Some(position) = order.level_queue.as_mut()
                            {
                                position.on_level(
                                    size,
                                    model,
                                    book.pending_drop(key, batch, timestamp),
                                );
                            }
                        }
                    });
            }
        }
        self.update_level_queues(timestamp, batch);
        self.fill_level_crosses(timestamp);
    }

    /// Each order of ours reads its level as the book now shows it. A level
    /// the message did not move reads as it did, and moves nothing.
    pub(super) fn update_level_queues(&mut self, timestamp: Timestamp, batch: Option<Timestamp>) {
        let model = self.config.level_queue_model;
        let same_rate_queue = self.config.pendle_same_rate_queue;
        for order in self.live_orders.values_mut() {
            let Some(position) = order.level_queue.as_mut() else {
                continue;
            };
            let depth = if let QueueModel::PendleLob(model) = self.queue_model {
                order.pendle_rest.and_then(|rest| {
                    let rest = self
                        .pendle_lob
                        .follow(model, order.side, rest)
                        .unwrap_or(rest);
                    order.pendle_rest = Some(rest);
                    // A level can come to average other makers of its bucket,
                    // so it only helps while our own clock is uncertain.
                    if order
                        .pendle_rate
                        .is_some_and(|rate| PendleLobState::refines(model, rate, rest))
                    {
                        order.pendle_rate = Some(rest);
                    }
                    order.queue_price = rest.key;
                    let depth =
                        self.pendle_lob
                            .queue_depth(&self.level_book, model, order.side, rest)?;
                    if *position == LevelQueuePosition::OutOfView {
                        *position =
                            LevelQueuePosition::joining_pendle(Some(depth), same_rate_queue);
                    }
                    Some(depth)
                })
            } else {
                self.level_book
                    .visible_quantity(LevelKey::new(order.side, order.queue_price))
            };
            if let Some(quantity) = depth {
                position.on_level(
                    quantity,
                    model,
                    self.level_book.pending_drop(
                        LevelKey::new(order.side, order.queue_price),
                        batch,
                        timestamp,
                    ),
                );
            }
        }
    }

    /// A book message showing the other side at or through the price of an
    /// order of ours fills it there, best price first: on the venue, the
    /// order resting there would have traded with ours on its way in rather
    /// than rest. It fills only what those levels hold, and takes that from
    /// them as our aggressive orders do, so a later message still showing it
    /// fills nothing more. Each order fills from the level nearest its price
    /// first, leaving the levels further through it to orders of ours that
    /// they cross and the nearer ones do not. A book whose own levels cross
    /// says nothing about which side is stale, so it fills nothing.
    ///
    /// On a venue whose feed has `crossing_spares_canceling` (Lighter), an
    /// order of ours with a cancel or modify already in flight is not filled
    /// this way. We were racing the other side's order, a post-only one the
    /// venue would have refused once it met ours. One we were not trying to
    /// move would have rested there to meet it, and fills.
    ///
    /// Pendle never matches two resting orders. Both wait for a taker, whose
    /// fills are printed on chain, so its books fill nothing here.
    pub(super) fn fill_level_crosses(&mut self, timestamp: Timestamp) {
        if matches!(self.queue_model, QueueModel::PendleLob(_))
            || self.live_orders.is_empty()
            || self.level_book.crosses_itself()
        {
            return;
        }
        let spare_canceling = self.level_book.feed().crossing_spares_canceling;
        for side in [Side::Buy, Side::Sell] {
            let crossed = self.orders_best_first(side, |order| {
                !(spare_canceling && self.cancel_in_flight(&order.local_order_id))
                    && self
                        .level_book
                        .nearest_level_crossing(side, order.queue_price)
                        .is_some()
            });
            for (key, local_order_id) in crossed {
                while let Some(order) = self.live_orders.get(&local_order_id) {
                    let remaining = order.remaining_size;
                    let order_price = order.price;
                    let Some((level, available)) =
                        self.level_book.nearest_level_crossing(side, key.price())
                    else {
                        break;
                    };
                    let filled = self.fill_simulated_order(
                        timestamp,
                        &local_order_id,
                        order_price,
                        available.min(remaining),
                        FillLiquidity::Passive,
                    );
                    if filled <= QTY_EPSILON {
                        break;
                    }
                    self.level_book.aggress(level, filled);
                }
            }
        }
    }

    /// Whether a cancel or modify of `local_order_id` has been sent and has
    /// not yet reached the venue.
    fn cancel_in_flight(&self, local_order_id: &InternalOrderId) -> bool {
        self.pending_cancels
            .iter()
            .any(|pending| &pending.cancel.local_order_id == local_order_id)
            || self
                .pending_replaces
                .iter()
                .any(|pending| &pending.replace.parent.local_order_id == local_order_id)
    }

    fn fill_through_levels(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
        cutoff: Option<u64>,
        batch: Option<Timestamp>,
        fill_ts: Timestamp,
    ) -> f64 {
        let mut crossed = self.orders_traded_through(resting_side, price);
        // A global sequence gap can be an unrelated ask. Only a later
        // order at this same price can keep its batch eligible for FIFO.
        for level in crossed.chunk_by(|a, b| a.0 == b.0) {
            let first_excluded = cutoff.and_then(|limit| {
                level
                    .iter()
                    .map(|(_, id)| self.live_orders[id].sequence)
                    .filter(|&seq| seq >= limit)
                    .min()
            });
            for (_, id) in level {
                let order = self.live_orders.get_mut(id).unwrap();
                if cutoff.is_none_or(|limit| order.sequence < limit)
                    && let Some(position) = order.level_queue.as_mut()
                {
                    position.clear_through(batch, first_excluded);
                }
            }
        }
        if let Some(cutoff) = cutoff {
            crossed.retain(|(_, id)| self.live_orders[id].sequence < cutoff);
        }
        let mut remaining = quantity;
        for (_key, local_order_id) in crossed {
            if remaining <= QTY_EPSILON {
                break;
            }
            let Some(order_price) = self
                .live_orders
                .get(&local_order_id)
                .map(|order| self.pendle_fill_price_at(order, fill_ts))
            else {
                continue;
            };
            remaining -= self.fill_simulated_order(
                timestamp,
                &local_order_id,
                order_price,
                remaining,
                FillLiquidity::Passive,
            );
        }
        quantity - remaining
    }

    /// A trade on a level venue. A trade priced through orders of ours fills
    /// them best price first, up to the trade's quantity, and clears the
    /// quantity ahead of them: the venue's taker would have reached our
    /// better price, and taken what rested there, before the one it printed
    /// at. A trade at an order's price takes the quantity ahead of it first.
    pub(super) fn fill_level_trade(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
        batch: Option<Timestamp>,
        pendle_print: Option<super::pendle_lob::PendlePrint>,
    ) {
        // Binance has printed trades with a zero price and size, which say
        // nothing about the book: taking them at face value would clear
        // every level priced better, which is all of one side.
        if self.level_book.awaiting_seed(resting_side) || !(price > 0.0 && quantity > 0.0) {
            return;
        }
        let key = LevelKey::new(resting_side, price);
        // Pendle has no book-lead window, so the full print applies to depth.
        let depletion = match (self.queue_model, pendle_print) {
            (QueueModel::PendleLob(model), Some(print)) => {
                self.pendle_lob
                    .print_depletion(&self.level_book, key, model, print, quantity)
            }
            _ => 0.0,
        };
        let fill_ts = pendle_print.map_or(timestamp, |print| print.timestamp);
        // Only marketable exact prices participate in the print and advance their queues.
        let mut at_price = self
            .live_orders
            .iter()
            .filter(|(_, order)| LevelKey::new(order.side, order.queue_price) == key)
            .map(|(id, order)| {
                // An order on Pendle fixes a rate, so it fills at the price of
                // that rate when the trade settles.
                let projected = self.pendle_price_at(order, fill_ts);
                let limit = match (self.queue_model, pendle_print) {
                    (QueueModel::PendleLob(_), Some(print)) => {
                        let error = if print.slice.is_some()
                            && print.slice == order.pendle_rest.map(|rest| rest.price)
                        {
                            print.error
                        } else {
                            f64::EPSILON
                        };
                        if (projected - print.price).abs() <= error {
                            print.price
                        } else {
                            projected
                        }
                    }
                    _ => price,
                };
                let fill_price = self.pendle_fill_price_at(order, fill_ts);
                (order.sequence, id.clone(), 0.0, limit, fill_price)
            })
            .collect::<Vec<_>>();
        at_price.sort_by(|a, b| {
            let priority = match resting_side {
                Side::Buy => b.3.total_cmp(&a.3),
                Side::Sell => a.3.total_cmp(&b.3),
            };
            priority.then(a.0.cmp(&b.0))
        });

        // Consume reductions oldest first, then match any unexplained volume
        // against all current orders. Each order participates only from its
        // first eligible part of the print.
        let mut batches = self.level_book.matching_batches(key, batch, timestamp);
        let mut matched_batch = batches.next().flatten();
        // Only Kraken has trade-through supersession and trade-first
        // accounting by engine timestamp. A block can contain many sweeps.
        let batch = batch.filter(|_| self.level_book.feed().is_kraken_futures);
        let mut remaining = quantity;
        while remaining > QTY_EPSILON {
            let (shown, matched) =
                self.level_book
                    .take_shown_drop(timestamp, key, remaining, matched_batch);

            let cutoff = matched.map(|group| group.cutoff);
            let part = if cutoff.is_some() { shown } else { remaining };
            let mut filled = self.fill_through_levels(
                timestamp,
                resting_side,
                price,
                part,
                cutoff,
                batch,
                fill_ts,
            );
            let mut max_prior_fills = 0.0_f64;
            for (sequence, id, prior_fills, limit_price, fill_price) in &mut at_price {
                if cutoff.is_some_and(|limit| *sequence >= limit) {
                    continue;
                }
                if let Some(print) = pendle_print
                    && !limit_price_crosses_resting(resting_side, *limit_price, print.price)
                {
                    continue;
                }
                let Some(order) = self.live_orders.get_mut(id) else {
                    continue;
                };
                let Some(position) = order.level_queue.as_mut() else {
                    continue;
                };
                // Only a print identified at a worse public slice proves
                // trade-through despite the approximate snapshot clock.
                if let Some(print) = pendle_print
                    && print.slice.is_some()
                    && print.slice != order.pendle_rest.map(|rest| rest.price)
                    && *limit_price != print.price
                {
                    position.clear_through(batch, cutoff);
                }
                let reached = position.on_trade(part, matched);
                // Queue depth counts only real orders. If earlier fills of
                // ours exceed the volume reaching this order, deduct the
                // difference from later parts of this same print. Carry the
                // highest prior-fill debt forward across same-price orders in
                // priority order so a later joiner cannot leapfrog an earlier
                // order that absorbed prior fills in an earlier cutoff.
                let effective_prior = f64::max(*prior_fills, max_prior_fills);
                max_prior_fills = effective_prior;
                let available = reached.min(part) - (effective_prior + filled);
                *prior_fills = (-available).max(0.0);
                let paid = match self.queue_model {
                    QueueModel::PendleLob(_) => *fill_price,
                    _ => price,
                };
                filled += self.fill_simulated_order(
                    timestamp,
                    id,
                    paid,
                    available.max(0.0),
                    FillLiquidity::Passive,
                );
            }
            if cutoff.is_none() {
                break;
            }
            remaining -= shown;
            // An unlabelled report can span interleaved labelled and
            // unlabelled cutoffs. Consume only one cutoff per turn.
            if let Some(next) = batches.next() {
                matched_batch = next;
            }
        }
        if pendle_print.is_some() {
            self.level_book
                .apply_print_depth(timestamp, resting_side, price, depletion, batch);
        } else {
            self.level_book
                .apply_trade(timestamp, resting_side, price, remaining, batch);
        }
    }

    /// Walk the pre-fee CLMM tick levels for an IOC swap. The Aggressor's
    /// `limit_price` is fee-inclusive (matching live `ClmmExecutionVenue::submit_swap`),
    /// so convert it to a pre-fee pool limit before matching against the
    /// de-grossed `level_book`.
    pub(super) fn aggress_clmm_level(
        &mut self,
        side: Side,
        limit_price: f64,
        remaining_size: f64,
    ) -> Option<(f64, f64)> {
        let fee = self.clmm_fee_rate();
        let resting_side = match side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let pre_fee_limit = clmm_degross_price(resting_side, limit_price, fee);
        self.level_book
            .next_crossed_level(side, pre_fee_limit)
            .map(|(key, available)| {
                let quantity = available.min(remaining_size);
                self.level_book.aggress(key, quantity);
                (quantity, key.price())
            })
    }
}
