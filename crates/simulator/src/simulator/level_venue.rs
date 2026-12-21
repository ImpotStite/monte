//! What the simulator does with a level venue's book messages and trades.
//! See `docs/concepts/simulator-fill-model/level-venues.md`.

use super::{LevelKey, LevelQueuePosition, OrderBookExchangeSimulator, QueueModel};
use crate::util::QTY_EPSILON;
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
    ) {
        use monte_feed::GenericSourceEventType::{EmptyBookSeed, RecorderBookSnapshot};
        let recorder = origin == RecorderBookSnapshot;
        if matches!(
            self.queue_model,
            QueueModel::Levels(_) | QueueModel::PendleLob(_)
        ) && !matches!(origin, RecorderBookSnapshot | EmptyBookSeed)
            && snapshot.bids.is_empty()
            && snapshot.asks.is_empty()
        {
            self.level_book.invalidate();
            self.pendle_lob.clear();
            for order in self.live_orders.values_mut() {
                order.level_queue = Some(LevelQueuePosition::OutOfView);
            }
            return;
        }
        self.level_book.next_order_sequence = self.next_order_sequence;
        if let QueueModel::PendleLob(model) = self.queue_model {
            if self.invalidate_if_pendle_lob_expired(snapshot.timestamp) {
                return;
            }
            let mapped = self
                .pendle_lob
                .map_snapshot(model, snapshot, &self.level_book);
            self.level_book.apply_image(&mapped);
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
            self.level_book.apply_image_with_origin(snapshot, recorder);
        }
        self.update_level_queues(snapshot.timestamp, None);
        self.fill_level_crosses(snapshot.timestamp);
    }

    /// A message from a level venue that sends changes to the levels that
    /// moved rather than images.
    pub(super) fn apply_level_changes(
        &mut self,
        timestamp: Timestamp,
        changes: &[BookUpdate],
        batch: Option<Timestamp>,
    ) {
        if self.level_book.recovering()
            && super::SourceExchange::from_instrument(&self.instrument).feed_waits_for_a_snapshot()
        {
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
                .apply_changes_at(timestamp, &degrossed, None, |_, _| {});
        } else {
            // The same price can appear repeatedly. Advance its queue in
            // wire order, then evaluate crosses on the complete message.
            let feed = self.level_book.feed();
            let exponent = self.config.level_cancel_ahead_exponent;
            self.level_book
                .apply_changes_at(timestamp, changes, batch, |key, size| {
                    for order in self.live_orders.values_mut() {
                        if LevelKey::new(order.side, order.queue_price) == key
                            && let Some(position) = order.level_queue.as_mut()
                        {
                            position.on_level(size, exponent, timestamp, feed, batch);
                        }
                    }
                });
        }
        self.update_level_queues(timestamp, batch);
        self.fill_level_crosses(timestamp);
    }

    /// Each order of ours reads its level as the book now shows it. A level
    /// the message did not move reads as it did, and moves nothing.
    fn update_level_queues(&mut self, timestamp: Timestamp, batch: Option<Timestamp>) {
        let exponent = self.config.level_cancel_ahead_exponent;
        let feed = self.level_book.feed();
        for order in self.live_orders.values_mut() {
            let Some(position) = order.level_queue.as_mut() else {
                continue;
            };
            if let Some(quantity) = self
                .level_book
                .visible_quantity(LevelKey::new(order.side, order.queue_price))
            {
                position.on_level(quantity, exponent, timestamp, feed, batch);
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
    fn fill_level_crosses(&mut self, timestamp: Timestamp) {
        let pendle_lob = match self.queue_model {
            QueueModel::PendleLob(model) => Some(model),
            _ => None,
        };
        let book_crosses_itself = if pendle_lob.is_some() {
            self.pendle_lob.book_crosses_itself(&self.level_book)
        } else {
            self.level_book.crosses_itself()
        };
        if self.live_orders.is_empty() || book_crosses_itself {
            return;
        }
        let current_pricing_ts = self.pendle_lob.pricing_timestamp(timestamp);
        let spare_canceling = self.level_book.feed().crossing_spares_canceling;
        for side in [Side::Buy, Side::Sell] {
            let crossed = self.orders_best_first(side, |order| {
                !(spare_canceling && self.cancel_in_flight(&order.local_order_id))
                    && if let Some(model) = pendle_lob {
                        let effective_price = model.implied_price_at(
                            order.price,
                            order.queue_pricing_ts,
                            current_pricing_ts,
                        );
                        self.pendle_lob_nearest_level_crossing(side, effective_price)
                            .is_some()
                    } else {
                        self.level_book
                            .nearest_level_crossing(side, order.queue_price)
                            .is_some()
                    }
            });
            for (key, local_order_id) in crossed {
                while let Some((remaining, order_price, order_pricing_ts)) = self
                    .live_orders
                    .get(&local_order_id)
                    .map(|order| (order.remaining_size, order.price, order.queue_pricing_ts))
                {
                    let crossing = if let Some(model) = pendle_lob {
                        let effective_price = model.implied_price_at(
                            order_price,
                            order_pricing_ts,
                            current_pricing_ts,
                        );
                        self.pendle_lob_nearest_level_crossing(side, effective_price)
                    } else {
                        self.level_book
                            .nearest_level_crossing(side, key.price())
                            .map(|(level, available)| (level, None, available))
                    };
                    let Some((level, slice_price, available)) = crossing else {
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
                    if let Some(real_price) = slice_price {
                        self.pendle_lob.aggress_slice(level, real_price, filled);
                    }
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
    ) -> f64 {
        let mut crossed = self.orders_traded_through(resting_side, price);
        if let Some(cutoff) = cutoff {
            crossed.retain(|(_, id)| self.live_orders[id].sequence < cutoff);
        }
        // The taker took these levels on its way to the price it printed at,
        // as `LevelBook::apply_trade` records for the levels themselves, so
        // nothing real is left ahead of an order of ours on them. This holds
        // whether or not the trade had the quantity left to fill the order.
        for (_, local_order_id) in &crossed {
            if let Some(order) = self.live_orders.get_mut(local_order_id)
                && let Some(position) = order.level_queue.as_mut()
            {
                position.clear_through(batch);
            }
        }
        let mut remaining = quantity;
        for (_key, local_order_id) in crossed {
            if remaining <= QTY_EPSILON {
                break;
            }
            let Some(order_price) = self.live_orders.get(&local_order_id).map(|o| o.price) else {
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
    ) {
        // Binance has printed trades with a zero price and size, which say
        // nothing about the book: taking them at face value would clear
        // every level priced better, which is all of one side.
        if self.level_book.awaiting_seed(resting_side) || !(price > 0.0 && quantity > 0.0) {
            return;
        }
        let key = LevelKey::new(resting_side, price);
        let book_lead_ns = self.level_book.feed().book_lead_ns;
        let mut at_price = self
            .live_orders
            .iter()
            .filter(|(_, order)| LevelKey::new(order.side, order.queue_price) == key)
            .map(|(id, order)| (order.sequence, id.clone(), 0.0))
            .collect::<Vec<_>>();
        at_price.sort_by_key(|(sequence, _, _)| *sequence);

        // Consume reductions oldest first, then match any unexplained volume
        // against all current orders. Each order participates only from its
        // first eligible part of the print.
        let mut remaining = quantity;
        while remaining > QTY_EPSILON {
            let (shown, cutoff) = self
                .level_book
                .take_shown_drop(timestamp, key, remaining, batch);
            let part = if cutoff.is_some() { shown } else { remaining };
            let mut filled =
                self.fill_through_levels(timestamp, resting_side, price, part, cutoff, batch);
            for (sequence, id, prior_fills) in &mut at_price {
                if cutoff.is_some_and(|limit| *sequence >= limit) {
                    break;
                }
                let Some((order_price, reached)) = self
                    .live_orders
                    .get_mut(id)
                    .and_then(|order| {
                        let px = order.price;
                        order
                            .level_queue
                            .as_mut()
                            .map(|pos| (px, pos.on_trade(part, shown, timestamp, book_lead_ns, batch)))
                    })
                else {
                    continue;
                };
                // Queue depth counts only real orders. If earlier fills of
                // ours exceed the volume reaching this order, deduct the
                // difference from later parts of this same print.
                let available = reached.min(part) - (*prior_fills + filled);
                *prior_fills = (-available).max(0.0);
                let fill_price = match self.queue_model {
                    QueueModel::PendleLob(_) => order_price,
                    _ => price,
                };
                filled += self.fill_simulated_order(
                    timestamp,
                    id,
                    fill_price,
                    available.max(0.0),
                    FillLiquidity::Passive,
                );
            }
            if cutoff.is_none() {
                break;
            }
            remaining -= shown;
        }
        self.level_book
            .apply_trade(timestamp, resting_side, price, remaining, batch);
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
