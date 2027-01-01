//! Multi-level quoting: `num_levels` orders per side, `level_spacing` apart.
//!
//! The innermost level comes from the usual edge formula, rounded outward to
//! the level grid, and each further level is one `level_spacing` wider. The
//! innermost resting order keeps its level while it stays inside the
//! `prop_maintain` and `prop_improve` band, so the ladder only moves when that
//! order would be repriced.
//!
//! A ladder holds `num_levels` or `num_levels - 1` orders. Moving out cancels
//! the innermost order and leaves the rest, which already sit on the new
//! levels, without refilling the outermost level. Moving in submits the new
//! innermost level and cancels an order only if one is left beyond the
//! outermost level. Only a ladder short of `num_levels - 1` orders is refilled
//! outward.
//!
//! A side holding a submit that is not yet accepted and cannot be canceled
//! sends no new levels until it is accepted.

use monte_core::Side;

use super::{QuoterPriceChangeMode, active_replacement_status, lacks_edge, same_grid_value};
use crate::helpers::{grid_index_to_price, order_quantity, snap_to_grid_index};
use crate::{
    Actor, ActorContext, ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, OrderIntent,
    Quoter, RestingOrder, StrategyMode,
};

#[derive(Clone, Copy, Debug, PartialEq)]
struct Level {
    price: f64,
    quantity: f64,
}

impl Quoter {
    pub(super) fn sync_levels(
        &self,
        ctx: &ActorContext,
        side: Side,
        raw_price: f64,
        band: (f64, f64),
        intents: &mut Vec<OrderIntent>,
    ) {
        let spacing = self.price_grid(ctx);
        let levels = self.desired_levels(ctx, side, raw_price, band);
        let live: Vec<&RestingOrder> = side_orders(ctx, side)
            .filter(|order| active_replacement_status(order.status))
            .collect();

        // Each level keeps at most one live order at its price and no larger
        // than its quantity. Every other live order is stale, and so is one
        // whose price moved with time until it lacks edge, even near a level.
        let fair_value = ctx.side_fair_value_number(side);
        let drifted_out = |order: &RestingOrder| {
            order.price_slack > 0.0
                && fair_value.is_some_and(|fair| lacks_edge(side, order, fair, band.0))
        };
        let mut kept = vec![false; live.len()];
        let mut missing = Vec::new();
        for (level_index, level) in levels.iter().enumerate() {
            let matching = live
                .iter()
                .enumerate()
                .filter(|(index, order)| {
                    !kept[*index]
                        && on_level(order, level.price, spacing)
                        && order.remaining_quantity <= level.quantity + 1e-9
                        && !drifted_out(order)
                })
                .min_by(|(_, a), (_, b)| {
                    let off = |order: &RestingOrder| (order.price - level.price).abs();
                    off(a).total_cmp(&off(b))
                })
                .map(|(index, _)| index);
            match matching {
                Some(index) => kept[index] = true,
                None => missing.push((level_index, *level)),
            }
        }
        // An empty ladder is built to `num_levels`. Otherwise the outermost
        // level is kept while it rests but not refilled, so a ladder that
        // moved out by one level can move back in without a cancel.
        let ladder_empty = !kept.contains(&true);
        let missing: Vec<Level> = missing
            .into_iter()
            .filter(|(level_index, _)| ladder_empty || *level_index + 1 < self.num_levels)
            // Levels spaced from an order off the grid are off it too.
            .map(|(_, level)| Level {
                price: grid_index_to_price((level.price / spacing).round(), spacing),
                ..level
            })
            // Rounding can take a level below the venue's minimum value.
            .filter(|level| {
                self.can_rest_at(level.price)
                    && ctx.order_rules.meets_minimum(level.quantity, level.price)
            })
            .collect();
        let stale = live
            .iter()
            .zip(&kept)
            .filter(|(_, kept)| !**kept)
            .map(|(order, _)| *order);

        // A submit not yet accepted holds its funds and, on a venue that can
        // cancel an order only once it is accepted, cannot be canceled yet. Submitting
        // again before it is accepted stacks a new ladder on every price
        // move; its acceptance resyncs the ladder instead.
        // `SubmitThenCancel` does not cancel until replacements rest, so it
        // waits for any pending submit.
        let awaiting_submit = side_orders(ctx, side).any(|order| {
            order.status == ActorOrderStatus::PendingSubmit
                && (!ctx.can_cancel_pending_submit
                    || self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel)
        });
        let missing = if awaiting_submit { Vec::new() } else { missing };

        // No level can be submitted while submits on this side are muted, and
        // a stale level is at a price the strategy has moved away from, so it
        // goes now rather than once its replacement rests.
        if ctx.submits_muted_on(side) {
            self.cancel_orders(ctx, stale, intents);
            return;
        }
        match self.price_change_mode {
            QuoterPriceChangeMode::CancelThenSubmit => {
                let stale: Vec<_> = stale.collect();
                let cancel_in_flight = side_orders(ctx, side)
                    .any(|order| order.status == ActorOrderStatus::PendingCancel);
                let waiting = !stale.is_empty() || cancel_in_flight;
                self.cancel_orders(ctx, stale.into_iter(), intents);
                if !waiting {
                    self.submit_levels(ctx, side, &missing, intents);
                }
            }
            QuoterPriceChangeMode::SubmitThenCancel if awaiting_submit => {}
            QuoterPriceChangeMode::SubmitThenCancel => {
                let submitted = self.submit_levels(ctx, side, &missing, intents);
                let kept_all_resting = live
                    .iter()
                    .zip(&kept)
                    .filter(|(_, kept)| **kept)
                    .all(|(order, _)| order.status == ActorOrderStatus::Resting);
                if submitted == 0 && kept_all_resting {
                    self.cancel_orders(ctx, stale, intents);
                }
            }
            // The strategy build refuses `Modify` with more than one level:
            // a modify names a side, not the order at one end of the ladder.
            QuoterPriceChangeMode::CancelAndSubmit | QuoterPriceChangeMode::Modify => {
                self.cancel_orders(ctx, stale, intents);
                self.submit_levels(ctx, side, &missing, intents);
            }
        }
    }

    pub(super) fn on_levels_order_event(
        &self,
        ctx: &ActorContext,
        event: &ActorOrderEvent,
    ) -> Vec<OrderIntent> {
        match event.event {
            ActorOrderEventKind::Accepted => self.on_signal_update(ctx),
            ActorOrderEventKind::CancelAccepted
                if matches!(
                    self.price_change_mode,
                    QuoterPriceChangeMode::CancelThenSubmit
                        | QuoterPriceChangeMode::SubmitThenCancel
                ) =>
            {
                self.on_signal_update(ctx)
            }
            _ => Vec::new(),
        }
    }

    /// Submits the missing levels, innermost first, and returns how many it
    /// sent; a post-only level that would cross the book is skipped.
    fn submit_levels(
        &self,
        ctx: &ActorContext,
        side: Side,
        missing: &[Level],
        intents: &mut Vec<OrderIntent>,
    ) -> usize {
        let before = intents.len();
        for level in missing {
            self.submit_limit_side(ctx, side, level.price, level.quantity, intents);
        }
        intents.len() - before
    }

    /// The ladder, innermost level first. In `Normal` mode every level rests
    /// `self.params.quantity`. In `ReducePosition`, levels allocate the
    /// reducible position from the innermost level outward so the total across
    /// all placed levels never exceeds `|instrument_position|`, stopping once
    /// the remaining quantity is below the venue's size grid or minimum order
    /// size/value.
    fn desired_levels(
        &self,
        ctx: &ActorContext,
        side: Side,
        raw_price: f64,
        band: (f64, f64),
    ) -> Vec<Level> {
        let base_quantity = order_quantity(
            side,
            self.params.quantity,
            ctx.mode,
            ctx.instrument_position,
            &ctx.order_rules,
        );
        if base_quantity <= 0.0 {
            return Vec::new();
        }

        let spacing = self.price_grid(ctx);
        let (submit_index, outward) = match side {
            Side::Buy => (snap_to_grid_index(raw_price, spacing, f64::floor), -1.0),
            Side::Sell => (snap_to_grid_index(raw_price, spacing, f64::ceil), 1.0),
        };
        let inner_index = self
            .maintained_inner_index(ctx, side, spacing, submit_index, band)
            .unwrap_or(submit_index);

        if ctx.mode == StrategyMode::ReducePosition {
            let total_reducible = ctx.instrument_position.abs();
            let dust_tolerance = total_reducible * 1e-12;
            let mut placed = 0.0;
            let mut levels = Vec::with_capacity(self.num_levels);
            for level in 0..self.num_levels {
                let price = grid_index_to_price(inner_index + outward * level as f64, spacing);
                if !self.can_rest_at(price) {
                    break;
                }
                let remaining = (total_reducible - placed).max(0.0);
                if remaining <= dust_tolerance {
                    break;
                }
                let quantity = ctx.order_rules.on_grid(self.params.quantity.min(remaining));
                if quantity <= 0.0 || !ctx.order_rules.meets_minimum(quantity, price) {
                    break;
                }
                levels.push(Level { price, quantity });
                placed += quantity;
            }
            return levels;
        }

        (0..self.num_levels)
            .map_while(|level| {
                let price = grid_index_to_price(inner_index + outward * level as f64, spacing);
                self.can_rest_at(price).then_some(Level {
                    price,
                    quantity: base_quantity,
                })
            })
            // A level worth less than the venue's minimum is not sent.
            .filter(|level| ctx.order_rules.meets_minimum(level.quantity, level.price))
            .collect()
    }

    /// The grid index of the innermost live order, if it should stay the
    /// innermost level: the same maintain and improve rules a single-level
    /// Quoter applies to its one order. Where the price of a resting order moves
    /// with time, the index has a fraction, and the ladder moves with it.
    fn maintained_inner_index(
        &self,
        ctx: &ActorContext,
        side: Side,
        spacing: f64,
        submit_index: f64,
        band: (f64, f64),
    ) -> Option<f64> {
        let fair_value = ctx.side_fair_value_number(side)?;
        let inner = side_orders(ctx, side)
            .filter(|order| active_replacement_status(order.status))
            .max_by(|left, right| match side {
                Side::Buy => left.price.total_cmp(&right.price),
                Side::Sell => right.price.total_cmp(&left.price),
            })?;
        let mut index = inner.price / spacing;
        if inner.price_slack == 0.0 {
            index = index.round();
            if !same_grid_value(grid_index_to_price(index, spacing), inner.price) {
                return None;
            }
        }

        let desired_price = grid_index_to_price(submit_index, spacing);
        (!self.leaves_band(ctx, side, inner, desired_price, fair_value, band)).then_some(index)
    }
}

/// Whether `order` can be the one of the level at `price`. One whose price
/// moves with time can be off it by less than a level.
fn on_level(order: &RestingOrder, price: f64, spacing: f64) -> bool {
    same_grid_value(order.price, price)
        || (order.price_slack > 0.0 && (order.price - price).abs() < spacing)
}

pub(super) fn side_orders<'c>(
    ctx: &'c ActorContext<'_>,
    side: Side,
) -> impl Iterator<Item = &'c RestingOrder> {
    ctx.resting_orders
        .iter()
        .filter(move |order| order.side == side)
}
