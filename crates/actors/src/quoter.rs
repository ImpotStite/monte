mod levels;

use std::ops::RangeInclusive;

use monte_core::{ActorId, Side};

use self::levels::side_orders;
use crate::helpers::{
    edge_bps, order_quantity, round_down_to_tick, round_up_to_tick, side_allowed, skewed_edges,
    tradable,
};
use crate::{
    Actor, ActorContext, ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, ActorParams,
    HoldRange, OrderIntent, RestingOrder, SideFairValues, order_event_intents,
    preferred_resting_order,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QuoterPriceChangeMode {
    CancelThenSubmit,
    #[default]
    CancelAndSubmit,
    SubmitThenCancel,
    Modify,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Quoter {
    params: ActorParams,
    prop_maintain: f64,
    prop_improve: f64,
    price_change_mode: QuoterPriceChangeMode,
    post_only: bool,
    num_levels: usize,
    level_spacing: Option<f64>,
}

impl Quoter {
    pub fn new(params: ActorParams, prop_maintain: f64) -> Self {
        Self::with_price_change_mode_and_post_only(
            params,
            prop_maintain,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        )
    }

    pub fn with_price_change_mode(
        params: ActorParams,
        prop_maintain: f64,
        price_change_mode: QuoterPriceChangeMode,
    ) -> Self {
        Self::with_price_change_mode_and_post_only(params, prop_maintain, price_change_mode, false)
    }

    pub fn with_price_change_mode_and_post_only(
        params: ActorParams,
        prop_maintain: f64,
        price_change_mode: QuoterPriceChangeMode,
        post_only: bool,
    ) -> Self {
        Self::with_price_change_mode_prop_improve_and_post_only(
            params,
            prop_maintain,
            0.0,
            price_change_mode,
            post_only,
        )
    }

    pub fn with_price_change_mode_prop_improve_and_post_only(
        params: ActorParams,
        prop_maintain: f64,
        prop_improve: f64,
        price_change_mode: QuoterPriceChangeMode,
        post_only: bool,
    ) -> Self {
        Self {
            params,
            prop_maintain,
            prop_improve,
            price_change_mode,
            post_only,
            num_levels: 1,
            level_spacing: None,
        }
    }

    /// Quote `num_levels` orders per side, on prices that are multiples of
    /// `level_spacing` (the tick size when `None`). More than one level needs
    /// a `level_spacing` and a price change mode other than `Modify`; the
    /// strategy build checks both.
    pub fn with_levels(mut self, num_levels: usize, level_spacing: Option<f64>) -> Self {
        self.num_levels = num_levels.max(1);
        self.level_spacing = level_spacing;
        self
    }

    fn side_allowed(&self, ctx: &ActorContext, side: Side) -> bool {
        side_allowed(
            side,
            &self.params,
            ctx.mode,
            ctx.instrument_position,
            ctx.global_position,
            0.0,
        )
    }

    /// Whether a limit order can rest at `price`. A `PENDLELOB` order rests at
    /// an implied rate, which only a price below 1 has.
    fn can_rest_at(&self, price: f64) -> bool {
        price > 0.0 && (price < 1.0 || !self.rests_at_a_rate())
    }

    /// Whether the price of a resting order moves with time.
    fn rests_at_a_rate(&self) -> bool {
        self.params.instrument.as_str().starts_with("PENDLELOB.")
    }

    fn price_grid(&self, ctx: &ActorContext) -> f64 {
        self.level_spacing.unwrap_or(ctx.tick_size)
    }
}

impl Actor for Quoter {
    fn cancel_side_on_blocked_submit(&self) -> bool {
        // A missing ladder level can be a refill. Cancelling by side could
        // then remove a different level that is still at its desired price.
        self.num_levels == 1 && self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel
    }

    /// `Modify` decides whether to reprice just as `CancelAndSubmit` does. The
    /// two differ only in the intents that reprice a side.
    fn hold_range(
        &self,
        fair: SideFairValues,
        position: f64,
        tick: f64,
        rules: crate::OrderSizeRules,
        orders: &[RestingOrder],
    ) -> Option<HoldRange> {
        if self.num_levels != 1
            || !matches!(
                self.price_change_mode,
                QuoterPriceChangeMode::CancelAndSubmit | QuoterPriceChangeMode::Modify
            )
            || self.params.global_skew.is_some()
            // The range would only be right at one moment.
            || self.rests_at_a_rate()
            || !position.is_finite()
        {
            return None;
        }
        let baseline = self.params.baseline_edge_bps?;
        let grid = self.level_spacing.unwrap_or(tick);
        if !(grid > 0.0 && grid.is_finite()) {
            return None;
        }
        let mut bid = None;
        let mut ask = None;
        for order in orders {
            let slot = match order.side {
                Side::Buy => &mut bid,
                Side::Sell => &mut ask,
            };
            if slot.replace(order.price).is_some()
                || order.status != ActorOrderStatus::Resting
                || !(order.remaining_quantity <= self.params.quantity && order.price > 0.0)
            {
                return None;
            }
        }
        let edges = skewed_edges(&self.params, baseline, position, None);
        let side_range = |side, fair, resting, edge| {
            self.side_hold_range(side, fair, position, grid, &rules, resting, edge, baseline)
        };
        Some(HoldRange {
            bid: side_range(Side::Buy, fair.bid, bid, edges.buy_edge_bps)?,
            ask: side_range(Side::Sell, fair.ask, ask, edges.sell_edge_bps)?,
        })
    }

    fn id(&self) -> &ActorId {
        &self.params.id
    }

    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.mode.allows_only_cancels() {
            return self.cancel_all();
        }

        if ctx.fair_value_number().is_none() {
            return self.cancel_all();
        }

        let mut intents = Vec::new();
        let Some(edge) = self.params.unskewed_edge_bps(ctx) else {
            return self.cancel_all();
        };
        let edges = skewed_edges(
            &self.params,
            edge,
            ctx.instrument_position,
            ctx.global_position,
        );
        self.quote_side(ctx, Side::Buy, edges.buy_edge_bps, edge, &mut intents);
        self.quote_side(ctx, Side::Sell, edges.sell_edge_bps, edge, &mut intents);
        intents
    }

    fn on_signal_valid_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.fair_value.is_valid {
            Vec::new()
        } else {
            self.cancel_all()
        }
    }

    /// In `SubmitThenCancel`, an acknowledged order cancels the others on
    /// its side. Of several acknowledged together on one side, only the
    /// newest does: each would otherwise cancel the rest, newest included.
    fn on_order_events(&self, ctx: &ActorContext, events: &[&ActorOrderEvent]) -> Vec<OrderIntent> {
        let superseded_ack = |index: usize, event: &ActorOrderEvent| {
            self.num_levels == 1
                && self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel
                && event.event == ActorOrderEventKind::Accepted
                && events[index + 1..].iter().any(|later| {
                    later.event == ActorOrderEventKind::Accepted && later.side == event.side
                })
        };
        order_event_intents(
            self,
            ctx,
            events
                .iter()
                .enumerate()
                .filter(|(index, event)| !superseded_ack(*index, event))
                .map(|(_, event)| *event),
        )
    }

    fn on_order_event(&self, ctx: &ActorContext, event: &ActorOrderEvent) -> Vec<OrderIntent> {
        if self.num_levels > 1 {
            return self.on_levels_order_event(ctx, event);
        }
        match event.event {
            // A side no longer allowed, such as at max position, goes through
            // `on_signal_update`, which cancels the acknowledged order too.
            ActorOrderEventKind::Accepted
                if self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel
                    && self.side_allowed(ctx, event.side) =>
            {
                let intents = self.cancel_other_orders_after_ack(ctx, event);
                if intents.is_empty() {
                    self.on_signal_update(ctx)
                } else {
                    intents
                }
            }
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
            // A refused cancel can leave the old order resting beside its
            // replacement. Evaluating the side again cancels it.
            ActorOrderEventKind::CancelRejected { .. }
                if self.price_change_mode == QuoterPriceChangeMode::CancelAndSubmit =>
            {
                self.on_signal_update(ctx)
            }
            _ => Vec::new(),
        }
    }
}

impl Quoter {
    /// The values around `fair` at which `side`, whose only order rests at
    /// `resting`, needs no change.
    #[allow(clippy::too_many_arguments)]
    fn side_hold_range(
        &self,
        side: Side,
        fair: f64,
        position: f64,
        grid: f64,
        rules: &crate::OrderSizeRules,
        resting: Option<f64>,
        edge: f64,
        baseline: f64,
    ) -> Option<RangeInclusive<f64>> {
        let allowed = side_allowed(
            side,
            &self.params,
            crate::StrategyMode::Normal,
            position,
            None,
            0.0,
        );
        if !(fair > 0.0 && fair.is_finite())
            || resting.is_some() != allowed
            || !(edge.abs() < 10_000.0)
        {
            return None;
        }
        let (lowest, highest) = (fair * 0.99, fair * 1.01);
        // A side that may not trade and has no order does nothing at any value.
        let Some(price) = resting else {
            return Some(lowest..=highest);
        };
        let (outward, inward) = self.maintain_band_bps(edge, baseline);
        // Use the same floating point comparisons and rounding as sync_limit_side.
        // For positive prices the hold region is an interval: desired price
        // increases with fair value, and resting edge is monotone. A minimum
        // notional only raises the lower bound. Stop before repricing, where
        // post-only checks would depend on the book.
        let holds = |value: f64| {
            let desired = match side {
                Side::Buy => round_down_to_tick(value * (1.0 - edge / 10_000.0), grid),
                Side::Sell => round_up_to_tick(value * (1.0 + edge / 10_000.0), grid),
            };
            let current = edge_bps(side, price, value);
            self.can_rest_at(desired)
                && desired.is_finite()
                && tradable(self.params.quantity, desired, rules) > 0.0
                && current >= outward
                && (current <= inward || !improves_quote(side, price, desired))
        };
        if !holds(fair) {
            return None;
        }
        // Only return tested interior endpoints. A truncated interval costs
        // another evaluation but never suppresses a price change.
        let boundary = |mut outside: f64| {
            let mut inside = fair;
            for _ in 0..14 {
                let mid = inside + (outside - inside) * 0.5;
                if holds(mid) {
                    inside = mid;
                } else {
                    outside = mid;
                }
            }
            inside
        };
        Some(boundary(lowest)..=boundary(highest))
    }

    /// Quotes one side around its fair value: the side's own valuation
    /// where the Quoter has one, else the Actor's. A side whose valuation is
    /// invalid, or that may not trade, is canceled.
    fn quote_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        edge_bps: f64,
        unskewed_edge_bps: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        let fair_value = match ctx.side_fair_value_number(side) {
            Some(fair_value) if self.side_allowed(ctx, side) => fair_value,
            _ => {
                self.cancel_side(ctx, side, intents);
                return;
            }
        };
        let band = self.maintain_band_bps(edge_bps, unskewed_edge_bps);
        let raw_price = match side {
            Side::Buy => fair_value * (1.0 - edge_bps / 10_000.0),
            Side::Sell => fair_value * (1.0 + edge_bps / 10_000.0),
        };
        if self.num_levels > 1 {
            self.sync_levels(ctx, side, raw_price, band, intents);
            return;
        }
        let price = match side {
            Side::Buy => round_down_to_tick(raw_price, self.price_grid(ctx)),
            Side::Sell => round_up_to_tick(raw_price, self.price_grid(ctx)),
        };
        if !self.can_rest_at(price) {
            self.cancel_side(ctx, side, intents);
            return;
        }
        let quantity = tradable(
            order_quantity(
                side,
                self.params.quantity,
                ctx.mode,
                ctx.instrument_position,
                &ctx.order_rules,
            ),
            price,
            &ctx.order_rules,
        );
        self.sync_limit_side(ctx, side, price, quantity, band, intents);
    }

    fn cancel_all(&self) -> Vec<OrderIntent> {
        vec![OrderIntent::CancelAllForActor {
            actor_id: self.params.id.clone(),
            instrument: self.params.instrument.clone(),
        }]
    }

    fn sync_limit_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
        band: (f64, f64),
        intents: &mut Vec<OrderIntent>,
    ) {
        if desired_quantity <= 0.0 {
            self.cancel_side(ctx, side, intents);
            return;
        }

        if self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel {
            if let Some(desired_order) =
                self.desired_resting_order(ctx, side, desired_price, desired_quantity)
            {
                if replacement_is_live(desired_order.status) {
                    self.cancel_stale_orders(ctx, side, desired_price, desired_quantity, intents);
                }
                return;
            }
            if has_pending_submit(ctx, side) {
                return;
            }
        }

        // With one order per side there is no other candidate to prefer
        // or cancel. Keep the usual status and acknowledgement checks below.
        let (preferred, unique) = match ctx.resting_orders.as_ref() {
            [a, b] if a.side != b.side => (Some(if a.side == side { a } else { b }), true),
            orders => (preferred_resting_order(orders, side), false),
        };
        let Some(mut resting) = preferred else {
            self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
            return;
        };
        let must_wait_for_ack = |order: &RestingOrder| {
            order.status == ActorOrderStatus::PendingSubmit && !ctx.can_cancel_pending_submit
        };
        if !unique && self.price_change_mode == QuoterPriceChangeMode::CancelAndSubmit {
            // After a refused cancel, either order can match the desired quote
            // if fair value moved again. Only wait on a stale submit if neither does.
            resting = side_orders(ctx, side)
                .find(|order| {
                    active_replacement_status(order.status)
                        && self.at_price(ctx, order, desired_price)
                        && order.remaining_quantity <= desired_quantity
                })
                .or_else(|| side_orders(ctx, side).find(|order| must_wait_for_ack(order)))
                .unwrap_or(resting);
            let others = side_orders(ctx, side)
                .filter(|order| order.internal_order_id != resting.internal_order_id);
            self.cancel_orders(ctx, others, intents);
        }
        if must_wait_for_ack(resting) {
            return;
        }

        let Some(fair_value) = ctx.side_fair_value_number(side) else {
            self.cancel_side(ctx, side, intents);
            return;
        };

        if self.leaves_band(ctx, side, resting, desired_price, fair_value, band)
            || resting.remaining_quantity > desired_quantity
        {
            self.reprice_side(ctx, side, resting, desired_price, desired_quantity, intents);
        }
    }

    /// Whether `order` has too little edge, or has too much and `desired_price`
    /// improves on it. Within its `price_slack`, an order gets the benefit of
    /// the doubt both ways.
    pub(super) fn leaves_band(
        &self,
        ctx: &ActorContext,
        side: Side,
        order: &RestingOrder,
        desired_price: f64,
        fair_value: f64,
        (cancel_outward_edge_bps, cancel_inward_edge_bps): (f64, f64),
    ) -> bool {
        let tightest = match side {
            Side::Buy => order.price + order.price_slack,
            Side::Sell => order.price - order.price_slack,
        };
        lacks_edge(side, order, fair_value, cancel_outward_edge_bps)
            || (edge_bps(side, tightest, fair_value) > cancel_inward_edge_bps
                && improves_quote(side, order.price, desired_price)
                && (order.price_slack == 0.0 || !self.at_price(ctx, order, desired_price)))
    }

    /// Whether `order` already rests at `price`, a multiple of the price grid.
    /// An order whose price moves with time leaves the grid, so there this
    /// allows the slack, plus one step if the order has more edge than `price`:
    /// a new order would rest no closer. One with less edge gets no extra step,
    /// which could hide that it has too little.
    fn at_price(&self, ctx: &ActorContext, order: &RestingOrder, price: f64) -> bool {
        if same_grid_value(order.price, price) {
            return true;
        }
        let step = if improves_quote(order.side, order.price, price) {
            self.price_grid(ctx)
        } else {
            0.0
        };
        order.price_slack > 0.0 && (order.price - price).abs() <= order.price_slack + step
    }

    fn same_quote(
        &self,
        ctx: &ActorContext,
        order: &RestingOrder,
        desired_price: f64,
        desired_quantity: f64,
    ) -> bool {
        self.at_price(ctx, order, desired_price)
            && (order.remaining_quantity - desired_quantity).abs() <= 1e-9
    }

    fn desired_resting_order<'c>(
        &self,
        ctx: &'c ActorContext<'_>,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
    ) -> Option<&'c RestingOrder> {
        ctx.resting_orders.iter().find(|order| {
            order.side == side
                && self.same_quote(ctx, order, desired_price, desired_quantity)
                && active_replacement_status(order.status)
        })
    }

    /// `(cancel_outward_edge_bps, cancel_inward_edge_bps)` around
    /// `submit_edge_bps`. For positive edges, the band scales with
    /// `submit_edge_bps`; for zero, near-zero float residue, or negative edges
    /// (aggressive exit skew), the band width scales with the current unskewed edge
    /// so it never inverts or collapses to zero.
    pub(super) fn maintain_band_bps(
        &self,
        submit_edge_bps: f64,
        unskewed_edge_bps: f64,
    ) -> (f64, f64) {
        const ZERO_EDGE_EPSILON: f64 = 1e-9;
        if submit_edge_bps > ZERO_EDGE_EPSILON {
            (
                submit_edge_bps * (1.0 - self.prop_maintain),
                submit_edge_bps * (1.0 + self.prop_improve),
            )
        } else {
            let scale = unskewed_edge_bps.abs();
            (
                submit_edge_bps - scale * self.prop_maintain,
                submit_edge_bps + scale * self.prop_improve,
            )
        }
    }

    /// Cancels every cancelable order on `side`. A side can hold more than
    /// one order even with a single level, such as a replacement and the
    /// order it replaces.
    fn cancel_side(&self, ctx: &ActorContext, side: Side, intents: &mut Vec<OrderIntent>) {
        self.cancel_orders(ctx, side_orders(ctx, side), intents);
    }

    fn cancel_orders<'a>(
        &self,
        ctx: &ActorContext,
        orders: impl Iterator<Item = &'a RestingOrder>,
        intents: &mut Vec<OrderIntent>,
    ) {
        for order in orders {
            if cancelable_resting_status(order.status, ctx.can_cancel_pending_submit) {
                intents.push(OrderIntent::CancelOrder {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    internal_order_id: order.internal_order_id.clone(),
                });
            }
        }
    }

    fn reprice_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        resting: &RestingOrder,
        desired_price: f64,
        desired_quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        if !(self.post_only && post_only_price_crosses_book(ctx, side, desired_price))
            && self.at_price(ctx, resting, desired_price)
            && same_grid_value(resting.remaining_quantity, desired_quantity)
        {
            return;
        }
        // A new order cannot go out, and the old one is at a price the
        // strategy has moved away from, so it goes.
        if ctx.submits_muted_on(side) {
            self.cancel_side(ctx, side, intents);
            return;
        }
        match self.price_change_mode {
            QuoterPriceChangeMode::CancelThenSubmit => {
                intents.push(OrderIntent::Cancel {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    side,
                });
            }
            QuoterPriceChangeMode::CancelAndSubmit => {
                intents.push(OrderIntent::Cancel {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    side,
                });
                self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
            }
            QuoterPriceChangeMode::SubmitThenCancel => {
                if self.post_only && post_only_price_crosses_book(ctx, side, desired_price) {
                    intents.push(OrderIntent::Cancel {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                    });
                } else {
                    self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
                }
            }
            QuoterPriceChangeMode::Modify => {
                if self.post_only && post_only_price_crosses_book(ctx, side, desired_price) {
                    intents.push(OrderIntent::Cancel {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                    });
                } else {
                    intents.push(OrderIntent::ModifyLimit {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                        price: desired_price,
                        quantity: desired_quantity,
                    });
                }
            }
        }
    }

    fn cancel_stale_orders(
        &self,
        ctx: &ActorContext,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        for order in ctx.resting_orders.iter().filter(|order| {
            order.side == side
                && !self.same_quote(ctx, order, desired_price, desired_quantity)
                && cancelable_resting_status(order.status, ctx.can_cancel_pending_submit)
        }) {
            intents.push(OrderIntent::CancelOrder {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                internal_order_id: order.internal_order_id.clone(),
            });
        }
    }

    fn cancel_other_orders_after_ack(
        &self,
        ctx: &ActorContext,
        event: &ActorOrderEvent,
    ) -> Vec<OrderIntent> {
        ctx.resting_orders
            .iter()
            .filter(|order| {
                order.side == event.side
                    && order.internal_order_id != event.internal_order_id
                    && cancelable_resting_status(order.status, ctx.can_cancel_pending_submit)
            })
            .map(|order| OrderIntent::CancelOrder {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                internal_order_id: order.internal_order_id.clone(),
            })
            .collect()
    }

    fn submit_limit_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        price: f64,
        quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        if self.post_only && post_only_price_crosses_book(ctx, side, price) {
            return;
        }
        intents.push(OrderIntent::SubmitLimit {
            actor_id: self.params.id.clone(),
            instrument: self.params.instrument.clone(),
            side,
            price,
            quantity,
            post_only: self.post_only,
        });
    }
}

fn post_only_price_crosses_book(ctx: &ActorContext, side: Side, price: f64) -> bool {
    match side {
        Side::Buy => ctx
            .book
            .best_ask()
            .map(|level| price >= level.price)
            .unwrap_or(false),
        Side::Sell => ctx
            .book
            .best_bid()
            .map(|level| price <= level.price)
            .unwrap_or(false),
    }
}

// Absolute tolerances can swallow an entire tick on small-price instruments.
fn same_grid_value(a: f64, b: f64) -> bool {
    (a - b).abs() <= 4.0 * f64::EPSILON * a.abs().max(b.abs())
}

fn has_pending_submit(ctx: &ActorContext, side: Side) -> bool {
    ctx.resting_orders
        .iter()
        .any(|order| order.side == side && order.status == ActorOrderStatus::PendingSubmit)
}

fn active_replacement_status(status: ActorOrderStatus) -> bool {
    matches!(
        status,
        ActorOrderStatus::PendingSubmit | ActorOrderStatus::Resting
    )
}

fn replacement_is_live(status: ActorOrderStatus) -> bool {
    status == ActorOrderStatus::Resting
}

fn cancelable_resting_status(status: ActorOrderStatus, can_cancel_pending_submit: bool) -> bool {
    match status {
        ActorOrderStatus::PendingSubmit => can_cancel_pending_submit,
        ActorOrderStatus::Resting => true,
        ActorOrderStatus::PendingCancel
        | ActorOrderStatus::Filled
        | ActorOrderStatus::Canceled
        | ActorOrderStatus::Rejected
        | ActorOrderStatus::Expired => false,
    }
}

/// Whether `order` has less than `min_edge_bps`, even with its `price_slack` in
/// its favor.
fn lacks_edge(side: Side, order: &RestingOrder, fair_value: f64, min_edge_bps: f64) -> bool {
    let widest = match side {
        // The slack can exceed the price in the last minutes before maturity.
        Side::Buy => (order.price - order.price_slack).max(f64::MIN_POSITIVE),
        Side::Sell => order.price + order.price_slack,
    };
    edge_bps(side, widest, fair_value) < min_edge_bps
}

fn improves_quote(side: Side, resting_price: f64, desired_price: f64) -> bool {
    match side {
        Side::Buy => desired_price > resting_price,
        Side::Sell => desired_price < resting_price,
    }
}
