use monte_core::{BookLevel, Side};

use crate::{ActorParams, IterationLimits, OrderSizeRules, StrategyMode};

/// Iterations within this of a threshold count as reaching it, so a position
/// of exactly `n × quantity` is `n` iterations despite float rounding (for
/// example `0.3 / 0.1`).
const ITERATION_TOLERANCE: f64 = 1e-9;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct EdgePair {
    pub(crate) buy_edge_bps: f64,
    pub(crate) sell_edge_bps: f64,
}

/// One position's contribution to each side's edge, as a proportion of the
/// unskewed edge.
#[derive(Clone, Copy, Debug, PartialEq)]
struct SkewTerm {
    buy: f64,
    sell: f64,
}

/// `|position| / quantity`: how many orders' worth of position is held.
fn iterations(position: f64, quantity: f64) -> f64 {
    if position == 0.0 {
        0.0
    } else if quantity > 0.0 {
        position.abs() / quantity
    } else {
        f64::INFINITY
    }
}

fn reached(iterations: f64, threshold: f64) -> bool {
    iterations >= threshold - ITERATION_TOLERANCE
}

/// The entry side (the one that grows the position) skews by
/// `prop_skew_entry × prop`, plus the widen once a Quoter reaches
/// `iterations_widen`; the exit side by `-prop_skew_exit × prop`. `prop` grows
/// linearly to 1 at `iterations_widen` (Quoter) or `iterations_max` (Aggressor).
fn skew_term(
    limits: &IterationLimits,
    prop_skew_entry: f64,
    prop_skew_exit: f64,
    position: f64,
    quantity: f64,
) -> SkewTerm {
    let iterations = iterations(position, quantity);
    let full_at = limits
        .widen
        .map_or(limits.iterations_max, |widen| widen.iterations_widen);
    let prop = if reached(iterations, full_at) {
        1.0
    } else {
        iterations / full_at
    };
    let widen = limits
        .widen
        .filter(|widen| reached(iterations, widen.iterations_widen))
        .map_or(0.0, |widen| widen.prop_skew_entry_widen);
    let entry = prop_skew_entry * prop + widen;
    let exit = -prop_skew_exit * prop;

    if position > 0.0 {
        SkewTerm {
            buy: entry,
            sell: exit,
        }
    } else if position < 0.0 {
        SkewTerm {
            buy: exit,
            sell: entry,
        }
    } else {
        SkewTerm {
            buy: entry,
            sell: entry,
        }
    }
}

/// Each side's edge: the current edge, skewed by the instrument position and,
/// with a global position projector, by the global position. The two terms
/// are independent, so their entry sides can differ.
pub(crate) fn skewed_edges(
    params: &ActorParams,
    unskewed_edge_bps: f64,
    position: f64,
    global_position: Option<f64>,
) -> EdgePair {
    let local = skew_term(
        &params.limits,
        params.prop_skew_entry,
        params.prop_skew_exit,
        position,
        params.quantity,
    );
    let global = params.global_skew.map(|global_skew| {
        skew_term(
            &global_skew.limits,
            global_skew.prop_skew_global_entry,
            global_skew.prop_skew_global_exit,
            global_position.unwrap_or(0.0),
            params.quantity,
        )
    });

    EdgePair {
        buy_edge_bps: unskewed_edge_bps
            * (1.0 + local.buy + global.map_or(0.0, |global| global.buy)),
        sell_edge_bps: unskewed_edge_bps
            * (1.0 + local.sell + global.map_or(0.0, |global| global.sell)),
    }
}

/// Returns whether `side` may trade in `mode`.
///
/// `in_flight` is the signed quantity of the actor's unanswered IOCs on `side`:
/// positive for buys, negative for sells, and 0 for a Quoter.
///
/// - In [`StrategyMode::Normal`], the entry side stops when the position reaches
///   `iterations_max`, or when the position plus `in_flight` reaches
///   `iterations_max_with_inflights`, for both the local and the global limits.
/// - In [`StrategyMode::ReducePosition`], the position plus `in_flight` must
///   still be on the side that `side` reduces, so in-flight IOCs cannot carry
///   it past flat.
/// - In every other mode, no side may trade.
pub(crate) fn side_allowed(
    side: Side,
    params: &ActorParams,
    mode: StrategyMode,
    position: f64,
    global_position: Option<f64>,
    in_flight: f64,
) -> bool {
    match mode {
        StrategyMode::Normal => {
            !entry_stopped(side, &params.limits, position, in_flight, params.quantity)
                && !params.global_skew.is_some_and(|global_skew| {
                    entry_stopped(
                        side,
                        &global_skew.limits,
                        global_position.unwrap_or(0.0),
                        in_flight,
                        params.quantity,
                    )
                })
        }
        StrategyMode::NormalPaused
        | StrategyMode::ReducePositionPaused
        | StrategyMode::NormalOutsideTradingHours
        | StrategyMode::ReducePositionOutsideTradingHours
        | StrategyMode::Stopped => false,
        StrategyMode::ReducePosition => match side {
            Side::Buy => position + in_flight < 0.0,
            Side::Sell => position + in_flight > 0.0,
        },
    }
}

/// Whether `side` would grow a position that has reached `iterations_max`, or
/// whose position plus `in_flight` has reached `iterations_max_with_inflights`.
fn entry_stopped(
    side: Side,
    limits: &IterationLimits,
    position: f64,
    in_flight: f64,
    quantity: f64,
) -> bool {
    let at = |position: f64, threshold: f64| {
        let grows = match side {
            Side::Buy => position > 0.0,
            Side::Sell => position < 0.0,
        };
        grows && reached(iterations(position, quantity), threshold)
    };
    at(position, limits.iterations_max)
        || at(position + in_flight, limits.iterations_max_with_inflights)
}

/// The quantity to order on `side`: `quantity`, clipped in
/// [`StrategyMode::ReducePosition`] to the `position` it reduces and put on
/// the venue's size grid, so float residue in the position never makes a
/// size the venue refuses. 0 when there is nothing tradable to send; the
/// caller still checks the order is worth the venue's minimum at its price
/// ([`OrderSizeRules::meets_minimum`]).
pub(crate) fn order_quantity(
    side: Side,
    quantity: f64,
    mode: StrategyMode,
    position: f64,
    rules: &OrderSizeRules,
) -> f64 {
    let quantity = clipped_quantity(side, quantity, mode, position);
    if mode == StrategyMode::ReducePosition {
        rules.on_grid(quantity)
    } else {
        quantity
    }
}

/// `quantity`, or 0 when an order of it at `price` is worth less than the
/// venue's minimum.
pub(crate) fn tradable(quantity: f64, price: f64, rules: &OrderSizeRules) -> f64 {
    if rules.meets_minimum(quantity, price) {
        quantity
    } else {
        0.0
    }
}

fn clipped_quantity(side: Side, quantity: f64, mode: StrategyMode, position: f64) -> f64 {
    if mode != StrategyMode::ReducePosition {
        return quantity;
    }

    match side {
        Side::Buy if position < 0.0 => quantity.min(position.abs()),
        Side::Sell if position > 0.0 => quantity.min(position),
        _ => 0.0,
    }
}

pub(crate) fn edge_bps(side: Side, price: f64, fair_value: f64) -> f64 {
    match side {
        Side::Buy => ((fair_value / price) - 1.0) * 10_000.0,
        Side::Sell => ((price / fair_value) - 1.0) * 10_000.0,
    }
}

/// The limit for an IOC buy: `limit_price` rounded down onto the tick, if the
/// best ask is still at or below it. Rounding down never gives up edge, and a
/// venue may refuse a price off its tick rather than round it. The IOC's size
/// does not depend on the book: every unit it fills is within the limit, and
/// what does not fill expires.
pub(crate) fn executable_buy(asks: &[BookLevel], limit_price: f64, tick_size: f64) -> Option<f64> {
    let ask = asks.first()?;
    let limit_price = limit_on_tick(limit_price, tick_size, f64::floor);
    (ask.price <= limit_price).then_some(limit_price)
}

/// The limit for an IOC sell: `limit_price` rounded up onto the tick, if the
/// best bid is still at or above it; see [`executable_buy`].
pub(crate) fn executable_sell(bids: &[BookLevel], limit_price: f64, tick_size: f64) -> Option<f64> {
    let bid = bids.first()?;
    let limit_price = limit_on_tick(limit_price, tick_size, f64::ceil);
    (bid.price >= limit_price).then_some(limit_price)
}

/// Whole-number inverse of `spacing` when `1 / spacing` is an integer, so
/// multiplying or dividing by it avoids binary float noise in `spacing` itself
/// (such as `0.01` or `1e-12`).
fn whole_units_per_one(spacing: f64) -> Option<f64> {
    let per_unit = (1.0 / spacing).round();
    (per_unit >= 1.0 && (per_unit * spacing - 1.0).abs() <= 1e-12).then_some(per_unit)
}

/// `price / spacing` rounded by `round`, snapping a value already on the grid
/// to within float error to that grid index rather than a whole step away.
///
/// The snap tolerance is capped well below one tick (`1e-6` ticks) so fine
/// ticks near `1.0` (such as `1e-12`, where `|ticks| ~ 1e12`) never turn
/// directional rounding (`floor` / `ceil`) into nearest rounding.
pub(crate) fn snap_to_grid_index(price: f64, spacing: f64, round: fn(f64) -> f64) -> f64 {
    let ticks = match whole_units_per_one(spacing) {
        Some(per_unit) => price * per_unit,
        None => price / spacing,
    };
    let nearest = ticks.round();
    if grid_index_to_price(nearest, spacing) == price {
        return nearest;
    }
    let tolerance = (1e-9 * nearest.abs().max(1.0)).min(1e-6);
    if (ticks - nearest).abs() <= tolerance {
        nearest
    } else {
        round(ticks)
    }
}

/// Converts a whole grid index `ticks` back to a price on `spacing`, dividing
/// by a whole number so `9999` ticks of `0.01` is `99.99` rather than
/// `99.99000000000001`, and `3004` of `0.03` is `90.12` rather than
/// `90.11999999999999`.
pub(crate) fn grid_index_to_price(ticks: f64, spacing: f64) -> f64 {
    if let Some(per_unit) = whole_units_per_one(spacing) {
        return ticks / per_unit;
    }
    let mut scale = 1.0;
    while scale <= 1e15 {
        let steps = (spacing * scale).round();
        if steps >= 1.0 && (spacing * scale - steps).abs() <= 1e-12 * steps {
            return ticks * steps / scale;
        }
        scale *= 10.0;
    }
    ticks * spacing
}

/// `price` rounded onto the tick by `round`, snapping a price already on the
/// tick to within float error, such as 100 * (1 - 1 bp) on a 0.01 tick, to
/// that tick rather than a whole tick away. A tick whose inverse is a whole
/// number divides by that inverse, so 9999 ticks of 0.01 is 99.99, not
/// 99.99000000000001.
fn limit_on_tick(price: f64, tick_size: f64, round: fn(f64) -> f64) -> f64 {
    if tick_size <= 0.0 {
        return price;
    }
    let ticks = snap_to_grid_index(price, tick_size, round);
    grid_index_to_price(ticks, tick_size)
}

pub(crate) fn round_down_to_tick(price: f64, tick_size: f64) -> f64 {
    limit_on_tick(price, tick_size, f64::floor)
}

pub(crate) fn round_up_to_tick(price: f64, tick_size: f64) -> f64 {
    limit_on_tick(price, tick_size, f64::ceil)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directional_tick_rounding_never_crosses_requested_price_on_fine_ticks() {
        // Near price 1.0 with tick = 1e-12, |ticks| ~ 1e12; an uncapped
        // relative tolerance of 1e-9 * |ticks| (~1,000 ticks) would turn
        // floor/ceil into nearest rounding.
        let displayed = 0.987_532_520_703_500_8;
        let bid = round_down_to_tick(displayed, 1e-12);
        let ask = round_up_to_tick(displayed, 1e-12);
        assert_eq!(bid, 0.987_532_520_703);
        assert_eq!(ask, 0.987_532_520_704);
        assert!(bid <= displayed, "bid {bid} rounded above {displayed}");
        assert!(ask >= displayed, "ask {ask} rounded below {displayed}");

        // Exact grid prices on 1e-12 stay exact in both directions.
        let exact_12 = 0.987_532_520_704;
        assert_eq!(round_down_to_tick(exact_12, 1e-12), exact_12);
        assert_eq!(round_up_to_tick(exact_12, 1e-12), exact_12);

        // Off-grid prices just below/above a 1e-12 tick respect direction.
        let just_below = 0.987_532_520_703_999;
        let just_above = 0.987_532_520_704_001;
        assert_eq!(round_down_to_tick(just_below, 1e-12), 0.987_532_520_703);
        assert_eq!(round_up_to_tick(just_above, 1e-12), 0.987_532_520_705);

        // Fine 1e-15 tick preserves direction and keeps exact grid prices exact
        // even when `price * 1e15` has >1e-6 binary rounding noise (e.g. 0.55).
        let bid_15 = round_down_to_tick(displayed, 1e-15);
        let ask_15 = round_up_to_tick(displayed, 1e-15);
        assert!(bid_15 <= displayed, "bid_15 {bid_15} > {displayed}");
        assert!(ask_15 >= displayed, "ask_15 {ask_15} < {displayed}");
        for exact_15 in [0.1, 0.3, 0.55, 0.7, 0.99] {
            assert_eq!(round_down_to_tick(exact_15, 1e-15), exact_15);
            assert_eq!(round_up_to_tick(exact_15, 1e-15), exact_15);
        }
        assert_eq!(
            round_up_to_tick(0.55_f64.next_up(), 1e-15),
            0.550_000_000_000_001
        );
        assert_eq!(round_down_to_tick(0.55_f64.next_up(), 1e-15), 0.55);
    }
}
