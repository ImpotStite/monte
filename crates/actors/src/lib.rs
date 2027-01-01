mod aggressor;
mod helpers;
mod order_rules;
mod quoter;

pub use aggressor::Aggressor;
pub use order_rules::OrderSizeRules;
pub use quoter::{Quoter, QuoterPriceChangeMode};

use monte_core::{ActorId, BookEvent, InstrumentId, InternalOrderId, Side, Timestamp};
use monte_signals::SignalSnapshot;
use std::borrow::Cow;
use std::ops::RangeInclusive;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorOrderStatus {
    PendingSubmit,
    /// On the book: accepted, and not yet fully filled, canceled, or expired.
    /// A partial fill leaves the order resting with less remaining.
    Resting,
    Filled,
    PendingCancel,
    Canceled,
    Rejected,
    Expired,
}

/// The edge an Actor can price from, in basis points: `None` while the Signal
/// is invalid, not finite or negative.
pub fn usable_edge_bps(snapshot: &SignalSnapshot) -> Option<f64> {
    snapshot
        .value
        .as_f64()
        .filter(|value| snapshot.is_valid && value.is_finite() && *value >= 0.0)
}

/// The order an actor treats as its resting order on `side`: a live or
/// pending-submit order first, then one pending cancel, then any other.
pub fn preferred_resting_order(
    resting_orders: &[RestingOrder],
    side: Side,
) -> Option<&RestingOrder> {
    resting_orders
        .iter()
        .filter(|order| order.side == side)
        .min_by_key(|order| resting_order_priority(order.status))
}

fn resting_order_priority(status: ActorOrderStatus) -> u8 {
    match status {
        ActorOrderStatus::PendingSubmit | ActorOrderStatus::Resting => 0,
        ActorOrderStatus::PendingCancel => 1,
        ActorOrderStatus::Filled
        | ActorOrderStatus::Canceled
        | ActorOrderStatus::Rejected
        | ActorOrderStatus::Expired => 2,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StrategyMode {
    Normal,
    ReducePosition,
    NormalPaused,
    ReducePositionPaused,
    /// `Normal` or `ReducePosition` outside the strategy's trading hours: only
    /// cancels, until the next window opens.
    NormalOutsideTradingHours,
    ReducePositionOutsideTradingHours,
    Stopped,
}

impl StrategyMode {
    pub fn is_paused(self) -> bool {
        matches!(self, Self::NormalPaused | Self::ReducePositionPaused)
    }

    pub fn is_outside_trading_hours(self) -> bool {
        matches!(
            self,
            Self::NormalOutsideTradingHours | Self::ReducePositionOutsideTradingHours
        )
    }

    pub fn allows_only_cancels(self) -> bool {
        self.is_paused() || self.is_outside_trading_hours() || self == Self::Stopped
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RestingOrder {
    pub internal_order_id: InternalOrderId,
    pub side: Side,
    /// What the order rests at now. On `PENDLELOB` an order fixes a rate, so
    /// its price moves with time from the one submitted.
    pub price: f64,
    /// How far the venue's displayed price for this order can be from `price`.
    /// Nonzero only where the price of a resting order moves with time, which
    /// also takes it off the tick grid.
    pub price_slack: f64,
    /// Remaining quantity.
    pub remaining_quantity: f64,
    /// Quantity already filled on this order.
    pub filled_quantity: f64,
    pub status: ActorOrderStatus,
    /// For the new order of a modify, the order it replaces. Until the venue
    /// answers, both are listed, but at most one of them can end up resting.
    pub parent_internal_order_id: Option<InternalOrderId>,
    pub modify_group: Option<ModifyGroup>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ModifyGroup {
    /// Original submit, even when intermediate versions have already ended.
    Shared(InternalOrderId),
    /// Already executed quantity is additional to any surviving version.
    AwaitingFill,
}

/// The actor's own IOC orders that the venue has not answered yet, per side:
/// their unfilled quantity, and the most aggressive limit among them (the
/// highest buy, the lowest sell). A fill or expiry takes an order out.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct InFlightIoc {
    pub buy: f64,
    pub sell: f64,
    pub buy_limit: Option<f64>,
    pub sell_limit: Option<f64>,
}

/// What an Actor sees on one cycle. It borrows the book and the resting
/// orders from the strategy rather than copying them: the strategy builds a
/// context for every Actor on most replayed packets, and copying them cost an
/// allocation and a reference count per order every time. Tests own theirs.
#[derive(Clone, Debug, PartialEq)]
pub struct ActorContext<'a> {
    pub instrument_position: f64,
    pub global_position: Option<f64>,
    pub mode: StrategyMode,
    pub fair_value: SignalSnapshot,
    /// The Quoter's `bid_valuation`, if it has one: the bid is priced and
    /// maintained against it instead of `fair_value`.
    pub bid_fair_value: Option<SignalSnapshot>,
    /// The Quoter's `ask_valuation`, if it has one; see `bid_fair_value`.
    pub ask_fair_value: Option<SignalSnapshot>,
    /// The edge per side in basis points, before position skew, if the
    /// Actor's `baseline_edge_bps` is a Signal rather than a number. While it
    /// is invalid or negative, the Actor does not trade.
    pub edge_signal: Option<SignalSnapshot>,
    pub book: Cow<'a, BookEvent>,
    pub tick_size: f64,
    /// The venue's size rules, which a reducing order is sized by.
    pub order_rules: OrderSizeRules,
    pub can_cancel_pending_submit: bool,
    pub resting_orders: Cow<'a, [RestingOrder]>,
    /// IOC orders are never resting, so `resting_orders` leaves them out.
    pub in_flight_ioc: InFlightIoc,
    /// The venue refused a request over its rate limit and new orders on it
    /// are muted for now. An order the Actor would reprice is cancelled
    /// instead, so it does not rest at a price the strategy moved away from.
    pub submits_muted: bool,
    /// Per-side submit muting (`[buy, sell]`) set while the submit-reject
    /// policy blocks that side. Read through [`Self::submits_muted_on`], which
    /// also includes venue-wide `submits_muted`.
    pub side_submits_muted: [bool; 2],
}

impl ActorContext<'_> {
    /// Whether new submits on `side` are muted — either venue-wide by
    /// rate-limit backoff or for this Actor's side by the submit-reject
    /// policy.
    pub fn submits_muted_on(&self, side: Side) -> bool {
        let side_muted = match side {
            Side::Buy => self.side_submits_muted[0],
            Side::Sell => self.side_submits_muted[1],
        };
        self.submits_muted || side_muted
    }
    pub fn fair_value_number(&self) -> Option<f64> {
        if !self.fair_value.is_valid {
            return None;
        }
        self.fair_value.value.as_f64()
    }

    /// The `edge_signal`'s value. `None` while it is invalid, not finite or
    /// negative, or if the Actor has none. A negative edge would bid above
    /// fair value and offer below it.
    pub fn edge_signal_number(&self) -> Option<f64> {
        self.edge_signal.as_ref().and_then(usable_edge_bps)
    }

    /// The value one side is priced against: its own valuation where the
    /// Actor has one, else `fair_value`. `None` while `fair_value` or that
    /// side's valuation is invalid.
    pub fn side_fair_value_number(&self, side: Side) -> Option<f64> {
        let fair_value = self.fair_value_number()?;
        let side_fair_value = match side {
            Side::Buy => self.bid_fair_value.as_ref(),
            Side::Sell => self.ask_fair_value.as_ref(),
        };
        match side_fair_value {
            None => Some(fair_value),
            Some(snapshot) if snapshot.is_valid => snapshot.value.as_f64(),
            Some(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum OrderIntent {
    SubmitLimit {
        actor_id: ActorId,
        instrument: InstrumentId,
        side: Side,
        price: f64,
        quantity: f64,
        post_only: bool,
    },
    ModifyLimit {
        actor_id: ActorId,
        instrument: InstrumentId,
        side: Side,
        price: f64,
        quantity: f64,
    },
    Cancel {
        actor_id: ActorId,
        instrument: InstrumentId,
        side: Side,
    },
    /// Cancel every cancellable order for this Actor on one side.
    CancelAllForSide {
        actor_id: ActorId,
        instrument: InstrumentId,
        side: Side,
    },
    CancelOrder {
        actor_id: ActorId,
        instrument: InstrumentId,
        internal_order_id: InternalOrderId,
    },
    SubmitIoc {
        actor_id: ActorId,
        instrument: InstrumentId,
        side: Side,
        limit_price: f64,
        quantity: f64,
    },
    CancelAllForActor {
        actor_id: ActorId,
        instrument: InstrumentId,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum ActorOrderEventKind {
    /// An earlier modify executed last and its quote is resting again.
    ModifyOvertaken,
    Accepted,
    Rejected {
        reason: String,
    },
    /// A modify was refused because its parent is not live on the venue. No
    /// cooldown holds back the next one, unlike after other rejects.
    ModifyParentNotLive,
    CancelAccepted,
    CancelRejected {
        reason: String,
    },
    Filled {
        fill_id: String,
        price: f64,
        quantity: f64,
        fee_quote: f64,
    },
    /// The venue cancelled an earlier fill, so the position moved back.
    FillReversed {
        fill_id: String,
    },
    Expired,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ActorOrderEvent {
    pub timestamp: Timestamp,
    pub internal_order_id: InternalOrderId,
    pub actor_id: ActorId,
    pub instrument: InstrumentId,
    pub side: Side,
    pub status: ActorOrderStatus,
    pub remaining_quantity: f64,
    pub filled_quantity: f64,
    pub event: ActorOrderEventKind,
}

/// The value each side is priced against. Both are the Actor's `valuation`
/// unless that side has its own; see [`ActorContext::side_fair_value_number`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SideFairValues {
    pub bid: f64,
    pub ask: f64,
}

impl SideFairValues {
    /// `None` while `fair_value` or a side valuation the Actor has is invalid.
    /// `fair_value` must be valid even if each side has its own valuation,
    /// because an Actor cancels both sides without it.
    pub fn new(
        fair_value: &SignalSnapshot,
        bid: Option<&SignalSnapshot>,
        ask: Option<&SignalSnapshot>,
    ) -> Option<Self> {
        let number =
            |snapshot: &SignalSnapshot| snapshot.value.as_f64().filter(|_| snapshot.is_valid);
        let fair_value = number(fair_value)?;
        Some(Self {
            bid: bid.map_or(Some(fair_value), number)?,
            ask: ask.map_or(Some(fair_value), number)?,
        })
    }
}

/// The fair values, for each side, at which an Actor leaves its orders alone.
#[derive(Clone, Debug, PartialEq)]
pub struct HoldRange {
    pub bid: RangeInclusive<f64>,
    pub ask: RangeInclusive<f64>,
}

impl HoldRange {
    pub fn contains(&self, fair: SideFairValues) -> bool {
        self.bid.contains(&fair.bid) && self.ask.contains(&fair.ask)
    }
}

pub trait Actor {
    /// Does a blocked limit submit imply the current quote on this side is stale?
    fn cancel_side_on_blocked_submit(&self) -> bool {
        false
    }

    /// A conservative range around `fair` where valid valuations in Normal
    /// mode produce no intents for this position and these resting orders.
    /// Any bid value in its range must hold with any ask value in its own.
    /// Only stateless Actors independent of the book in this range opt in.
    fn hold_range(
        &self,
        _fair: SideFairValues,
        _position: f64,
        _tick: f64,
        _rules: OrderSizeRules,
        _orders: &[RestingOrder],
    ) -> Option<HoldRange> {
        None
    }

    fn id(&self) -> &ActorId;
    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent>;
    fn on_signal_valid_update(&self, ctx: &ActorContext) -> Vec<OrderIntent>;
    fn on_end_of_packet_signal_changed(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }
    fn on_order_event(&self, _ctx: &ActorContext, _event: &ActorOrderEvent) -> Vec<OrderIntent> {
        Vec::new()
    }
    /// This Actor's events from one venue poll, oldest first, handled
    /// together: `ctx` is the state after all of them. Each handler returns
    /// what that state calls for, so an intent two of them return is kept
    /// once, or the same order would be submitted twice.
    fn on_order_events(&self, ctx: &ActorContext, events: &[&ActorOrderEvent]) -> Vec<OrderIntent> {
        order_event_intents(self, ctx, events.iter().copied())
    }
}

/// `actor`'s `on_order_event` for each of `events`, with an intent an
/// earlier event already returned kept once.
pub fn order_event_intents<'a, A: Actor + ?Sized>(
    actor: &A,
    ctx: &ActorContext,
    events: impl IntoIterator<Item = &'a ActorOrderEvent>,
) -> Vec<OrderIntent> {
    let mut intents: Vec<OrderIntent> = Vec::new();
    for event in events {
        let earlier = intents.len();
        for intent in actor.on_order_event(ctx, event) {
            if !intents[..earlier].contains(&intent) {
                intents.push(intent);
            }
        }
    }
    intents
}

#[derive(Clone, Debug, PartialEq)]
pub struct ActorParams {
    pub id: ActorId,
    pub instrument: InstrumentId,
    pub quantity: f64,
    /// Where the instrument position, counted in iterations (`|position| /
    /// quantity`), stops the entry side and, for a Quoter, widens it.
    pub limits: IterationLimits,
    /// The edge per side before position skew, or `None` when a Signal gives
    /// it; see [`ActorContext::edge_signal`].
    pub baseline_edge_bps: Option<f64>,
    pub prop_skew_entry: f64,
    pub prop_skew_exit: f64,
    pub global_skew: Option<GlobalSkewParams>,
}

/// Position limits in iterations: a position of `n × quantity` is `n`
/// iterations. The entry side (the one that grows the position) stops at
/// `iterations_max`. Skew grows linearly with iterations up to its full value at
/// `iterations_widen` for a Quoter, or at `iterations_max` for an Aggressor. With
/// `iterations_widen == iterations_max` a Quoter skews and stops like the old
/// `max_position = iterations_max × quantity`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct IterationLimits {
    pub iterations_max: f64,
    /// Iterations of position plus in-flight IOCs at which an Aggressor's entry
    /// side stops.
    ///
    /// The in-flight part is the unfilled quantity of the Aggressor's
    /// unanswered IOCs on that side. It is at least `iterations_max`, which it
    /// equals by default; set higher, it leaves a buffer for in-flight IOCs
    /// that miss. A Quoter's equals `iterations_max` and has no effect, since a
    /// Quoter sends no IOCs.
    pub iterations_max_with_inflights: f64,
    /// Quoter only: from `iterations_widen` iterations on, the entry side also
    /// takes `prop_skew_entry_widen`, quoting wider before it stops at
    /// `iterations_max`.
    pub widen: Option<Widen>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Widen {
    pub iterations_widen: f64,
    pub prop_skew_entry_widen: f64,
}

impl IterationLimits {
    /// A Quoter's limits: full skew at `iterations_widen`, where the entry side
    /// also widens by `prop_skew_entry_widen`, and one-sided at `iterations_max`.
    pub fn quoter(iterations_widen: f64, iterations_max: f64, prop_skew_entry_widen: f64) -> Self {
        Self {
            iterations_max,
            iterations_max_with_inflights: iterations_max,
            widen: Some(Widen {
                iterations_widen,
                prop_skew_entry_widen,
            }),
        }
    }

    /// An Aggressor's limit: full skew, and no more entering, at `iterations_max`,
    /// or once its in-flight IOCs would take it there.
    pub fn aggressor(iterations_max: f64) -> Self {
        Self {
            iterations_max,
            iterations_max_with_inflights: iterations_max,
            widen: None,
        }
    }

    /// Returns these limits with `iterations_max_with_inflights` set.
    ///
    /// Use it to give an Aggressor a buffer above `iterations_max` for
    /// in-flight IOCs that may miss. The value is not checked here; config
    /// validation and the runtime build require it to be at least
    /// `iterations_max`.
    pub fn with_inflights(mut self, iterations_max_with_inflights: f64) -> Self {
        self.iterations_max_with_inflights = iterations_max_with_inflights;
        self
    }
}

/// The same limits and skew applied to the global position, in iterations
/// of this actor's quantity.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GlobalSkewParams {
    pub limits: IterationLimits,
    pub prop_skew_global_entry: f64,
    pub prop_skew_global_exit: f64,
}

impl ActorParams {
    /// The edge before position skew: the configured number, or the Signal's
    /// value. `None` while that Signal is unusable, which stops trading just
    /// like an invalid valuation.
    fn unskewed_edge_bps(&self, ctx: &ActorContext) -> Option<f64> {
        self.baseline_edge_bps.or_else(|| ctx.edge_signal_number())
    }

    pub fn new(
        id: impl Into<ActorId>,
        instrument: impl Into<InstrumentId>,
        quantity: f64,
        limits: IterationLimits,
        baseline_edge_bps: impl Into<Option<f64>>,
        prop_skew_entry: f64,
        prop_skew_exit: f64,
    ) -> Self {
        Self {
            id: id.into(),
            instrument: instrument.into(),
            quantity,
            limits,
            baseline_edge_bps: baseline_edge_bps.into(),
            prop_skew_entry,
            prop_skew_exit,
            global_skew: None,
        }
    }

    pub fn with_global_skew(
        mut self,
        limits: IterationLimits,
        prop_skew_global_entry: f64,
        prop_skew_global_exit: f64,
    ) -> Self {
        self.global_skew = Some(GlobalSkewParams {
            limits,
            prop_skew_global_entry,
            prop_skew_global_exit,
        });
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helpers::{side_allowed, skewed_edges};
    use monte_core::BookLevel;
    use monte_signals::{SignalSnapshot, SignalValue};

    /// (buy edge, sell edge) in bps, rounded to stay clear of float noise.
    fn edges(params: &ActorParams, position: f64, global_position: Option<f64>) -> (f64, f64) {
        let baseline = params.baseline_edge_bps.unwrap();
        let edges = skewed_edges(params, baseline, position, global_position);
        let round = |edge: f64| (edge * 1e9).round() / 1e9;
        (round(edges.buy_edge_bps), round(edges.sell_edge_bps))
    }

    fn allowed(params: &ActorParams, position: f64, global_position: Option<f64>) -> (bool, bool) {
        let side = |side| {
            side_allowed(
                side,
                params,
                StrategyMode::Normal,
                position,
                global_position,
                0.0,
            )
        };
        (side(Side::Buy), side(Side::Sell))
    }

    /// Quantity 0.1, so a position of `n / 10` is `n` iterations. Baseline 10
    /// bps, entry skew 0.5, exit skew 0.25, widen 1.0 from 2 iterations,
    /// one-sided from 4.
    fn iteration_quoter_params() -> ActorParams {
        ActorParams::new(
            "Quoter:q1",
            "KURU1.MONUSDC",
            0.1,
            IterationLimits::quoter(2.0, 4.0, 1.0),
            10.0,
            0.5,
            0.25,
        )
    }

    #[test]
    fn quoter_skews_linearly_to_iterations_widen_then_widens_then_goes_one_sided() {
        let params = iteration_quoter_params();
        // Flat: baseline both sides.
        assert_eq!(edges(&params, 0.0, None), (10.0, 10.0));
        // 1 of 2 iterations long: half the skew; buy is the entry side.
        assert_eq!(edges(&params, 0.1, None), (12.5, 8.75));
        // At iterations_widen: full skew plus the widen.
        assert_eq!(edges(&params, 0.2, None), (25.0, 7.5));
        // Between iterations_widen and iterations_max: the same; the skew stays full.
        assert_eq!(edges(&params, 0.3, None), (25.0, 7.5));
        assert_eq!(allowed(&params, 0.3, None), (true, true));
        // At iterations_max the entry side stops; the exit side keeps its full
        // exit skew.
        assert_eq!(allowed(&params, 0.4, None), (false, true));
        assert_eq!(edges(&params, 0.4, None).1, 7.5);
        // Short mirrors long.
        assert_eq!(edges(&params, -0.3, None), (7.5, 25.0));
        assert_eq!(allowed(&params, -0.4, None), (true, false));
        // Just under iterations_widen: no widen yet.
        assert_eq!(edges(&params, 0.19, None), (14.75, 7.625));

        // 0.3 / 0.1 is 2.9999999999999996 in f64: still 3 iterations, so it
        // reaches iterations_widen = 3 (widen) and iterations_max = 3 (stop).
        assert!(std::hint::black_box(0.3_f64) / 0.1 < 3.0);
        let widen_at_3 = ActorParams {
            limits: IterationLimits::quoter(3.0, 4.0, 1.0),
            ..params.clone()
        };
        assert_eq!(edges(&widen_at_3, 0.3, None), (25.0, 7.5));
        let stop_at_3 = ActorParams {
            limits: IterationLimits::quoter(2.0, 3.0, 1.0),
            ..params.clone()
        };
        assert_eq!(allowed(&stop_at_3, 0.3, None), (false, true));
    }

    #[test]
    fn aggressor_skews_to_iterations_max_and_stops_there_without_widening() {
        let params = ActorParams::new(
            "Aggressor:a1",
            "KURU1.MONUSDC",
            0.1,
            IterationLimits::aggressor(4.0),
            10.0,
            0.5,
            0.25,
        );
        assert_eq!(edges(&params, 0.2, None), (12.5, 8.75));
        assert_eq!(edges(&params, 0.39, None), (14.875, 7.5625));
        assert_eq!(allowed(&params, 0.39, None), (true, true));
        assert_eq!(allowed(&params, 0.4, None), (false, true));
        assert_eq!(allowed(&params, -0.4, None), (true, false));
    }

    #[test]
    fn global_position_skews_widens_and_stops_independently() {
        // Global: entry skew 0.2, exit 0.1, widen 0.4 from 1 iteration,
        // one-sided from 3, in iterations of this actor's quantity.
        let params = iteration_quoter_params().with_global_skew(
            IterationLimits::quoter(1.0, 3.0, 0.4),
            0.2,
            0.1,
        );
        // Local flat, global half way to global_iterations_widen long.
        assert_eq!(edges(&params, 0.0, Some(0.05)), (11.0, 9.5));
        // Local 1 iteration long, global past global_iterations_widen short: buy is
        // the local entry side and the global exit side, sell the reverse.
        // buy  = 10 × (1 + 0.5 × 0.5 − 0.1)
        // sell = 10 × (1 − 0.25 × 0.5 + 0.2 + 0.4)
        assert_eq!(edges(&params, 0.1, Some(-0.15)), (11.5, 14.75));
        // Global at global_iterations_max short stops selling even though the
        // instrument position is long.
        assert_eq!(allowed(&params, 0.1, Some(-0.3)), (true, false));
        // Both at their limits on opposite sides: neither side quotes.
        assert_eq!(allowed(&params, 0.4, Some(-0.3)), (false, false));
    }

    fn both_sides(fair: f64) -> SideFairValues {
        SideFairValues {
            bid: fair,
            ask: fair,
        }
    }

    /// Every pair of a bid and an ask value in the range must leave the quotes
    /// alone, whatever the book, in each mode and with or without side
    /// valuations.
    #[test]
    fn hold_range_only_suppresses_empty_decisions() {
        let at = |range: &RangeInclusive<f64>, i: usize| {
            range.start() + (range.end() - range.start()) * i as f64 / 10.0
        };
        let mut checked = 0;
        for mode in [
            QuoterPriceChangeMode::CancelAndSubmit,
            QuoterPriceChangeMode::Modify,
        ] {
            for maintain in [0.2, 0.4, 0.6, 0.8] {
                for improve in [0.2, 0.4, 0.6, 0.8, 1.0] {
                    let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
                        sample_actor_params("quoter"),
                        maintain,
                        improve,
                        mode,
                        true,
                    );
                    for position in [-100_000.0, -500.0, 0.0, 500.0, 100_000.0] {
                        for (bid, ask) in [
                            (None, None),
                            (Some(99.9), None),
                            (None, Some(100.07)),
                            (Some(99.93), Some(100.2)),
                        ] {
                            let mut context = ctx(position, StrategyMode::Normal, true, Vec::new());
                            context.bid_fair_value = bid.map(|value| number_snapshot(value, true));
                            context.ask_fair_value = ask.map(|value| number_snapshot(value, true));
                            let orders: Vec<_> = quoter
                                .on_signal_update(&context)
                                .into_iter()
                                .filter_map(|intent| match intent {
                                    OrderIntent::SubmitLimit {
                                        side,
                                        price,
                                        quantity,
                                        ..
                                    } => Some(resting_order(side, price, quantity / 2.0)),
                                    _ => None,
                                })
                                .collect();
                            assert!(!orders.is_empty());
                            let fair = SideFairValues::new(
                                &context.fair_value,
                                context.bid_fair_value.as_ref(),
                                context.ask_fair_value.as_ref(),
                            )
                            .unwrap();
                            let range = quoter
                                .hold_range(
                                    fair,
                                    position,
                                    context.tick_size,
                                    context.order_rules,
                                    &orders,
                                )
                                .unwrap();
                            assert!(range.contains(fair));
                            context.resting_orders = Cow::Owned(orders);
                            // A book that every quote crosses would stop a
                            // post-only reprice, so holding must not read it.
                            for crossing in [false, true] {
                                if crossing {
                                    context.book = Cow::Owned(BookEvent::new(
                                        "KURU1.MONUSDC",
                                        vec![BookLevel::new(150.0, 1.0)],
                                        vec![BookLevel::new(50.0, 1.0)],
                                    ));
                                }
                                for i in 0..=10 {
                                    for k in 0..=10 {
                                        let values = [at(&range.bid, i), at(&range.ask, k)];
                                        // The main value prices neither side here.
                                        let [bid, ask] =
                                            values.map(|value| Some(number_snapshot(value, true)));
                                        context.bid_fair_value = bid;
                                        context.ask_fair_value = ask;
                                        assert!(quoter.on_signal_update(&context).is_empty());
                                        checked += 1;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(checked, 2 * 20 * 5 * 4 * 2 * 121);
    }

    /// Just past each end of a side's range, that side alone reprices, so the
    /// property above is not met by a range that is merely too narrow.
    #[test]
    fn each_side_of_a_hold_range_ends_where_that_side_reprices() {
        for mode in [
            QuoterPriceChangeMode::CancelAndSubmit,
            QuoterPriceChangeMode::Modify,
        ] {
            let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
                sample_actor_params("quoter"),
                0.5,
                0.5,
                mode,
                false,
            );
            let orders = vec![
                resting_order(Side::Buy, 99.88, 1000.0),
                resting_order(Side::Sell, 100.12, 1000.0),
            ];
            let fair = SideFairValues {
                bid: 99.9,
                ask: 100.1,
            };
            let range = quoter
                .hold_range(fair, 0.0, 0.01, OrderSizeRules::default(), &orders)
                .unwrap();
            let mut context = ctx(0.0, StrategyMode::Normal, true, orders);
            let step = 0.001;
            for (bid, ask, side) in [
                (range.bid.start() - step, 100.1, Side::Buy),
                (range.bid.end() + step, 100.1, Side::Buy),
                (99.9, range.ask.start() - step, Side::Sell),
                (99.9, range.ask.end() + step, Side::Sell),
            ] {
                assert!(!range.contains(SideFairValues { bid, ask }));
                context.bid_fair_value = Some(number_snapshot(bid, true));
                context.ask_fair_value = Some(number_snapshot(ask, true));
                let intents = quoter.on_signal_update(&context);
                assert!(!intents.is_empty(), "{mode:?} {side:?} at {bid}, {ask}");
                assert!(intents.iter().all(|intent| matches!(
                    intent,
                    OrderIntent::SubmitLimit { side: s, .. }
                        | OrderIntent::ModifyLimit { side: s, .. }
                        | OrderIntent::Cancel { side: s, .. } if *s == side
                )));
            }
        }
    }

    /// An invalid valuation has no value to hold at, even one that prices
    /// neither side, since each cancels orders.
    #[test]
    fn side_fair_values_need_every_valuation_valid() {
        let good = number_snapshot(100.0, true);
        let bad = number_snapshot(100.0, false);
        let (bid, ask) = (number_snapshot(99.0, true), number_snapshot(101.0, true));
        assert_eq!(
            SideFairValues::new(&good, None, None),
            Some(both_sides(100.0))
        );
        assert_eq!(
            SideFairValues::new(&good, Some(&bid), Some(&ask)),
            Some(SideFairValues {
                bid: 99.0,
                ask: 101.0
            })
        );
        let quoter = sample_quoter();
        for (fair, bid, ask) in [
            (&bad, Some(&bid), Some(&ask)),
            (&good, Some(&bad), None),
            (&good, None, Some(&bad)),
        ] {
            assert_eq!(SideFairValues::new(fair, bid, ask), None);
            let orders = vec![
                resting_order(Side::Buy, 99.98, 1000.0),
                resting_order(Side::Sell, 100.02, 1000.0),
            ];
            let mut context = ctx(0.0, StrategyMode::Normal, true, orders);
            context.fair_value = fair.clone();
            context.bid_fair_value = bid.cloned();
            context.ask_fair_value = ask.cloned();
            assert!(!quoter.on_signal_update(&context).is_empty());
        }
    }

    #[test]
    fn hold_range_excludes_pending_duplicate_and_untradable_quotes() {
        let quoter = Quoter::new(sample_actor_params("quoter"), 0.5);
        let mut orders = vec![
            resting_order(Side::Buy, 99.98, 1000.0),
            resting_order(Side::Sell, 100.02, 1000.0),
        ];
        let mut rules = OrderSizeRules::default();
        let hold = |rules, orders: &[RestingOrder]| {
            quoter.hold_range(both_sides(100.0), 0.0, 0.01, rules, orders)
        };
        assert!(hold(rules, &orders).unwrap().contains(both_sides(100.0)));
        rules.min_notional = 100_000.0;
        assert!(hold(rules, &orders).is_none());
        rules.min_notional = 0.0;
        orders.push(orders[0].clone());
        assert!(hold(rules, &orders).is_none());
        orders.pop();
        orders[1].status = ActorOrderStatus::PendingCancel;
        assert!(hold(rules, &orders).is_none());
    }

    #[test]
    fn edge_signal_is_skewed_and_sets_the_zero_edge_band() {
        let mut params = sample_actor_params("Quoter:q1");
        params.baseline_edge_bps = None;
        let quoter = Quoter::new(params.clone(), 0.5);
        let mut context = ctx(50_000.0, StrategyMode::Normal, true, vec![]);
        for (value, bid, ask) in [
            (2.0, 99.97, 100.02),
            (4.0, 99.94, 100.03),
            (8.0, 99.88, 100.06),
        ] {
            context.edge_signal = Some(SignalSnapshot {
                value: SignalValue::Number(value),
                is_valid: true,
            });
            assert_eq!(
                quoter.on_signal_update(&context),
                vec![submit_limit(Side::Buy, bid), submit_limit(Side::Sell, ask)]
            );
        }

        // A negative edge would quote through fair value, so it pulls quotes.
        context.edge_signal.as_mut().unwrap().value = SignalValue::Number(-1.0);
        assert!(matches!(
            quoter.on_signal_update(&context).as_slice(),
            [OrderIntent::CancelAllForActor { .. }]
        ));
        context.edge_signal.as_mut().unwrap().value = SignalValue::Number(8.0);

        // With zero exit edge, both boundaries use the Signal's 8 bps.
        // Orders 3 bps either side of fair would move with a 2 bps scale.
        params.prop_skew_exit = 1.0;
        context.instrument_position = 100_000.0;
        let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
            params,
            0.5,
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        );
        for price in [99.97, 100.03] {
            context.resting_orders = Cow::Owned(vec![resting_order(Side::Sell, price, 1000.0)]);
            assert!(quoter.on_signal_update(&context).is_empty());
        }
        context.resting_orders = Cow::Owned(vec![
            resting_order(Side::Sell, 100.03, 1000.0),
            resting_order(Side::Sell, 100.04, 1000.0),
        ]);
        assert!(
            quoter
                .with_levels(2, Some(0.01))
                .on_signal_update(&context)
                .is_empty()
        );
    }

    #[test]
    fn aggressor_requires_a_valid_finite_edge_even_when_the_book_crosses() {
        let mut params = sample_actor_params("Aggressor:a1");
        params.limits = IterationLimits::aggressor(100.0);
        params.baseline_edge_bps = None;
        let actor = Aggressor::new(params);
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.fair_value.value = SignalValue::Number(102.0);
        for (value, is_valid) in [
            (3.0, false),
            (f64::NAN, true),
            (f64::INFINITY, true),
            (f64::NEG_INFINITY, true),
            (-1.0, true),
        ] {
            context.edge_signal = Some(SignalSnapshot {
                value: SignalValue::Number(value),
                is_valid,
            });
            assert!(actor.on_signal_update(&context).is_empty());
        }
        context.edge_signal = Some(SignalSnapshot {
            value: SignalValue::Number(4.0),
            is_valid: true,
        });
        assert!(matches!(
            actor.on_signal_update(&context).as_slice(),
            [OrderIntent::SubmitIoc {
                limit_price: 101.95,
                ..
            }]
        ));
    }

    #[test]
    fn quoter_submits_symmetric_quotes_when_flat() {
        let quoter = sample_quoter();
        let intents = quoter.on_signal_update(&ctx(0.0, StrategyMode::Normal, true, vec![]));

        assert_eq!(
            intents,
            vec![
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.98,
                    quantity: 1000.0,
                    post_only: false,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 100.02,
                    quantity: 1000.0,
                    post_only: false,
                },
            ]
        );
    }

    #[test]
    fn post_only_quoter_skips_quotes_that_would_cross_the_book() {
        let quoter = Quoter::with_price_change_mode_and_post_only(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
            true,
        );
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());

        assert!(quoter.on_signal_update(&context).is_empty());
    }

    #[test]
    fn post_only_quoter_cancels_without_replacing_when_reprice_would_cross() {
        let quoter = Quoter::with_price_change_mode_and_post_only(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
            true,
        );
        let mut context = ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![resting_order(Side::Buy, 99.97, 1000.0)],
        );
        context.book = Cow::Owned(crossed_book());

        assert_eq!(
            quoter.on_signal_update(&context),
            vec![OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }]
        );
    }

    #[test]
    fn post_only_submit_then_cancel_quoter_cancels_when_reprice_would_cross() {
        let quoter = Quoter::with_price_change_mode_and_post_only(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
            true,
        );
        let mut context = ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![resting_order(Side::Buy, 99.97, 1000.0)],
        );
        context.book = Cow::Owned(crossed_book());

        assert_eq!(
            quoter.on_signal_update(&context),
            vec![OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }]
        );
    }

    #[test]
    fn quoter_skews_when_long() {
        let quoter = sample_quoter();
        let intents = quoter.on_signal_update(&ctx(50_000.0, StrategyMode::Normal, true, vec![]));

        assert_eq!(
            intents,
            vec![
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.97,
                    quantity: 1000.0,
                    post_only: false,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 100.02,
                    quantity: 1000.0,
                    post_only: false,
                },
            ]
        );
    }

    #[test]
    fn quoter_cancels_position_increasing_side_at_iterations_max() {
        let quoter = sample_quoter();
        let buy = resting_order(Side::Buy, 99.98, 1000.0);
        let sell = resting_order(Side::Sell, 100.02, 1000.0);
        let resting = vec![buy.clone(), sell.clone()];

        assert_eq!(
            quoter.on_signal_update(&ctx(100_000.0, StrategyMode::Normal, true, resting.clone())),
            vec![cancel_order(&buy)]
        );
        assert_eq!(
            quoter.on_signal_update(&ctx(-100_000.0, StrategyMode::Normal, true, resting)),
            vec![cancel_order(&sell)]
        );
    }

    #[test]
    fn submit_then_cancel_quoter_cancels_bid_acked_at_iterations_max() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
        );
        let old_buy = resting_order(Side::Buy, 100.0, 1000.0);
        let new_buy = resting_order(Side::Buy, 99.98, 1000.0);
        let resting = vec![
            old_buy.clone(),
            new_buy.clone(),
            resting_order(Side::Sell, 100.02, 1000.0),
        ];

        assert_eq!(
            quoter.on_order_event(
                &ctx(100_000.0, StrategyMode::Normal, true, resting),
                &ActorOrderEvent {
                    timestamp: 10,
                    internal_order_id: new_buy.internal_order_id.clone(),
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    status: ActorOrderStatus::Resting,
                    remaining_quantity: 1000.0,
                    filled_quantity: 0.0,
                    event: ActorOrderEventKind::Accepted,
                },
            ),
            vec![cancel_order(&old_buy), cancel_order(&new_buy)]
        );
    }

    #[test]
    fn quoter_only_submits_position_reducing_side_at_iterations_max() {
        let quoter = sample_quoter();

        assert_eq!(
            quoter.on_signal_update(&ctx(100_000.0, StrategyMode::Normal, true, vec![])),
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 100.02,
                quantity: 1000.0,
                post_only: false,
            }]
        );
        assert_eq!(
            quoter.on_signal_update(&ctx(-100_000.0, StrategyMode::Normal, true, vec![])),
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
                post_only: false,
            }]
        );
    }

    #[test]
    fn quoter_cancels_global_position_increasing_side_at_global_iterations_max() {
        let quoter = Quoter::new(
            sample_actor_params("Quoter:q1").with_global_skew(
                IterationLimits::quoter(0.05, 0.1, 0.0),
                0.0,
                0.0,
            ),
            0.5,
        );
        let buy = resting_order(Side::Buy, 99.98, 1000.0);
        let sell = resting_order(Side::Sell, 100.02, 1000.0);
        let resting = vec![buy.clone(), sell.clone()];
        let mut context = ctx(0.0, StrategyMode::Normal, true, resting.clone());
        context.global_position = Some(100.0);

        assert_eq!(quoter.on_signal_update(&context), vec![cancel_order(&buy)]);

        context.global_position = Some(-100.0);
        context.resting_orders = Cow::Owned(resting);
        assert_eq!(quoter.on_signal_update(&context), vec![cancel_order(&sell)]);
    }

    #[test]
    fn quoter_only_submits_global_position_reducing_side_at_global_iterations_max() {
        let quoter = Quoter::new(
            sample_actor_params("Quoter:q1").with_global_skew(
                IterationLimits::quoter(0.05, 0.1, 0.0),
                0.0,
                0.0,
            ),
            0.5,
        );
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.global_position = Some(100.0);

        assert_eq!(
            quoter.on_signal_update(&context),
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                price: 100.02,
                quantity: 1000.0,
                post_only: false,
            }]
        );

        context.global_position = Some(-100.0);
        assert_eq!(
            quoter.on_signal_update(&context),
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
                post_only: false,
            }]
        );
    }

    #[test]
    fn quoter_adds_global_position_skew() {
        let quoter = Quoter::new(
            ActorParams::new(
                "Quoter:q1",
                "KURU1.MONUSDC",
                1000.0,
                IterationLimits::quoter(50.0, 100.0, 0.0),
                10.0,
                0.0,
                0.0,
            )
            .with_global_skew(IterationLimits::quoter(0.1, 0.2, 0.0), 0.5, 0.25),
            0.5,
        );
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.global_position = Some(50.0);

        assert_eq!(
            quoter.on_signal_update(&context),
            vec![
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.87,
                    quantity: 1000.0,
                    post_only: false,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 100.09,
                    quantity: 1000.0,
                    post_only: false,
                },
            ]
        );
    }

    /// The quantity that takes a position to flat carries float residue
    /// from summing fills. Reducing, a Quoter puts it on the venue's size
    /// grid: a venue with five size decimals refuses 0.00009000000000000021.
    #[test]
    fn quoter_reducing_puts_the_position_on_the_size_grid() {
        let mut context = ctx(
            -0.00009000000000000021,
            StrategyMode::ReducePosition,
            true,
            vec![],
        );
        context.order_rules = OrderSizeRules {
            size_units: Some(100_000.0),
            min_notional: 0.0,
            min_quantity: 0.0,
        };

        assert_eq!(
            sample_quoter().on_signal_update(&context),
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 0.00009,
                post_only: false,
            }]
        );
    }

    /// A position under one size unit, or worth less than the venue's
    /// minimum order, cannot be traded away: reducing, the Quoter sends
    /// nothing rather than an order the venue refuses every time.
    #[test]
    fn quoter_reducing_sends_nothing_for_a_position_the_venue_cannot_take() {
        for (position, order_rules) in [
            (
                -0.0000000000829,
                OrderSizeRules {
                    size_units: Some(1e10),
                    min_notional: 0.0,
                    min_quantity: 0.0,
                },
            ),
            (
                -0.00000117,
                OrderSizeRules {
                    size_units: Some(1e8),
                    min_notional: 10.0,
                    min_quantity: 0.0,
                },
            ),
        ] {
            let mut context = ctx(position, StrategyMode::ReducePosition, true, vec![]);
            context.order_rules = order_rules;
            assert_eq!(
                sample_quoter().on_signal_update(&context),
                Vec::new(),
                "{position}"
            );
        }
    }

    /// Outside `ReducePosition`, the configured size is sent as it is: it
    /// is checked against the grid when the strategy is built, never
    /// rounded.
    #[test]
    fn quoter_quoting_normally_sends_its_configured_size() {
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.order_rules = OrderSizeRules {
            size_units: Some(1.0),
            min_notional: 10.0,
            min_quantity: 0.0,
        };
        let quantities: Vec<f64> = sample_quoter()
            .on_signal_update(&context)
            .into_iter()
            .map(|intent| match intent {
                OrderIntent::SubmitLimit { quantity, .. } => quantity,
                other => panic!("unexpected intent {other:?}"),
            })
            .collect();
        assert_eq!(quantities, vec![1000.0, 1000.0]);
    }

    /// OKX's AAVE swap takes 0.1 contracts of 0.1 AAVE, which floating point
    /// multiplies to a hair above 0.01.
    #[test]
    fn quoter_quotes_the_venues_own_minimum_quantity() {
        let mut params = sample_actor_params("Quoter:q1");
        params.quantity = 0.01;
        let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
            params,
            0.5,
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        );
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.order_rules.min_quantity = 0.1 * 0.1;
        assert_eq!(quoter.on_signal_update(&context).len(), 2);
        context.order_rules.min_quantity = 0.0101;
        assert_eq!(quoter.on_signal_update(&context), Vec::new());
    }

    #[test]
    fn aggressor_reducing_sends_no_ioc_worth_less_than_the_minimum() {
        let mut context = ctx(-0.05, StrategyMode::ReducePosition, true, vec![]);
        context.book = Cow::Owned(BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.02, 700.0)],
            vec![BookLevel::new(99.98, 600.0)],
        ));
        context.order_rules = OrderSizeRules {
            size_units: Some(100.0),
            min_notional: 10.0,
            min_quantity: 0.0,
        };
        assert_eq!(sample_aggressor().on_signal_update(&context), Vec::new());

        // Worth the minimum, the same reduction goes out on the grid.
        context.instrument_position = -0.15000000000000002;
        assert_eq!(
            ioc_sides(sample_aggressor().on_signal_update(&context)),
            vec![Side::Buy]
        );
    }

    #[test]
    fn quoter_reduce_only_quotes_only_position_reducing_side() {
        let quoter = sample_quoter();
        let intents =
            quoter.on_signal_update(&ctx(-500.0, StrategyMode::ReducePosition, true, vec![]));

        assert_eq!(
            intents,
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 500.0,
                post_only: false,
            }]
        );
    }

    #[test]
    fn quoter_cancels_when_stopped_or_fair_value_invalid() {
        let quoter = sample_quoter();

        assert_eq!(
            quoter.on_signal_update(&ctx(0.0, StrategyMode::Stopped, true, vec![])),
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }]
        );
        assert_eq!(
            quoter.on_signal_update(&ctx(0.0, StrategyMode::NormalPaused, true, vec![])),
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }]
        );
        assert_eq!(
            quoter.on_signal_update(&ctx(0.0, StrategyMode::ReducePositionPaused, true, vec![])),
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }]
        );
        assert_eq!(
            quoter.on_signal_update(&ctx(0.0, StrategyMode::Normal, false, vec![])),
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }]
        );
        assert_eq!(
            quoter.on_signal_valid_update(&ctx(0.0, StrategyMode::Normal, false, vec![])),
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }]
        );
        assert!(
            quoter
                .on_signal_valid_update(&ctx(0.0, StrategyMode::Normal, true, vec![]))
                .is_empty()
        );
    }

    #[test]
    fn quoter_prices_each_side_off_its_side_valuation() {
        let quoter = sample_quoter();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.ask_fair_value = Some(number_snapshot(101.0, true));

        // The bid has no side valuation, so it stays 2 bps under fair value
        // 100; the ask is 2 bps over its own 101, rounded up.
        assert_eq!(
            quoter.on_signal_update(&context),
            vec![
                submit_limit(Side::Buy, 99.98),
                submit_limit(Side::Sell, 101.03)
            ]
        );

        context.bid_fair_value = Some(number_snapshot(99.0, true));
        assert_eq!(
            quoter.on_signal_update(&context),
            vec![
                submit_limit(Side::Buy, 98.98),
                submit_limit(Side::Sell, 101.03)
            ]
        );
    }

    #[test]
    fn quoter_reprices_a_resting_order_when_its_side_valuation_moves_against_it() {
        let quoter = sample_quoter();
        let bid = resting_order(Side::Buy, 99.98, 1000.0);
        let ask = resting_order(Side::Sell, 100.02, 1000.0);
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![bid, ask]);
        context.ask_fair_value = Some(number_snapshot(100.05, true));

        // The ask still has 2 bps over fair value 100, but it is under its
        // own valuation 100.05, so it moves out; the bid holds.
        assert_eq!(
            quoter.on_signal_update(&context),
            vec![
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                },
                submit_limit(Side::Sell, 100.08),
            ]
        );
    }

    /// Near maturity a `PT` is worth almost 1, and its ask can round to 1 or
    /// more, which no implied rate gives. The venue refuses such an order, and
    /// three refusals in a row stop the strategy.
    #[test]
    fn quoter_does_not_ask_one_or_more_on_pendle_lob() {
        let quotes_in = |instrument: &str, mode, num_levels: usize, resting| {
            let mut params = sample_actor_params("Quoter:q1");
            params.instrument = InstrumentId::from(instrument);
            let quoter = Quoter::new(params, 0.75).with_levels(num_levels, Some(0.0001));
            let reduces = mode == StrategyMode::ReducePosition;
            let position = if reduces { 5_000.0 } else { 0.0 };
            let mut context = ctx(position, mode, true, resting);
            context.tick_size = 0.0001;
            context.fair_value = number_snapshot(0.9999, true);
            context.book = Cow::Owned(BookEvent::new(
                instrument,
                vec![BookLevel::new(0.99, 1000.0)],
                vec![BookLevel::new(0.99995, 1000.0)],
            ));
            quoter.on_signal_update(&context)
        };
        let quotes = |instrument: &str, num_levels, resting| {
            quotes_in(instrument, StrategyMode::Normal, num_levels, resting)
        };
        let asks = |intents: &[OrderIntent]| {
            let is_ask = |intent: &&OrderIntent| {
                matches!(
                    intent,
                    OrderIntent::SubmitLimit {
                        side: Side::Sell,
                        ..
                    }
                )
            };
            intents.iter().filter(is_ask).count()
        };
        let pt = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
        for num_levels in [1, 3] {
            let intents = quotes(pt, num_levels, vec![]);
            assert_eq!(asks(&intents), 0, "{intents:?}");
            assert!(!intents.is_empty(), "the bid still quotes");
            assert_eq!(
                asks(&quotes("KURU1.MONUSDC", num_levels, vec![])),
                num_levels
            );
        }
        // An ask already resting goes.
        let resting = resting_order(Side::Sell, 0.9995, 1000.0);
        let intents = quotes(pt, 1, vec![resting]);
        assert!(
            intents
                .iter()
                .any(|i| matches!(i, OrderIntent::CancelOrder { .. })),
            "{intents:?}"
        );
        // Selling a position down does not ask it either.
        let reduce = StrategyMode::ReducePosition;
        assert_eq!(asks(&quotes_in(pt, reduce, 3, vec![])), 0);
        assert_eq!(asks(&quotes_in("KURU1.MONUSDC", reduce, 3, vec![])), 3);
        // The range of fair values that keeps an order stops there too.
        let holds = |instrument: &str| {
            let mut params = sample_actor_params("Quoter:q1");
            params.instrument = InstrumentId::from(instrument);
            let rules = OrderSizeRules::default();
            let orders = [
                resting_order(Side::Buy, 0.9996, 1000.0),
                resting_order(Side::Sell, 0.99996, 1000.0),
            ];
            Quoter::new(params, 0.75)
                .hold_range(both_sides(0.9998), 0.0, 0.0001, rules, &orders)
                .is_some()
        };
        assert!(holds("KURU1.MONUSDC") && !holds(pt));
    }

    #[test]
    fn quoter_cancels_only_the_side_whose_valuation_is_invalid() {
        let quoter = sample_quoter();
        let bid = resting_order(Side::Buy, 99.98, 1000.0);
        let ask = resting_order(Side::Sell, 100.02, 1000.0);
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![bid, ask.clone()]);
        context.ask_fair_value = Some(number_snapshot(100.0, false));

        assert_eq!(quoter.on_signal_update(&context), vec![cancel_order(&ask)]);

        let mut flat = ctx(0.0, StrategyMode::Normal, true, vec![]);
        flat.ask_fair_value = Some(number_snapshot(100.0, false));
        assert_eq!(
            quoter.on_signal_update(&flat),
            vec![submit_limit(Side::Buy, 99.98)]
        );
    }

    #[test]
    fn quoter_cancels_everything_when_fair_value_is_invalid_despite_side_valuations() {
        let quoter = sample_quoter();
        let mut context = ctx(0.0, StrategyMode::Normal, false, vec![]);
        context.bid_fair_value = Some(number_snapshot(99.0, true));
        context.ask_fair_value = Some(number_snapshot(101.0, true));

        assert_eq!(
            quoter.on_signal_update(&context),
            vec![OrderIntent::CancelAllForActor {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
            }]
        );
    }

    #[test]
    fn quoter_levels_price_each_side_off_its_side_valuation() {
        let quoter = sample_quoter().with_levels(2, Some(0.05));
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.ask_fair_value = Some(number_snapshot(101.0, true));

        assert_eq!(
            quoter.on_signal_update(&context),
            // Prices are multiples of the 0.05 level spacing.
            vec![
                submit_limit(Side::Buy, 99.95),
                submit_limit(Side::Buy, 99.9),
                submit_limit(Side::Sell, 101.05),
                submit_limit(Side::Sell, 101.1),
            ]
        );
    }

    #[test]
    fn quoter_maintains_more_aggressive_order_with_sufficient_maintain_edge() {
        let quoter = Quoter::new(sample_actor_params("Quoter:q1"), 0.75);
        let resting = vec![
            RestingOrder {
                internal_order_id: InternalOrderId::from("resting-buy"),
                side: Side::Buy,
                price: 99.99,
                price_slack: 0.0,
                remaining_quantity: 1000.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::Resting,
                parent_internal_order_id: None,
                modify_group: None,
            },
            RestingOrder {
                internal_order_id: InternalOrderId::from("resting-sell"),
                side: Side::Sell,
                price: 100.01,
                price_slack: 0.0,
                remaining_quantity: 1000.0,
                filled_quantity: 0.0,
                status: ActorOrderStatus::Resting,
                parent_internal_order_id: None,
                modify_group: None,
            },
        ];

        let intents = quoter.on_signal_update(&ctx(0.0, StrategyMode::Normal, true, resting));

        assert!(intents.is_empty());
    }

    #[test]
    fn quoter_reprices_to_improve_quote_even_with_sufficient_edge() {
        let quoter = sample_quoter();
        let intents = quoter.on_signal_update(&ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![
                resting_order(Side::Buy, 99.97, 1000.0),
                resting_order(Side::Sell, 100.03, 1000.0),
            ],
        ));

        assert_eq!(
            intents,
            vec![
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.98,
                    quantity: 1000.0,
                    post_only: false,
                },
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    price: 100.02,
                    quantity: 1000.0,
                    post_only: false,
                },
            ]
        );
    }

    /// While the venue's submits are muted by a rate limit, an order the
    /// Quoter would reprice is cancelled in every price change mode, and no
    /// new order or modify is sent.
    #[test]
    fn a_muted_quoter_cancels_what_it_would_reprice() {
        for mode in [
            QuoterPriceChangeMode::CancelThenSubmit,
            QuoterPriceChangeMode::CancelAndSubmit,
            QuoterPriceChangeMode::SubmitThenCancel,
            QuoterPriceChangeMode::Modify,
        ] {
            let quoter =
                Quoter::with_price_change_mode(sample_actor_params("Quoter:q1"), 0.5, mode);
            // Both quotes on the wrong side of a fair value of 100.
            let bid = resting_order(Side::Buy, 100.01, 1000.0);
            let ask = resting_order(Side::Sell, 99.99, 1000.0);
            let mut context = ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![bid.clone(), ask.clone()],
            );
            context.submits_muted = true;

            assert_eq!(
                quoter.on_signal_update(&context),
                vec![cancel_order(&bid), cancel_order(&ask)],
                "{mode:?}"
            );
        }
    }

    /// While the submit-reject policy blocks one side, the Quoter cancels
    /// what it would reprice on that side in every price change mode, and
    /// the other side reprices as if nothing were blocked.
    #[test]
    fn a_side_blocked_quoter_cancels_only_that_side() {
        for mode in [
            QuoterPriceChangeMode::CancelThenSubmit,
            QuoterPriceChangeMode::CancelAndSubmit,
            QuoterPriceChangeMode::SubmitThenCancel,
            QuoterPriceChangeMode::Modify,
        ] {
            let quoter =
                Quoter::with_price_change_mode(sample_actor_params("Quoter:q1"), 0.5, mode);
            // Both quotes on the wrong side of a fair value of 100.
            let bid = resting_order(Side::Buy, 100.01, 1000.0);
            let ask = resting_order(Side::Sell, 99.99, 1000.0);
            let orders = vec![bid.clone(), ask.clone()];
            let unblocked = ctx(0.0, StrategyMode::Normal, true, orders.clone());
            let mut blocked = unblocked.clone();
            blocked.side_submits_muted = [true, false];

            let intents = quoter.on_signal_update(&blocked);
            let unblocked_sell =
                intents_on_side(&quoter.on_signal_update(&unblocked), Side::Sell, &orders);
            assert!(!unblocked_sell.is_empty(), "{mode:?}");
            assert_eq!(
                intents_on_side(&intents, Side::Buy, &orders),
                vec![cancel_order(&bid)],
                "{mode:?}"
            );
            assert_eq!(
                intents_on_side(&intents, Side::Sell, &orders),
                unblocked_sell,
                "{mode:?}"
            );
        }
    }

    #[test]
    fn one_order_per_side_is_independent_of_ordering_and_respects_ack() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
        );
        let mut bid = resting_order(Side::Buy, 99.50, 1000.0);
        let ask = resting_order(Side::Sell, 100.02, 1000.0);
        let evaluate = |orders| {
            let mut context = ctx(0.0, StrategyMode::Normal, true, orders);
            context.can_cancel_pending_submit = false;
            quoter.on_signal_update(&context)
        };
        let expected = evaluate(vec![bid.clone(), ask.clone()]);
        assert_eq!(expected.len(), 2);
        assert!(matches!(
            expected[0],
            OrderIntent::Cancel {
                side: Side::Buy,
                ..
            }
        ));
        assert_eq!(evaluate(vec![ask.clone(), bid.clone()]), expected);

        bid.status = ActorOrderStatus::PendingSubmit;
        assert!(evaluate(vec![ask, bid]).is_empty());
    }

    #[test]
    fn quoter_waits_for_pending_submit_before_repricing() {
        let quoter = sample_quoter();
        let pending_buy = RestingOrder {
            internal_order_id: InternalOrderId::from("pending-buy"),
            side: Side::Buy,
            price: 100.0,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::PendingSubmit,
            parent_internal_order_id: None,
            modify_group: None,
        };

        let mut context = ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![pending_buy, resting_order(Side::Sell, 100.02, 1000.0)],
        );
        context.can_cancel_pending_submit = false;
        let intents = quoter.on_signal_update(&context);

        assert!(intents.is_empty());
    }

    #[test]
    fn quoter_can_reprice_pending_submit_when_venue_can_cancel_by_internal_order_id() {
        let quoter = sample_quoter();
        let pending_buy = RestingOrder {
            internal_order_id: InternalOrderId::from("pending-buy"),
            side: Side::Buy,
            price: 100.0,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::PendingSubmit,
            parent_internal_order_id: None,
            modify_group: None,
        };

        let intents = quoter.on_signal_update(&ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![pending_buy, resting_order(Side::Sell, 100.02, 1000.0)],
        ));

        assert_eq!(
            intents,
            vec![
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.98,
                    quantity: 1000.0,
                    post_only: false,
                },
            ]
        );
    }

    #[test]
    fn quoter_re_evaluates_after_submit_acceptance() {
        let quoter = sample_quoter();
        let accepted_buy = resting_order(Side::Buy, 100.0, 1000.0);

        let intents = quoter.on_order_event(
            &ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![accepted_buy, resting_order(Side::Sell, 100.02, 1000.0)],
            ),
            &ActorOrderEvent {
                timestamp: 10,
                internal_order_id: InternalOrderId::from("accepted-buy"),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                status: ActorOrderStatus::Resting,
                remaining_quantity: 1000.0,
                filled_quantity: 0.0,
                event: ActorOrderEventKind::Accepted,
            },
        );

        assert_eq!(
            intents,
            vec![
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                },
                OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    price: 99.98,
                    quantity: 1000.0,
                    post_only: false,
                },
            ]
        );
    }

    #[test]
    fn quoter_can_modify_for_price_changes() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::Modify,
        );
        let intents = quoter.on_signal_update(&ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![
                resting_order(Side::Buy, 100.0, 1000.0),
                resting_order(Side::Sell, 100.02, 1000.0),
            ],
        ));

        assert_eq!(
            intents,
            vec![OrderIntent::ModifyLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
            }]
        );
    }

    #[test]
    fn quoter_reprices_moves_under_1e_9_on_small_prices() {
        use QuoterPriceChangeMode::{CancelAndSubmit, CancelThenSubmit, SubmitThenCancel};
        for (mode, num_levels) in [
            (CancelAndSubmit, 1),
            (CancelThenSubmit, 1),
            (SubmitThenCancel, 1),
            (CancelAndSubmit, 2),
            (CancelThenSubmit, 2),
            (SubmitThenCancel, 2),
        ] {
            let mut params = sample_actor_params("Quoter:q1");
            params.baseline_edge_bps = Some(10.0);
            let tick_size = 1e-10;
            let quoter = Quoter::with_price_change_mode(params, 0.1, mode)
                .with_levels(num_levels, Some(tick_size));
            let orders: Vec<_> = [39554.0, 39553.0][..num_levels]
                .iter()
                .map(|ticks| resting_order(Side::Buy, ticks / 1e10, 1000.0))
                .collect();
            let mut context = ctx(0.0, StrategyMode::Normal, true, orders.clone());
            context.tick_size = tick_size;

            context.fair_value.value = SignalValue::Number(3.9594e-6);
            let held = side_intents(&quoter.on_signal_update(&context), Side::Buy, &orders);
            assert!(held.is_empty(), "{mode:?} x{num_levels}: {held:?}");

            // Down 2 bps: the bid should move 8 ticks, which is only 8e-10.
            context.fair_value.value = SignalValue::Number(3.9586e-6);
            let moved = side_intents(&quoter.on_signal_update(&context), Side::Buy, &orders);
            assert!(!moved.is_empty(), "{mode:?} x{num_levels} kept a stale bid");
        }
    }

    #[test]
    fn quoter_modify_mode_preserves_a_one_tick_reprice_on_small_prices() {
        let mut params = sample_actor_params("Quoter:q1");
        params.baseline_edge_bps = Some(1.0);
        let quoter = Quoter::with_price_change_mode(params, 0.0, QuoterPriceChangeMode::Modify);
        let mut context = ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![resting_order(Side::Buy, 1e-6, 1000.0)],
        );
        context.tick_size = 1e-9;
        context.fair_value.value = SignalValue::Number(1e-6);
        assert!(
            quoter
                .on_signal_update(&context)
                .iter()
                .any(|intent| matches!(
                    intent, OrderIntent::ModifyLimit { side: Side::Buy, price, .. }
                        if (*price - 999e-9).abs() < 1e-20
                ))
        );
        context.side_submits_muted = [true, false];
        assert_eq!(
            side_intents(
                &quoter.on_signal_update(&context),
                Side::Buy,
                &context.resting_orders,
            ),
            vec![cancel_order(&context.resting_orders[0])]
        );
    }

    #[test]
    fn quoter_modify_mode_skips_noop_same_quote_reprice() {
        let mut params = sample_actor_params("Quoter:q1");
        params.baseline_edge_bps = Some(1.0);
        let quoter = Quoter::with_price_change_mode(
            params,
            0.0, // cancel_outward_edge_bps == submit_edge_bps == 1.0 bps
            QuoterPriceChangeMode::Modify,
        );
        // Fair value 100.00000000001 -> raw sell = 100.01000000001, which
        // snap_to_grid_index snaps down to tick 100.01 (same as resting).
        // Meanwhile resting_edge_bps ~= 0.9999999999 < 1.0 (outward band).
        // Must not emit a no-op ModifyLimit at the identical price and quantity.
        let mut context = ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![
                resting_order(Side::Buy, 99.99, 1000.0),
                resting_order(Side::Sell, 100.01, 1000.0),
            ],
        );
        context.fair_value.value = SignalValue::Number(100.00000000001);

        for muted in [false, true] {
            context.side_submits_muted = [false, muted];
            let intents = quoter.on_signal_update(&context);
            assert!(!intents.contains(&cancel_order(&context.resting_orders[1])));
            assert!(!intents.iter().any(|intent| matches!(
                intent,
                OrderIntent::ModifyLimit {
                    side: Side::Sell,
                    ..
                } | OrderIntent::Cancel {
                    side: Side::Sell,
                    ..
                } | OrderIntent::SubmitLimit {
                    side: Side::Sell,
                    ..
                }
            )));
        }
    }

    #[test]
    fn cancel_and_submit_retries_only_the_refused_cancel() {
        let quoter = sample_quoter();
        let old = resting_order(Side::Buy, 99.5, 1000.0);
        let refused = ActorOrderEvent {
            timestamp: 2,
            internal_order_id: old.internal_order_id.clone(),
            actor_id: "Quoter:q1".into(),
            instrument: "KURU1.MONUSDC".into(),
            side: Side::Buy,
            status: ActorOrderStatus::Resting,
            remaining_quantity: old.remaining_quantity,
            filled_quantity: 0.0,
            event: ActorOrderEventKind::CancelRejected {
                reason: "transient".into(),
            },
        };

        // The refusal can arrive before or after the replacement's ack.
        for (status, price, can_cancel_pending_submit) in [
            (ActorOrderStatus::Resting, 99.98, true),
            (ActorOrderStatus::PendingSubmit, 99.98, true),
            (ActorOrderStatus::PendingSubmit, 99.98, false),
            // Even if fair value moved again, wait for a submit we cannot cancel.
            (ActorOrderStatus::PendingSubmit, 99.97, false),
        ] {
            let mut new = resting_order(Side::Buy, price, 1000.0);
            new.status = status;
            for orders in [vec![old.clone(), new.clone()], vec![new, old.clone()]] {
                let mut context = ctx(0.0, StrategyMode::Normal, true, orders);
                context.can_cancel_pending_submit = can_cancel_pending_submit;
                let intents = quoter.on_order_event(&context, &refused);
                assert_eq!(
                    intents_on_side(&intents, Side::Buy, &context.resting_orders),
                    vec![cancel_order(&old)]
                );
            }
        }
    }

    #[test]
    fn cancel_and_submit_keeps_the_original_quote_when_fair_value_reverses() {
        let quoter = sample_quoter();
        // The original cancel was refused and the desired bid is back at 99.98.
        let original = resting_order(Side::Buy, 99.98, 1000.0);
        let mut replacement = resting_order(Side::Buy, 99.97, 1000.0);
        for status in [ActorOrderStatus::PendingSubmit, ActorOrderStatus::Resting] {
            replacement.status = status;
            for orders in [
                vec![original.clone(), replacement.clone()],
                vec![replacement.clone(), original.clone()],
            ] {
                let mut context = ctx(0.0, StrategyMode::Normal, true, orders);
                context.can_cancel_pending_submit = false;
                let intents = quoter.on_signal_update(&context);
                let expected = if status == ActorOrderStatus::PendingSubmit {
                    vec![]
                } else {
                    vec![cancel_order(&replacement)]
                };
                assert_eq!(
                    intents_on_side(&intents, Side::Buy, &context.resting_orders),
                    expected
                );
            }
        }
    }

    #[test]
    fn quoter_all_modes_skip_noop_same_quote_reprice_on_rounding_boundary() {
        let modes = [
            QuoterPriceChangeMode::Modify,
            QuoterPriceChangeMode::CancelThenSubmit,
            QuoterPriceChangeMode::CancelAndSubmit,
            QuoterPriceChangeMode::SubmitThenCancel,
        ];
        // Case 1: Buy with baseline_edge_bps=0 where snap_to_grid_index snaps a
        // fair value a few ULPs below a tick up onto the resting tick.
        for mode in modes {
            let mut params = sample_actor_params("Quoter:q1");
            params.baseline_edge_bps = Some(0.0);
            let quoter = Quoter::with_price_change_mode(params, 0.0, mode);
            let mut context = ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![
                    resting_order(Side::Buy, 0.031_197, 1000.0),
                    resting_order(Side::Sell, 0.031_197, 1000.0),
                ],
            );
            context.tick_size = 0.000_001;
            context.fair_value.value = SignalValue::Number(0.031_196_999_999_999_996);
            assert!(
                quoter.on_signal_update(&context).is_empty(),
                "{mode:?} emitted a no-op reprice for zero-edge Buy/Sell: {:?}",
                quoter.on_signal_update(&context)
            );
        }
        // Case 2: Sell with prop_maintain=0 on exact tick where IEEE-754
        // edge_bps(100.03, 100.0) = 2.99999999999967 < 3.0.
        for mode in modes {
            let mut params = sample_actor_params("Quoter:q1");
            params.baseline_edge_bps = Some(3.0);
            let quoter = Quoter::with_price_change_mode(params, 0.0, mode);
            let mut context = ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![
                    resting_order(Side::Buy, 99.97, 1000.0),
                    resting_order(Side::Sell, 100.03, 1000.0),
                ],
            );
            context.fair_value.value = SignalValue::Number(100.0);
            for muted in [false, true] {
                context.side_submits_muted = [false, muted];
                let intents = side_intents(
                    &quoter.on_signal_update(&context),
                    Side::Sell,
                    &context.resting_orders,
                );
                assert!(
                    intents.is_empty(),
                    "{mode:?} (muted={muted}) emitted a no-op Sell reprice: {intents:?}"
                );
            }
        }
        // Case 3: post_only crossing the book still cancels even when resting == desired.
        for mode in [
            QuoterPriceChangeMode::Modify,
            QuoterPriceChangeMode::CancelThenSubmit,
            QuoterPriceChangeMode::CancelAndSubmit,
        ] {
            let mut params = sample_actor_params("Quoter:q1");
            params.baseline_edge_bps = Some(3.0);
            let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
                params, 0.0, 0.0, mode, true,
            );
            let mut context = ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![
                    resting_order(Side::Buy, 99.97, 1000.0),
                    resting_order(Side::Sell, 100.03, 1000.0),
                ],
            );
            context.fair_value.value = SignalValue::Number(100.0);
            context.book = Cow::Owned(BookEvent::new(
                "KURU1.MONUSDC",
                vec![BookLevel::new(100.03, 700.0)],
                vec![BookLevel::new(100.04, 600.0)],
            ));
            assert_eq!(
                quoter.on_signal_update(&context),
                vec![OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                }],
                "{mode:?} must still cancel a post-only order crossing the book"
            );
        }
    }

    #[test]
    fn quoter_keeps_quotes_inside_prop_improve_band() {
        let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
            sample_actor_params("Quoter:q1"),
            0.5,
            1.0,
            QuoterPriceChangeMode::Modify,
            false,
        );

        let kept_intents = quoter.on_signal_update(&ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![
                resting_order(Side::Buy, 99.97, 1000.0),
                resting_order(Side::Sell, 100.02, 1000.0),
            ],
        ));
        assert!(kept_intents.is_empty());

        let reprice_intents = quoter.on_signal_update(&ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![
                resting_order(Side::Buy, 99.95, 1000.0),
                resting_order(Side::Sell, 100.02, 1000.0),
            ],
        ));
        assert_eq!(
            reprice_intents,
            vec![OrderIntent::ModifyLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
            }]
        );
    }

    #[test]
    fn quoter_can_wait_for_cancel_before_resubmitting() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::CancelThenSubmit,
        );
        let intents = quoter.on_signal_update(&ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![
                resting_order(Side::Buy, 100.0, 1000.0),
                resting_order(Side::Sell, 100.02, 1000.0),
            ],
        ));

        assert_eq!(
            intents,
            vec![OrderIntent::Cancel {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
            }]
        );

        let submit_after_cancel = quoter.on_order_event(
            &ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![resting_order(Side::Sell, 100.02, 1000.0)],
            ),
            &ActorOrderEvent {
                timestamp: 10,
                internal_order_id: InternalOrderId::from("old-buy"),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                status: ActorOrderStatus::Canceled,
                remaining_quantity: 0.0,
                filled_quantity: 0.0,
                event: ActorOrderEventKind::CancelAccepted,
            },
        );

        assert_eq!(
            submit_after_cancel,
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
                post_only: false,
            }]
        );
    }

    /// Two bids acknowledged together under `SubmitThenCancel`: only the
    /// newer cancels the rest of its side. Each handled on its own would
    /// cancel the other, leaving no bid.
    #[test]
    fn quoter_acks_polled_together_keep_the_newest_order_on_a_side() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
        );
        let bid = |id: &str, price: f64| RestingOrder {
            internal_order_id: InternalOrderId::from(id),
            side: Side::Buy,
            price,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        };
        let accepted = |id: &str| ActorOrderEvent {
            timestamp: 10,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            status: ActorOrderStatus::Resting,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            event: ActorOrderEventKind::Accepted,
        };
        let ctx = ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![
                bid("old-buy", 100.0),
                bid("first-buy", 99.99),
                bid("second-buy", 99.98),
                resting_order(Side::Sell, 100.02, 1000.0),
            ],
        );
        let (first, second) = (accepted("first-buy"), accepted("second-buy"));

        let cancel = |id: &str| OrderIntent::CancelOrder {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            internal_order_id: InternalOrderId::from(id),
        };
        assert_eq!(
            quoter.on_order_events(&ctx, &[&first, &second]),
            vec![cancel("old-buy"), cancel("first-buy")]
        );
    }

    #[test]
    fn quoter_can_submit_before_canceling_old_quote() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
        );
        let old_buy = RestingOrder {
            internal_order_id: InternalOrderId::from("old-buy"),
            side: Side::Buy,
            price: 100.0,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        };
        let desired_buy = RestingOrder {
            internal_order_id: InternalOrderId::from("new-buy"),
            side: Side::Buy,
            price: 99.98,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::PendingSubmit,
            parent_internal_order_id: None,
            modify_group: None,
        };

        assert_eq!(
            quoter.on_signal_update(&ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![old_buy.clone(), resting_order(Side::Sell, 100.02, 1000.0)],
            )),
            vec![OrderIntent::SubmitLimit {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                price: 99.98,
                quantity: 1000.0,
                post_only: false,
            }]
        );

        assert!(
            quoter
                .on_signal_update(&ctx(
                    0.0,
                    StrategyMode::Normal,
                    true,
                    vec![
                        old_buy.clone(),
                        desired_buy.clone(),
                        resting_order(Side::Sell, 100.02, 1000.0),
                    ],
                ))
                .is_empty()
        );

        let mut live_desired_buy = desired_buy;
        live_desired_buy.status = ActorOrderStatus::Resting;
        let cancel_old_after_ack = quoter.on_order_event(
            &ctx(
                0.0,
                StrategyMode::Normal,
                true,
                vec![
                    old_buy,
                    live_desired_buy,
                    resting_order(Side::Sell, 100.02, 1000.0),
                ],
            ),
            &ActorOrderEvent {
                timestamp: 10,
                internal_order_id: InternalOrderId::from("new-buy"),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                status: ActorOrderStatus::Resting,
                remaining_quantity: 1000.0,
                filled_quantity: 0.0,
                event: ActorOrderEventKind::Accepted,
            },
        );

        assert_eq!(
            cancel_old_after_ack,
            vec![OrderIntent::CancelOrder {
                actor_id: ActorId::from("Quoter:q1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                internal_order_id: InternalOrderId::from("old-buy"),
            }]
        );
    }

    #[test]
    fn quoter_rounds_outward_to_level_spacing() {
        let quoter = sample_quoter().with_levels(1, Some(0.05));

        assert_eq!(
            quoter.on_signal_update(&ctx(0.0, StrategyMode::Normal, true, vec![])),
            vec![
                submit_limit(Side::Buy, 99.95),
                submit_limit(Side::Sell, 100.05),
            ]
        );
    }

    #[test]
    fn quoter_submits_every_level_innermost_first() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));

        assert_eq!(
            quoter.on_signal_update(&ctx(0.0, StrategyMode::Normal, true, vec![])),
            vec![
                submit_limit(Side::Buy, 99.95),
                submit_limit(Side::Buy, 99.9),
                submit_limit(Side::Buy, 99.85),
                submit_limit(Side::Sell, 100.05),
                submit_limit(Side::Sell, 100.1),
                submit_limit(Side::Sell, 100.15),
            ]
        );
    }

    #[test]
    fn quoter_levels_are_venue_prices_when_the_spacing_has_no_whole_inverse() {
        let quoter = sample_quoter().with_levels(3, Some(0.03));
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.fair_value.value = SignalValue::Number(90.14);

        assert_eq!(
            quoter.on_signal_update(&context),
            vec![
                submit_limit(Side::Buy, 90.12),
                submit_limit(Side::Buy, 90.09),
                submit_limit(Side::Buy, 90.06),
                submit_limit(Side::Sell, 90.18),
                submit_limit(Side::Sell, 90.21),
                submit_limit(Side::Sell, 90.24),
            ]
        );
    }

    #[test]
    fn quoter_levels_move_outward_by_canceling_the_innermost_order() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        let buys = level_orders(Side::Buy, &[1999.0, 1998.0, 1997.0]);
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        // At 99.94 the 99.95 bid has negative edge; the submit price rounds
        // down to 99.90, which already rests. The two orders left are
        // num_levels - 1, so the outermost level is not refilled.
        context.fair_value.value = SignalValue::Number(99.94);

        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![cancel_order(&buys[0])]
        );
    }

    #[test]
    fn quoter_levels_move_back_inward_without_a_cancel() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        let buys = level_orders(Side::Buy, &[1998.0, 1997.0]);
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());

        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![submit_limit(Side::Buy, 1999.0 * 0.05)]
        );
    }

    /// On a coarse grid, a bid whose price moved up with time can lack edge and
    /// still be within one step of the desired price.
    #[test]
    fn quoter_replaces_a_drifted_order_that_lacks_edge_within_one_grid_step() {
        let drifted = |price: f64| RestingOrder {
            price_slack: 0.001,
            ..resting_order(Side::Buy, price, 1000.0)
        };
        // At best 0.9 bps of edge, where the band ends at 1 bp. The new bid
        // rounds down to 99.95.
        let bid = drifted(99.992);
        let run = |quoter: &Quoter, orders: &[RestingOrder]| {
            let mut context = ctx(0.0, StrategyMode::Normal, true, orders.to_vec());
            context.tick_size = 0.05;
            intents_on_side(&quoter.on_signal_update(&context), Side::Buy, orders)
        };
        let quoter_in =
            |mode| Quoter::with_price_change_mode(sample_actor_params("Quoter:q1"), 0.5, mode);
        let cancel_side = OrderIntent::Cancel {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
        };
        let submit = submit_limit(Side::Buy, 99.95);
        for (mode, expected) in [
            (
                QuoterPriceChangeMode::CancelAndSubmit,
                vec![cancel_side.clone(), submit.clone()],
            ),
            (QuoterPriceChangeMode::CancelThenSubmit, vec![cancel_side]),
            (QuoterPriceChangeMode::SubmitThenCancel, vec![submit]),
        ] {
            let quoter = quoter_in(mode);
            assert_eq!(
                run(&quoter, std::slice::from_ref(&bid)),
                expected,
                "{mode:?}"
            );
            // With enough edge, the same distance keeps the order.
            assert!(run(&quoter, &[drifted(99.97)]).is_empty(), "{mode:?}");

            let ladder = [bid.clone(), drifted(99.942), drifted(99.892)];
            assert_eq!(
                run(&quoter.with_levels(3, Some(0.05)), &ladder),
                vec![cancel_order(&bid)],
                "{mode:?}"
            );
        }
    }

    #[test]
    fn quoter_levels_rounded_below_the_minimum_value_are_not_sent() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        let bid = RestingOrder {
            price_slack: 0.001,
            ..resting_order(Side::Buy, 99.968, 1000.0)
        };
        let orders = [bid];
        let mut context = ctx(0.0, StrategyMode::Normal, true, orders.to_vec());
        // The next level, 99.918, is worth enough, but is sent at 99.90.
        for (min_notional, expected) in [
            (99_900.0, vec![submit_limit(Side::Buy, 99.9)]),
            (99_910.0, vec![]),
        ] {
            context.order_rules.min_notional = min_notional;
            assert_eq!(
                intents_on_side(&quoter.on_signal_update(&context), Side::Buy, &orders),
                expected
            );
        }
    }

    #[test]
    fn quoter_levels_refill_outward_only_to_num_levels_minus_one() {
        let quoter = sample_quoter().with_levels(4, Some(0.05));
        let buys = level_orders(Side::Buy, &[1999.0, 1998.0, 1997.0, 1996.0]);
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        // At 99.89 the bid rounds down to 99.85: the ladder moves out two
        // levels, leaving two of four orders, so one outer level is added.
        context.fair_value.value = SignalValue::Number(99.89);

        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![
                cancel_order(&buys[0]),
                cancel_order(&buys[1]),
                submit_limit(Side::Buy, 1995.0 * 0.05),
            ]
        );
    }

    #[test]
    fn quoter_levels_hold_with_num_levels_minus_one_orders() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        let buys = level_orders(Side::Buy, &[1999.0, 1998.0]);
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        // The 99.95 bid keeps enough edge at 99.962, so the ladder holds with
        // num_levels - 1 orders rather than adding the outermost level.
        context.fair_value.value = SignalValue::Number(99.962);

        assert!(side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys).is_empty());
    }

    #[test]
    fn quoter_levels_move_inward_by_canceling_the_outermost_order() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        let buys = level_orders(Side::Buy, &[1998.0, 1997.0, 1996.0]);
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());

        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![
                cancel_order(&buys[2]),
                submit_limit(Side::Buy, 1999.0 * 0.05),
            ]
        );
    }

    #[test]
    fn quoter_levels_hold_while_the_innermost_order_keeps_enough_edge() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        let buys = level_orders(Side::Buy, &[1999.0, 1998.0, 1997.0]);
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        // The 99.95 bid keeps 1.2 bps of the 2 bps submit edge, above the
        // 1 bps prop_maintain floor, though a new bid would round to 99.90.
        context.fair_value.value = SignalValue::Number(99.962);

        assert!(side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys).is_empty());
    }

    #[test]
    fn quoter_levels_wait_for_cancels_before_submitting_in_cancel_then_submit_mode() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::CancelThenSubmit,
        )
        .with_levels(3, Some(0.05));
        let mut buys = level_orders(Side::Buy, &[1998.0, 1997.0, 1996.0]);
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![cancel_order(&buys[2])]
        );

        buys[2].status = ActorOrderStatus::PendingCancel;
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        assert!(side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys).is_empty());

        buys.pop();
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![submit_limit(Side::Buy, 1999.0 * 0.05)]
        );
    }

    #[test]
    fn quoter_levels_cancel_only_once_replacements_rest_in_submit_then_cancel_mode() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
        )
        .with_levels(3, Some(0.05));
        let mut buys = level_orders(Side::Buy, &[1998.0, 1997.0, 1996.0]);
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![submit_limit(Side::Buy, 1999.0 * 0.05)]
        );

        let mut inner = level_orders(Side::Buy, &[1999.0]).remove(0);
        inner.status = ActorOrderStatus::PendingSubmit;
        buys.insert(0, inner);
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        assert!(side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys).is_empty());

        buys[0].status = ActorOrderStatus::Resting;
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![cancel_order(&buys[3])]
        );
    }

    /// Muted, a ladder in `SubmitThenCancel` mode cancels its stale level now
    /// rather than once a replacement that cannot be sent rests.
    #[test]
    fn a_muted_quoter_ladder_cancels_stale_levels_without_submitting() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
        )
        .with_levels(3, Some(0.05));
        let buys = level_orders(Side::Buy, &[1998.0, 1997.0, 1996.0]);
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        context.submits_muted = true;
        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![cancel_order(&buys[2])]
        );
    }

    /// A ladder whose side the submit-reject policy blocks cancels its stale
    /// level now and keeps the others, as a muted one does.
    #[test]
    fn a_side_blocked_quoter_ladder_cancels_stale_levels_without_submitting() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
        )
        .with_levels(3, Some(0.05));
        let buys = level_orders(Side::Buy, &[1998.0, 1997.0, 1996.0]);
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        context.side_submits_muted = [true, false];
        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![cancel_order(&buys[2])]
        );
    }

    /// Buys at the given level indexes that are submitted but not yet
    /// accepted.
    fn pending_level_orders(side: Side, indexes: &[f64]) -> Vec<RestingOrder> {
        let mut orders = level_orders(side, indexes);
        for order in &mut orders {
            order.status = ActorOrderStatus::PendingSubmit;
        }
        orders
    }

    #[test]
    fn quoter_levels_wait_for_submits_they_cannot_cancel_before_submitting_again() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        // A ladder submitted at a higher fair value, still awaiting
        // acceptance, on a venue that cancels by venue order ID. Submitting
        // the new ladder now would stack one ladder per price move.
        let mut buys = pending_level_orders(Side::Buy, &[2002.0, 2001.0, 2000.0]);
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        context.can_cancel_pending_submit = false;
        assert!(side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys).is_empty());

        // Once accepted, the stale ladder is canceled and replaced.
        for order in &mut buys {
            order.status = ActorOrderStatus::Resting;
        }
        let mut context = ctx(0.0, StrategyMode::Normal, true, buys.clone());
        context.can_cancel_pending_submit = false;
        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![
                cancel_order(&buys[0]),
                cancel_order(&buys[1]),
                cancel_order(&buys[2]),
                submit_limit(Side::Buy, 99.95),
                submit_limit(Side::Buy, 99.9),
                submit_limit(Side::Buy, 99.85),
            ]
        );
    }

    #[test]
    fn quoter_levels_replace_submits_they_can_cancel_without_waiting() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));
        let buys = pending_level_orders(Side::Buy, &[2002.0, 2001.0, 2000.0]);
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());

        assert_eq!(
            side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys),
            vec![
                cancel_order(&buys[0]),
                cancel_order(&buys[1]),
                cancel_order(&buys[2]),
                submit_limit(Side::Buy, 99.95),
                submit_limit(Side::Buy, 99.9),
                submit_limit(Side::Buy, 99.85),
            ]
        );
    }

    #[test]
    fn quoter_levels_wait_for_any_pending_submit_in_submit_then_cancel_mode() {
        let quoter = Quoter::with_price_change_mode(
            sample_actor_params("Quoter:q1"),
            0.5,
            QuoterPriceChangeMode::SubmitThenCancel,
        )
        .with_levels(3, Some(0.05));
        // Even where pending submits can be canceled, this mode cancels only
        // once replacements rest, so a ladder still pending at an old price
        // must not be stacked on.
        let buys = pending_level_orders(Side::Buy, &[2002.0, 2001.0, 2000.0]);
        let context = ctx(0.0, StrategyMode::Normal, true, buys.clone());

        assert!(side_intents(&quoter.on_signal_update(&context), Side::Buy, &buys).is_empty());
    }

    #[test]
    fn quoter_levels_allocate_reducible_position_without_overshoot_in_reduce_position_mode() {
        let quoter = sample_quoter().with_levels(3, Some(0.05));

        // Position smaller than one order's quantity: only the innermost level
        // is placed so resting quantity never exceeds `|position|`.
        assert_eq!(
            quoter.on_signal_update(&ctx(600.0, StrategyMode::ReducePosition, true, vec![])),
            vec![submit_limit_quantity(Side::Sell, 100.05, 600.0)]
        );

        // Position spanning multiple levels: innermost levels take full size,
        // final level takes the remainder so total == `|position|`.
        assert_eq!(
            quoter.on_signal_update(&ctx(2500.0, StrategyMode::ReducePosition, true, vec![])),
            vec![
                submit_limit_quantity(Side::Sell, 100.05, 1000.0),
                submit_limit_quantity(Side::Sell, 100.1, 1000.0),
                submit_limit_quantity(Side::Sell, 100.15, 500.0),
            ]
        );

        // Short position reduces on the buy side without exceeding `|position|`.
        assert_eq!(
            quoter.on_signal_update(&ctx(-2500.0, StrategyMode::ReducePosition, true, vec![])),
            vec![
                submit_limit_quantity(Side::Buy, 99.95, 1000.0),
                submit_limit_quantity(Side::Buy, 99.9, 1000.0),
                submit_limit_quantity(Side::Buy, 99.85, 500.0),
            ]
        );

        // Stops adding levels once remaining is below min_quantity or min_notional.
        let mut min_qty_ctx = ctx(1200.0, StrategyMode::ReducePosition, true, vec![]);
        min_qty_ctx.order_rules = OrderSizeRules {
            size_units: Some(1.0),
            min_quantity: 500.0,
            min_notional: 0.0,
        };
        assert_eq!(
            quoter.on_signal_update(&min_qty_ctx),
            vec![submit_limit_quantity(Side::Sell, 100.05, 1000.0)]
        );

        let mut min_notional_ctx = ctx(1050.0, StrategyMode::ReducePosition, true, vec![]);
        min_notional_ctx.order_rules = OrderSizeRules {
            size_units: Some(1.0),
            min_quantity: 0.0,
            min_notional: 10_000.0,
        };
        assert_eq!(
            quoter.on_signal_update(&min_notional_ctx),
            vec![submit_limit_quantity(Side::Sell, 100.05, 1000.0)]
        );
    }

    #[test]
    fn quoter_maintains_hysteresis_band_when_submit_edge_is_negative_or_zero() {
        // Baseline 2 bps, prop_skew_exit 1.5 -> at full long position
        // (100_000 / 1000 = 100 iterations >= iterations_widen 100),
        // sell_edge_bps = 2 * (1 - 1.5) = -1.0 bps.
        let mut params = sample_actor_params("Quoter:q1");
        params.prop_skew_exit = 1.5;
        let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
            params,
            0.5,
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        );

        // Submit at negative edge (-1 bp off 100.0 -> 99.99).
        let intents = quoter.on_signal_update(&ctx(100_000.0, StrategyMode::Normal, true, vec![]));
        assert_eq!(intents, vec![submit_limit(Side::Sell, 99.99)]);

        // Re-evaluating with that order resting at 99.99 must NOT cancel/resubmit!
        // Band is [-1 - 2*0.5, -1 + 2*0.5] = [-2.0, 0.0] bps; resting_edge = -1.0 bps.
        let resting = vec![RestingOrder {
            internal_order_id: InternalOrderId::from("sell-neg"),
            side: Side::Sell,
            price: 99.99,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }];
        assert!(
            quoter
                .on_signal_update(&ctx(100_000.0, StrategyMode::Normal, true, resting.clone()))
                .is_empty()
        );

        // Fair value moves up to 100.02 -> resting_edge_bps ≈ -3.0 < -2.0 -> reprices outward.
        let mut adverse_ctx = ctx(100_000.0, StrategyMode::Normal, true, resting.clone());
        adverse_ctx.fair_value.value = SignalValue::Number(100.02);
        assert_eq!(
            quoter.on_signal_update(&adverse_ctx),
            vec![
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                },
                submit_limit(Side::Sell, 100.01),
            ]
        );

        // Fair value moves down to 99.98 -> resting_edge_bps ≈ +1.0 > 0.0 and
        // desired 99.98 (ceil of 99.970002) improves 99.99 -> reprices inward.
        let mut favorable_ctx = ctx(100_000.0, StrategyMode::Normal, true, resting);
        favorable_ctx.fair_value.value = SignalValue::Number(99.98);
        assert_eq!(
            quoter.on_signal_update(&favorable_ctx),
            vec![
                OrderIntent::Cancel {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                },
                submit_limit(Side::Sell, 99.98),
            ]
        );

        // Zero submit_edge_bps (prop_skew_exit = 1.0) also keeps non-zero band [-1.0, +1.0].
        let mut zero_params = sample_actor_params("Quoter:q1");
        zero_params.prop_skew_exit = 1.0;
        let zero_quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
            zero_params,
            0.5,
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        );
        let zero_resting = vec![RestingOrder {
            internal_order_id: InternalOrderId::from("sell-zero"),
            side: Side::Sell,
            price: 100.0,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }];
        let mut slight_move = ctx(100_000.0, StrategyMode::Normal, true, zero_resting);
        slight_move.fair_value.value = SignalValue::Number(100.005); // resting_edge ≈ -0.5 >= -1.0
        assert!(zero_quoter.on_signal_update(&slight_move).is_empty());

        // Near-zero positive float residue (e.g. +1e-15) must also use the
        // baseline_edge_bps band width rather than collapsing to ~1e-15 bps.
        let (outward, inward) = zero_quoter.maintain_band_bps(1e-15, 2.0);
        assert!(
            outward < -0.99 && inward > 0.99,
            "expected non-collapsed band around 1e-15, got ({outward}, {inward})"
        );
    }

    #[test]
    fn quoter_levels_maintain_ladder_when_submit_edge_is_negative() {
        let mut params = sample_actor_params("Quoter:q1");
        params.prop_skew_exit = 1.5; // sell_edge_bps = -1.0 at max long
        let quoter = Quoter::with_price_change_mode_prop_improve_and_post_only(
            params,
            0.5,
            0.5,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        )
        .with_levels(2, Some(0.05));

        // 100 * (1 - 1 bp) = 99.99, ceil on 0.05 grid = 2000 * 0.05 = 100.00.
        let sells = level_orders(Side::Sell, &[2000.0, 2001.0]);
        assert!(
            quoter
                .on_signal_update(&ctx(100_000.0, StrategyMode::Normal, true, sells))
                .is_empty()
        );
    }

    #[test]
    fn quoter_snaps_exact_tick_within_float_error_and_guards_non_positive_price() {
        // 1 bp off 100.0 is 99.99 / 100.01; float error must snap onto 99.99 / 100.01
        // rather than rounding a full tick away to 99.98 / 100.02.
        let mut params = sample_actor_params("Quoter:q1");
        params.baseline_edge_bps = Some(1.0);
        let quoter = Quoter::new(params, 0.5);
        assert_eq!(
            quoter.on_signal_update(&ctx(0.0, StrategyMode::Normal, true, vec![])),
            vec![
                submit_limit(Side::Buy, 99.99),
                submit_limit(Side::Sell, 100.01),
            ]
        );

        // A buy price <= 0.0 (e.g. edge >= 10_000 bps) must not submit and must cancel resting.
        let mut huge_edge = sample_actor_params("Quoter:q1");
        huge_edge.baseline_edge_bps = Some(10_000.0);
        let huge_edge_quoter = Quoter::new(huge_edge, 0.5);
        let resting_buy = RestingOrder {
            internal_order_id: InternalOrderId::from("buy-1"),
            side: Side::Buy,
            price: 1.0,
            price_slack: 0.0,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        };
        let intents = huge_edge_quoter.on_signal_update(&ctx(
            0.0,
            StrategyMode::Normal,
            true,
            vec![resting_buy.clone()],
        ));
        assert_eq!(
            intents,
            vec![cancel_order(&resting_buy), submit_limit(Side::Sell, 200.0),]
        );
    }

    #[test]
    fn quoter_levels_cancel_every_order_on_a_disallowed_side() {
        let quoter = sample_quoter().with_levels(2, Some(0.05));
        let buys = level_orders(Side::Buy, &[1999.0, 1998.0]);
        let intents =
            quoter.on_signal_update(&ctx(100_000.0, StrategyMode::Normal, true, buys.clone()));

        assert_eq!(
            side_intents(&intents, Side::Buy, &buys),
            vec![cancel_order(&buys[0]), cancel_order(&buys[1])]
        );
    }

    /// Each IOC is the full `quantity` even where the best level shows less
    /// (600 and 700 here): its limit keeps every unit it fills within the
    /// edge, and what does not fill expires.
    #[test]
    fn aggressor_submits_iocs_when_book_crosses_required_edge() {
        let aggressor = sample_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.02, 700.0)],
            vec![BookLevel::new(99.98, 600.0)],
        ));

        let intents = aggressor.on_signal_update(&context);

        assert_eq!(
            intents,
            vec![
                OrderIntent::SubmitIoc {
                    actor_id: ActorId::from("Aggressor:a1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Buy,
                    limit_price: 99.99,
                    quantity: 1000.0,
                },
                OrderIntent::SubmitIoc {
                    actor_id: ActorId::from("Aggressor:a1"),
                    instrument: InstrumentId::from("KURU1.MONUSDC"),
                    side: Side::Sell,
                    limit_price: 100.01,
                    quantity: 1000.0,
                },
            ]
        );
    }

    /// While an IOC is in flight the book still shows what it is taking, so
    /// another on that side goes out only if its limit crosses a level past
    /// the in-flight IOC's limit: here a 99.99 buy, against asks at 99.97 and
    /// 99.98, and a 100.01 sell, against bids at 100.03 and 100.02.
    #[test]
    fn aggressor_fires_again_only_at_levels_past_its_in_flight_iocs() {
        let aggressor = sample_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.03, 700.0), BookLevel::new(100.02, 700.0)],
            vec![BookLevel::new(99.97, 600.0), BookLevel::new(99.98, 600.0)],
        ));

        // In flight at 99.97 and 100.03: the 99.98 ask and the 100.02 bid are
        // still out of their reach, so each side fires.
        context.in_flight_ioc = InFlightIoc {
            buy: 1000.0,
            sell: 1000.0,
            buy_limit: Some(99.97),
            sell_limit: Some(100.03),
        };
        assert_eq!(
            ioc_sides(aggressor.on_signal_update(&context)),
            [Side::Buy, Side::Sell]
        );

        // In flight at 99.99 and 100.01: they already reach every level the
        // new IOCs would, so neither side fires again.
        context.in_flight_ioc.buy_limit = Some(99.99);
        context.in_flight_ioc.sell_limit = Some(100.01);
        assert_eq!(ioc_sides(aggressor.on_signal_update(&context)), []);

        // Answered: nothing in flight, so both sides fire.
        context.in_flight_ioc = InFlightIoc::default();
        assert_eq!(
            ioc_sides(aggressor.on_signal_update(&context)),
            [Side::Buy, Side::Sell]
        );
    }

    #[test]
    fn aggressor_rounds_off_tick_limits_away_from_the_book() {
        // Fair value 100.0037 with a 1 bp edge gives limits of 99.993699... and
        // 100.013700..., neither on the 0.01 tick. A venue may refuse an
        // off-tick price, so the buy rounds down and the sell rounds up,
        // keeping at least the configured edge.
        let aggressor = sample_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.fair_value.value = SignalValue::Number(100.0037);
        context.book = Cow::Owned(BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.05, 700.0)],
            vec![BookLevel::new(99.95, 600.0)],
        ));

        let prices: Vec<(Side, f64)> = aggressor
            .on_signal_update(&context)
            .into_iter()
            .map(|intent| match intent {
                OrderIntent::SubmitIoc {
                    side, limit_price, ..
                } => (side, limit_price),
                other => panic!("unexpected intent {other:?}"),
            })
            .collect();

        assert_eq!(prices.len(), 2);
        assert_eq!(prices[0].0, Side::Buy);
        assert!((prices[0].1 - 99.99).abs() < 1e-9, "{prices:?}");
        assert_eq!(prices[1].0, Side::Sell);
        assert!((prices[1].1 - 100.02).abs() < 1e-9, "{prices:?}");
    }

    #[test]
    fn aggressor_sells_on_a_fine_tick_at_the_limit_rounded_up() {
        // A 1 bp sell limit off fair value 1680.7498 is 1680.9178749...; on a
        // 0.0001 tick it goes out at 1680.9179, which a venue that refuses
        // off-tick prices accepts.
        let aggressor = sample_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.tick_size = 0.0001;
        context.fair_value.value = SignalValue::Number(1680.7498);
        context.book = Cow::Owned(BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(1681.0, 700.0)],
            vec![BookLevel::new(1682.0, 600.0)],
        ));

        assert_eq!(
            aggressor.on_signal_update(&context),
            vec![OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 1680.9179,
                quantity: 1000.0,
            }]
        );
    }

    #[test]
    fn aggressor_snaps_a_limit_within_float_tolerance_onto_the_tick() {
        // A 1 bp sell limit off fair value 1680.749726 is 1680.91780097...,
        // about 0.01 of a 0.0001 tick above 1680.9178. On a price this many
        // ticks deep that is inside the on-tick tolerance, so it goes out as
        // 1680.9178 rather than unchanged and off the tick.
        let aggressor = sample_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.tick_size = 0.0001;
        context.fair_value.value = SignalValue::Number(1680.749726);
        context.book = Cow::Owned(BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(1681.0, 700.0)],
            vec![BookLevel::new(1682.0, 600.0)],
        ));

        assert_eq!(
            aggressor.on_signal_update(&context),
            vec![OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 1680.9178,
                quantity: 1000.0,
            }]
        );
    }

    #[test]
    fn aggressor_skips_a_side_the_book_no_longer_crosses_after_rounding() {
        // The bid of 100.012 clears the raw sell limit of 100.0110..., but not
        // that limit rounded up to 100.02; likewise the ask of 99.9915 and the
        // buy limit rounded down to 99.99.
        let aggressor = sample_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.fair_value.value = SignalValue::Number(100.001);
        context.book = Cow::Owned(BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.012, 700.0)],
            vec![BookLevel::new(99.9915, 600.0)],
        ));

        assert!(aggressor.on_signal_update(&context).is_empty());
    }

    #[test]
    fn aggressor_skips_position_increasing_side_at_iterations_max() {
        let aggressor = sample_aggressor();
        let mut context = ctx(100_000.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());

        assert_eq!(
            aggressor.on_signal_update(&context),
            vec![OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.01,
                quantity: 1000.0,
            }]
        );

        context.instrument_position = -100_000.0;
        assert_eq!(
            aggressor.on_signal_update(&context),
            vec![OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                limit_price: 99.99,
                quantity: 1000.0,
            }]
        );
    }

    #[test]
    fn aggressor_skips_global_position_increasing_side_at_global_iterations_max() {
        let aggressor = Aggressor::new(
            ActorParams::new(
                "Aggressor:a1",
                "KURU1.MONUSDC",
                1000.0,
                IterationLimits::aggressor(100.0),
                1.0,
                0.5,
                0.25,
            )
            .with_global_skew(IterationLimits::aggressor(0.1), 0.0, 0.0),
        );
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());
        context.global_position = Some(100.0);

        assert_eq!(
            aggressor.on_signal_update(&context),
            vec![OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.01,
                quantity: 1000.0,
            }]
        );

        context.global_position = Some(-100.0);
        assert_eq!(
            aggressor.on_signal_update(&context),
            vec![OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Buy,
                limit_price: 99.99,
                quantity: 1000.0,
            }]
        );
    }

    #[test]
    fn aggressor_counts_in_flight_iocs_toward_iterations_max() {
        let aggressor = sample_aggressor();
        let mut context = ctx(99_500.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());

        // 99,500 of a 100,000 limit: one more buy is allowed.
        assert_eq!(
            ioc_sides(aggressor.on_signal_update(&context)),
            [Side::Buy, Side::Sell]
        );

        // With iterations_max_with_inflights left at iterations_max, 600
        // already in flight would reach the limit if it fills, so no further
        // buy goes out until it is answered.
        context.in_flight_ioc = InFlightIoc {
            buy: 600.0,
            sell: 0.0,
            ..InFlightIoc::default()
        };
        assert_eq!(
            ioc_sides(aggressor.on_signal_update(&context)),
            [Side::Sell]
        );
    }

    #[test]
    fn aggressor_iterations_max_with_inflights_leaves_a_buffer_for_in_flight_iocs() {
        let aggressor = Aggressor::new(ActorParams::new(
            "Aggressor:a1",
            "KURU1.MONUSDC",
            1000.0,
            IterationLimits::aggressor(100.0).with_inflights(102.0),
            1.0,
            0.5,
            0.25,
        ));
        let mut context = ctx(99_500.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());

        // 99,500 filled plus 600 in flight is under 102,000: buying goes on.
        context.in_flight_ioc.buy = 600.0;
        assert_eq!(
            ioc_sides(aggressor.on_signal_update(&context)),
            [Side::Buy, Side::Sell]
        );

        // Plus 2,500 in flight reaches 102,000: no further buy.
        context.in_flight_ioc.buy = 2_500.0;
        assert_eq!(
            ioc_sides(aggressor.on_signal_update(&context)),
            [Side::Sell]
        );

        // The filled position still stops at iterations_max with nothing in
        // flight.
        context.instrument_position = 100_000.0;
        context.in_flight_ioc.buy = 0.0;
        assert_eq!(
            ioc_sides(aggressor.on_signal_update(&context)),
            [Side::Sell]
        );
    }

    #[test]
    fn aggressor_counts_in_flight_iocs_toward_global_iterations_max() {
        let aggressor = |global: IterationLimits| {
            Aggressor::new(
                ActorParams::new(
                    "Aggressor:a1",
                    "KURU1.MONUSDC",
                    1000.0,
                    IterationLimits::aggressor(100.0),
                    1.0,
                    0.5,
                    0.25,
                )
                .with_global_skew(global, 0.0, 0.0),
            )
        };
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());
        // Global 50 of a 100 limit (0.1 iterations of 1,000).
        context.global_position = Some(50.0);
        context.in_flight_ioc.buy = 40.0;
        assert_eq!(
            ioc_sides(aggressor(IterationLimits::aggressor(0.1)).on_signal_update(&context)),
            [Side::Buy, Side::Sell]
        );

        // 60 in flight would carry the global position to 110 if it fills.
        context.in_flight_ioc.buy = 60.0;
        assert_eq!(
            ioc_sides(aggressor(IterationLimits::aggressor(0.1)).on_signal_update(&context)),
            [Side::Sell]
        );

        // global_iterations_max_with_inflights of 0.2 leaves room for it.
        assert_eq!(
            ioc_sides(
                aggressor(IterationLimits::aggressor(0.1).with_inflights(0.2))
                    .on_signal_update(&context)
            ),
            [Side::Buy, Side::Sell]
        );
    }

    /// An Aggressor that would trade both sides of `crossed_book`, but only to
    /// reduce the global position.
    fn global_reduce_only_aggressor() -> Aggressor {
        Aggressor::new(
            ActorParams::new(
                "Aggressor:a1",
                "KURU1.MONUSDC",
                1000.0,
                IterationLimits::aggressor(100.0),
                1.0,
                0.5,
                0.25,
            )
            .with_global_skew(IterationLimits::aggressor(100.0), 0.0, 0.0),
        )
        .with_global_reduce_only(true)
    }

    fn ioc_sizes(intents: Vec<OrderIntent>) -> Vec<(Side, f64)> {
        intents
            .into_iter()
            .map(|intent| match intent {
                OrderIntent::SubmitIoc { side, quantity, .. } => (side, quantity),
                other => panic!("expected an IOC, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn aggressor_global_reduce_only_sizes_iocs_to_the_global_position() {
        let aggressor = global_reduce_only_aggressor();
        // This instrument's own position never decides the side.
        for instrument_position in [-5_000.0, 0.0, 5_000.0] {
            let mut context = ctx(instrument_position, StrategyMode::Normal, true, vec![]);
            context.book = Cow::Owned(crossed_book());
            for (global_position, expected) in [
                (0.0, vec![]),
                (300.0, vec![(Side::Sell, 300.0)]),
                (-300.0, vec![(Side::Buy, 300.0)]),
                // `quantity` is still the most one IOC takes.
                (2_500.0, vec![(Side::Sell, 1000.0)]),
                (-2_500.0, vec![(Side::Buy, 1000.0)]),
            ] {
                context.global_position = Some(global_position);
                assert_eq!(
                    ioc_sizes(aggressor.on_signal_update(&context)),
                    expected,
                    "instrument {instrument_position}, global {global_position}"
                );
            }
        }
    }

    #[test]
    fn aggressor_global_reduce_only_counts_in_flight_iocs_as_filled() {
        let aggressor = global_reduce_only_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());
        context.global_position = Some(500.0);
        context.in_flight_ioc.sell = 300.0;
        assert_eq!(
            ioc_sizes(aggressor.on_signal_update(&context)),
            [(Side::Sell, 200.0)]
        );

        // The rest is already on its way: a further IOC could go past flat.
        for in_flight in [500.0, 600.0] {
            context.in_flight_ioc.sell = in_flight;
            assert!(aggressor.on_signal_update(&context).is_empty());
        }
    }

    #[test]
    fn aggressor_global_reduce_only_keeps_the_venue_size_rules() {
        let aggressor = global_reduce_only_aggressor();
        let mut context = ctx(0.0, StrategyMode::Normal, true, vec![]);
        context.book = Cow::Owned(crossed_book());
        // Whole units only, so the fraction is left over.
        context.order_rules.size_units = Some(1.0);
        context.global_position = Some(12.7);
        assert_eq!(
            ioc_sizes(aggressor.on_signal_update(&context)),
            [(Side::Sell, 12.0)]
        );

        context.order_rules.min_quantity = 20.0;
        assert!(aggressor.on_signal_update(&context).is_empty());
    }

    #[test]
    fn aggressor_global_reduce_only_also_respects_reduce_position() {
        let aggressor = global_reduce_only_aggressor();
        let mut context = ctx(-200.0, StrategyMode::ReducePosition, true, vec![]);
        context.book = Cow::Owned(crossed_book());

        // Buying back this leg stops at the smaller of the two positions.
        context.global_position = Some(-50.0);
        assert_eq!(
            ioc_sizes(aggressor.on_signal_update(&context)),
            [(Side::Buy, 50.0)]
        );
        context.global_position = Some(-500.0);
        assert_eq!(
            ioc_sizes(aggressor.on_signal_update(&context)),
            [(Side::Buy, 200.0)]
        );
        // Selling would reduce the global position but grow this short.
        context.global_position = Some(500.0);
        assert!(aggressor.on_signal_update(&context).is_empty());
    }

    #[test]
    fn aggressor_reduce_only_size_leaves_out_in_flight_iocs() {
        let aggressor = sample_aggressor();
        let mut context = ctx(500.0, StrategyMode::ReducePosition, true, vec![]);
        context.book = Cow::Owned(crossed_book());
        context.in_flight_ioc = InFlightIoc {
            buy: 0.0,
            sell: 300.0,
            ..InFlightIoc::default()
        };

        let intents = aggressor.on_signal_update(&context);

        assert!(
            matches!(
                intents.as_slice(),
                [OrderIntent::SubmitIoc { side: Side::Sell, quantity, .. }] if *quantity == 200.0
            ),
            "{intents:?}"
        );

        // Everything left to reduce is already in flight: nothing more.
        context.in_flight_ioc.sell = 500.0;
        assert!(aggressor.on_signal_update(&context).is_empty());
    }

    #[test]
    fn aggressor_respects_reduce_only_and_invalid_fair_value() {
        let aggressor = sample_aggressor();
        let mut context = ctx(500.0, StrategyMode::ReducePosition, true, vec![]);
        context.book = Cow::Owned(crossed_book());

        assert_eq!(
            aggressor.on_signal_update(&context),
            vec![OrderIntent::SubmitIoc {
                actor_id: ActorId::from("Aggressor:a1"),
                instrument: InstrumentId::from("KURU1.MONUSDC"),
                side: Side::Sell,
                limit_price: 100.01,
                quantity: 500.0,
            }]
        );

        context.fair_value.is_valid = false;
        assert!(aggressor.on_signal_update(&context).is_empty());
        assert!(aggressor.on_signal_valid_update(&context).is_empty());
    }

    fn number_snapshot(value: f64, is_valid: bool) -> SignalSnapshot {
        SignalSnapshot {
            value: SignalValue::Number(value),
            is_valid,
        }
    }

    fn sample_quoter() -> Quoter {
        Quoter::new(sample_actor_params("Quoter:q1"), 0.5)
    }

    /// Returns the side of each IOC in `intents`, in order.
    ///
    /// # Panics
    ///
    /// Panics if any intent is not an IOC submit.
    fn ioc_sides(intents: Vec<OrderIntent>) -> Vec<Side> {
        intents
            .into_iter()
            .map(|intent| match intent {
                OrderIntent::SubmitIoc { side, .. } => side,
                other => panic!("unexpected intent {other:?}"),
            })
            .collect()
    }

    fn sample_aggressor() -> Aggressor {
        Aggressor::new(ActorParams::new(
            "Aggressor:a1",
            "KURU1.MONUSDC",
            1000.0,
            IterationLimits::aggressor(100.0),
            1.0,
            0.5,
            0.25,
        ))
    }

    fn sample_actor_params(id: &str) -> ActorParams {
        ActorParams::new(
            id,
            "KURU1.MONUSDC",
            1000.0,
            IterationLimits::quoter(50.0, 100.0, 0.0),
            2.0,
            0.5,
            0.25,
        )
    }

    fn resting_order(side: Side, price: f64, remaining_quantity: f64) -> RestingOrder {
        RestingOrder {
            internal_order_id: InternalOrderId::from(format!("resting-{side:?}-{price}")),
            side,
            price,
            price_slack: 0.0,
            remaining_quantity,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
        }
    }

    fn submit_limit(side: Side, price: f64) -> OrderIntent {
        submit_limit_quantity(side, price, 1000.0)
    }

    fn submit_limit_quantity(side: Side, price: f64, quantity: f64) -> OrderIntent {
        OrderIntent::SubmitLimit {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side,
            price,
            quantity,
            post_only: false,
        }
    }

    fn cancel_order(order: &RestingOrder) -> OrderIntent {
        OrderIntent::CancelOrder {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            internal_order_id: order.internal_order_id.clone(),
        }
    }

    /// Resting orders at the given multiples of a 0.05 level spacing.
    fn level_orders(side: Side, indexes: &[f64]) -> Vec<RestingOrder> {
        indexes
            .iter()
            .map(|index| resting_order(side, index * 0.05, 1000.0))
            .collect()
    }

    /// Every intent on `side`: submits, modifies, and cancels of that side,
    /// including cancels of `orders` resting on it.
    fn intents_on_side(
        intents: &[OrderIntent],
        side: Side,
        orders: &[RestingOrder],
    ) -> Vec<OrderIntent> {
        intents
            .iter()
            .filter(|intent| match intent {
                OrderIntent::SubmitLimit { side: s, .. }
                | OrderIntent::ModifyLimit { side: s, .. }
                | OrderIntent::Cancel { side: s, .. } => *s == side,
                OrderIntent::CancelOrder {
                    internal_order_id, ..
                } => orders.iter().any(|order| {
                    order.side == side && order.internal_order_id == *internal_order_id
                }),
                _ => false,
            })
            .cloned()
            .collect()
    }

    /// The intents for one side: its submits, and cancels of its orders.
    fn side_intents(
        intents: &[OrderIntent],
        side: Side,
        orders: &[RestingOrder],
    ) -> Vec<OrderIntent> {
        intents
            .iter()
            .filter(|intent| match intent {
                OrderIntent::SubmitLimit {
                    side: intent_side, ..
                } => *intent_side == side,
                OrderIntent::CancelOrder {
                    internal_order_id, ..
                } => orders
                    .iter()
                    .any(|order| order.internal_order_id == *internal_order_id),
                _ => true,
            })
            .cloned()
            .collect()
    }

    fn crossed_book() -> BookEvent {
        BookEvent::new(
            "KURU1.MONUSDC",
            vec![BookLevel::new(100.02, 700.0)],
            vec![BookLevel::new(99.98, 600.0)],
        )
    }

    fn ctx(
        instrument_position: f64,
        mode: StrategyMode,
        fair_value_valid: bool,
        resting_orders: Vec<RestingOrder>,
    ) -> ActorContext<'static> {
        ActorContext {
            instrument_position,
            global_position: None,
            mode,
            fair_value: SignalSnapshot {
                value: SignalValue::Number(100.0),
                is_valid: fair_value_valid,
            },
            bid_fair_value: None,
            ask_fair_value: None,
            edge_signal: None,
            book: Cow::Owned(BookEvent::new(
                "KURU1.MONUSDC",
                vec![BookLevel::new(99.0, 1000.0)],
                vec![BookLevel::new(101.0, 1000.0)],
            )),
            tick_size: 0.01,
            order_rules: OrderSizeRules::default(),
            can_cancel_pending_submit: true,
            resting_orders: Cow::Owned(resting_orders),
            in_flight_ioc: InFlightIoc::default(),
            submits_muted: false,
            side_submits_muted: [false, false],
        }
    }
}
