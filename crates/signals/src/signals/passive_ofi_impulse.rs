//! `PassiveOFIImpulse` signal.
//!
//! Packet-level impulse measuring passive (non-trade) order flow imbalance near
//! the touch, designed to compose with `EMA`, `Accumulator`, `Aggregate`, and
//! `EOPSignalSampler`.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `band_bps`: non-negative width in basis points around the pre-update
//!   midpoint (default `15.0`). `0.0` selects canonical BBO mode
//!   (Cont–Kukanov–Stoikov 2014); positive values sum signed level quantity
//!   changes for all levels within `±band_bps` of the pre-update midpoint.
//!   Ignored when `levels` is set.
//! - `levels`: optional positive integer `N`. When set, diffs the top `N`
//!   price levels on each side weighted by harmonic rank `1 / (1 + rank)`,
//!   making the signal invariant to tick size and spread.
//! - `decay_bps`: optional positive exponential distance decay in basis points
//!   for `band_bps > 0` mode.
//! - `unit`: `"notional"` (default, `Δq * p`), `"base"` (`Δq`), or
//!   `"normalized"` (`ΔOFI_notional / max(prev_depth_notional, new_depth_notional)`).
//! - `component`: `"net"` (default, adds + cancels), `"add"`, `"cancel"`,
//!   `"queue_add"`, `"queue_cancel"`, `"reprice_add"`, or `"reprice_cancel"`.
//!   `queue_*` isolates same-price queue updates while `reprice_*` isolates
//!   new-level creations / BBO improvements (`reprice_add`) and full-level
//!   wipes / BBO drops (`reprice_cancel`).
//! - `power`: non-negative concave compression exponent (default `1.0`),
//!   applying `sign(x) * |x|^power` per book transition (`0.5` = square-root
//!   impact compression, `0.0` = signed event count).
//! - `passive_only`: boolean (default `true`). When `true`, excludes
//!   trade-induced book removals so passive OFI does not double-count
//!   aggressive trade flow.

mod matching;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use super::passive_flow::{BboState, Execution, Level, Unit, valid_book_bbo, visit_levels};
use matching::{Packet, Removal};
use monte_config::SignalConfig;
use monte_core::{InstrumentId, Side, SignalId};
use monte_feed::{Feed, FeedBookUpdate, FeedMultiLevelBookUpdate, FeedTradeUpdate, TradeUpdate};

use crate::{
    BookReach, BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_bool_param, optional_f64_param, required_id, required_string_param,
};

const DEFAULT_BAND_BPS: f64 = 15.0;
const EXTRA_RETAIN_BPS: f64 = 50.0;
const BBO_PRICE_EPS_REL: f64 = 1e-9;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OfiComponent {
    Net,
    Add,
    Cancel,
    QueueAdd,
    QueueCancel,
    RepriceAdd,
    RepriceCancel,
}

impl OfiComponent {
    fn parse(config: &SignalConfig) -> Result<Self, BuildError> {
        let Some(raw) = config.params.get("component") else {
            return Ok(Self::Net);
        };
        let Some(s) = raw.as_str() else {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "component".to_owned(),
                message: "must be a string".to_owned(),
            });
        };
        match s {
            "net" => Ok(Self::Net),
            "add" => Ok(Self::Add),
            "cancel" => Ok(Self::Cancel),
            "queue_add" => Ok(Self::QueueAdd),
            "queue_cancel" => Ok(Self::QueueCancel),
            "reprice_add" => Ok(Self::RepriceAdd),
            "reprice_cancel" => Ok(Self::RepriceCancel),
            other => Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "component".to_owned(),
                message: format!(
                    "must be net, add, cancel, queue_add, queue_cancel, reprice_add, or reprice_cancel, got {other}"
                ),
            }),
        }
    }

    fn is_add_only(self) -> bool {
        matches!(self, Self::Add | Self::QueueAdd | Self::RepriceAdd)
    }
}

fn apply_power(x: f64, power: f64) -> f64 {
    if x == 0.0 || !x.is_finite() {
        return 0.0;
    }
    if (power - 1.0).abs() < 1e-12 {
        x
    } else if power == 0.0 {
        x.signum()
    } else if (power - 0.5).abs() < 1e-12 {
        x.signum() * x.abs().sqrt()
    } else {
        x.signum() * libm::pow(x.abs(), power)
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct OfiDelta {
    queue_add: f64,
    queue_cancel: f64,
    reprice_add: f64,
    reprice_cancel: f64,
    prev_depth_notional: f64,
    new_depth_notional: f64,
}

impl OfiDelta {
    fn raw(self, component: OfiComponent) -> f64 {
        match component {
            OfiComponent::Net => self.add() + self.cancel(),
            OfiComponent::Add => self.add(),
            OfiComponent::Cancel => self.cancel(),
            OfiComponent::QueueAdd => self.queue_add,
            OfiComponent::QueueCancel => self.queue_cancel,
            OfiComponent::RepriceAdd => self.reprice_add,
            OfiComponent::RepriceCancel => self.reprice_cancel,
        }
    }

    fn add(self) -> f64 {
        self.queue_add + self.reprice_add
    }

    fn cancel(self) -> f64 {
        self.queue_cancel + self.reprice_cancel
    }

    fn norm_denom(self) -> f64 {
        self.prev_depth_notional.max(self.new_depth_notional)
    }
}

enum OfiEvent<'a> {
    Sync,
    Book,
    Trade(&'a TradeUpdate),
}

#[derive(Clone, Copy)]
enum Transition {
    Invalid,
    Seed,
    Book(OfiDelta),
    Trade {
        delta: OfiDelta,
        weight: f64,
        in_scope: bool,
        resting: f64,
    },
    Skip,
}

/// Shared across components and powers. Only the first callback for a feed
/// event advances the book. The rest read the same delta and removals.
struct OfiBook {
    match_trades: bool,
    removals: Vec<Removal>,
    last: Option<(u64, Transition)>,
    band_bps: f64,
    retain_bps: f64,
    decay_bps: Option<f64>,
    levels: Option<usize>,
    unit: Unit,
    seeded: bool,
    prev_mid: f64,
    prev_bbo: Option<BboState>,
    prev_bids: Vec<(f64, f64)>,
    prev_asks: Vec<(f64, f64)>,
    /// Cached `distance_weight(price)` per side for `cached_dw_mid`, used by
    /// `compute_band_delta` when `unit == Normalized` and `decay_bps` is set.
    cached_dw_mid: f64,
    cached_bid_dw: Vec<(f64, f64)>,
    cached_ask_dw: Vec<(f64, f64)>,
    dw_scratch: Vec<(f64, f64)>,
}

struct PassiveOfiImpulseSignal {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    trade_update_subscriptions: Vec<InstrumentId>,
    book: Rc<RefCell<OfiBook>>,
    unit: Unit,
    component: OfiComponent,
    power: f64,
    passive_only: bool,
    // A later trade can revise a contribution using this output's power.
    // Matching and the published packet total must remain local to the output.
    packet: Packet,
    packet_ofi: f64,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for PassiveOfiImpulseSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn book_reach(&self) -> BookReach {
        let book = self.book.borrow();
        match book.levels {
            Some(levels) => BookReach::levels(levels),
            None => BookReach::bps(Some(book.band_bps)),
        }
    }

    fn trade_update_subscriptions(&self) -> &[InstrumentId] {
        &self.trade_update_subscriptions
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    /// The reset after a packet does nothing the second time.
    fn sees_every_event(&self) -> bool {
        false
    }

    fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        if event.is_synthetic && self.passive_only {
            return self.apply_book_transition(ctx, event.feed, None, OfiEvent::Sync);
        }
        let paired = event
            .update
            .as_ref()
            .filter(|_| event.is_trade_order)
            .map(|u| Level::new(u.side, u.price));
        self.apply_book_transition(ctx, event.feed, paired, OfiEvent::Book)
    }

    fn on_multi_level_book_update(
        &mut self,
        ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        if event.is_snapshot {
            self.packet.clear();
            return self.apply_book_transition(ctx, event.feed, None, OfiEvent::Sync);
        }
        self.apply_book_transition(ctx, event.feed, None, OfiEvent::Book)
    }

    fn on_trade_update(&mut self, ctx: &SignalContext, event: &FeedTradeUpdate) -> SignalUpdate {
        // An off-book trade took nothing from the visible book, so there is no
        // decrease to deduct it from.
        if !self.passive_only || !event.book_trade {
            return SignalUpdate::none();
        }

        let trade = &event.update;
        let transition = self.book.borrow_mut().transition(
            ctx.feed_event_id,
            event.feed,
            OfiEvent::Trade(trade),
        );
        let (delta, weight, in_scope, resting) = match transition {
            Transition::Invalid => return self.invalidate(),
            Transition::Seed => return self.set_number_and_validity(Some(self.packet_ofi)),
            Transition::Skip => return SignalUpdate::none(),
            Transition::Trade {
                delta,
                weight,
                in_scope,
                resting,
            } => (delta, weight, in_scope, resting),
            Transition::Book(_) => unreachable!(),
        };
        if self.component.is_add_only() {
            return SignalUpdate::none();
        }
        let mut execution = Execution::new(trade);
        let mut change = 0.;
        let mut passive = 0.;
        for &removal in &self.book.borrow().removals {
            let residual = execution.residual(removal.level, removal.before, removal.qty);
            passive += removal.selected(self.component) * (residual / removal.qty);
        }
        if passive != 0. && self.denominator(delta) > 0. {
            change += apply_power(passive / self.denominator(delta), self.power);
        }
        let level = execution.level;
        let mut qty = execution.remaining;
        // A prior reduction can move the price out of the current band.
        // Its original scope and weight still apply.
        change += self.packet.match_book(level, &mut qty, self.power);
        if in_scope && qty > 0. {
            let signed =
                -side_sign(trade.side) * qty * self.unit.price_weight(trade.price) * weight;
            let provisional = Removal {
                before: qty,
                level,
                qty,
                signed,
                wipe: resting > 0. && qty + resting * 1e-9 >= resting,
            };
            let denom = if matches!(self.unit, Unit::Normalized) {
                delta.norm_denom().max(qty * trade.price * weight)
            } else {
                1.
            };
            if signed.is_finite() {
                change += self.packet.provisional(
                    level,
                    qty,
                    provisional.selected(self.component),
                    denom,
                    self.power,
                );
            }
        }
        if change == 0. || !change.is_finite() {
            return SignalUpdate::none();
        }
        self.packet_ofi += change;
        self.set_number_and_validity(Some(self.packet_ofi))
    }

    fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.packet_ofi = 0.0;
        self.packet.clear();
        if self.book.borrow().seeded {
            self.set_number_and_validity(Some(0.0))
        } else {
            self.set_number_and_validity(None)
        }
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl PassiveOfiImpulseSignal {
    fn invalidate(&mut self) -> SignalUpdate {
        self.packet_ofi = 0.;
        self.packet.clear();
        self.set_number_and_validity(None)
    }

    fn apply_book_transition(
        &mut self,
        ctx: &SignalContext,
        feed: &Feed,
        paired: Option<Level>,
        event: OfiEvent<'_>,
    ) -> SignalUpdate {
        let transition = self
            .book
            .borrow_mut()
            .transition(ctx.feed_event_id, feed, event);
        let delta = match transition {
            Transition::Invalid => return self.invalidate(),
            Transition::Seed => return self.set_number_and_validity(Some(self.packet_ofi)),
            Transition::Book(delta) => delta,
            _ => unreachable!(),
        };
        let book = self.book.borrow();
        let inc = if !self.component.is_add_only() && !book.removals.is_empty() {
            self.packet.book(
                &book.removals,
                self.component,
                delta,
                self.denominator(delta),
                self.power,
                paired,
            )
        } else {
            apply_power(self.select_delta(delta), self.power)
        };
        drop(book);
        if inc.is_finite() {
            self.packet_ofi += inc;
        }
        self.set_number_and_validity(Some(self.packet_ofi))
    }

    fn denominator(&self, delta: OfiDelta) -> f64 {
        if matches!(self.unit, Unit::Normalized) {
            delta.norm_denom()
        } else {
            1.
        }
    }

    fn select_delta(&self, delta: OfiDelta) -> f64 {
        let denom = self.denominator(delta);
        if denom > 0.0 {
            delta.raw(self.component) / denom
        } else {
            0.0
        }
    }
}

impl OfiBook {
    fn transition(&mut self, id: u64, feed: &Feed, event: OfiEvent<'_>) -> Transition {
        if let Some((last, result)) = self.last
            && last == id
        {
            return result;
        }
        let result = self.advance(feed, event);
        self.last = Some((id, result));
        result
    }

    fn advance(&mut self, feed: &Feed, event: OfiEvent<'_>) -> Transition {
        let Some((mid, bbo)) = valid_book_bbo(feed) else {
            self.seeded = false;
            self.prev_mid = 0.0;
            self.prev_bbo = None;
            self.prev_bids.clear();
            self.prev_asks.clear();
            self.cached_dw_mid = 0.0;
            self.cached_bid_dw.clear();
            self.cached_ask_dw.clear();
            return Transition::Invalid;
        };
        let result = if matches!(event, OfiEvent::Sync) || !self.seeded {
            Transition::Seed
        } else if let OfiEvent::Trade(trade) = event {
            if !self.match_trades
                || !trade.price.is_finite()
                || !trade.size.is_finite()
                || trade.price <= 0.
                || trade.size <= 0.
            {
                Transition::Skip
            } else {
                let delta = self.compute_delta(feed, bbo);
                let in_scope = self.trade_in_scope(trade.side, trade.price);
                // Capture the pre-trade quantity before reseeding. Each output
                // classifies the residual after matching earlier reductions.
                let (weight, resting) = if in_scope {
                    (
                        self.distance_weight(trade.price),
                        self.resting_quantity(trade.side, trade.price),
                    )
                } else {
                    (0., 0.)
                };
                Transition::Trade {
                    delta,
                    weight,
                    in_scope,
                    resting,
                }
            }
        } else {
            Transition::Book(self.compute_delta(feed, bbo))
        };
        self.seed_from_feed(feed, mid, bbo);
        result
    }

    // Inlining this into the shared transition added register moves and stack
    // loads per retained level in release builds, especially for wide bands.
    #[inline(never)]
    fn seed_from_feed(&mut self, feed: &Feed, mid: f64, bbo: BboState) {
        self.seeded = true;
        self.prev_mid = mid;
        self.prev_bbo = Some(bbo);
        if let Some(n) = self.levels {
            let keep = n * 2 + 4;
            self.prev_bids.clear();
            for level in feed.buy_book().levels().iter().take(keep) {
                self.prev_bids.push((level.price, level.quantity()));
            }
            self.prev_asks.clear();
            for level in feed.sell_book().levels().iter().take(keep) {
                self.prev_asks.push((level.price, level.quantity()));
            }
        } else if self.band_bps > 0.0 {
            let low = mid * (1.0 - self.retain_bps / 10_000.0);
            let high = mid * (1.0 + self.retain_bps / 10_000.0);
            self.prev_bids.clear();
            for level in feed.buy_book().levels() {
                if level.price < low {
                    break;
                }
                if level.price <= high {
                    self.prev_bids.push((level.price, level.quantity()));
                }
            }
            self.prev_asks.clear();
            for level in feed.sell_book().levels() {
                if level.price > high {
                    break;
                }
                if level.price >= low {
                    self.prev_asks.push((level.price, level.quantity()));
                }
            }
        }
    }

    fn distance_weight(&self, price: f64) -> f64 {
        let Some(decay_bps) = self.decay_bps else {
            return 1.0;
        };
        if self.levels.is_some() || self.band_bps == 0.0 || self.prev_mid <= 0.0 {
            return 1.0;
        }
        let dist_bps = ((price - self.prev_mid).abs() / self.prev_mid) * 10_000.0;
        libm::exp(-dist_bps / decay_bps)
    }

    fn trade_in_scope(&self, side: Side, price: f64) -> bool {
        if let Some(n) = self.levels {
            match side {
                Side::Buy => {
                    let cutoff = top_n_cutoff(&self.prev_asks, n);
                    cutoff.is_some_and(|c| price <= c * (1.0 + BBO_PRICE_EPS_REL))
                }
                Side::Sell => {
                    let cutoff = top_n_cutoff(&self.prev_bids, n);
                    cutoff.is_some_and(|c| price >= c * (1.0 - BBO_PRICE_EPS_REL))
                }
            }
        } else if self.band_bps > 0.0 {
            if self.prev_mid <= 0.0 {
                return false;
            }
            ((price - self.prev_mid).abs() / self.prev_mid) * 10_000.0 <= self.band_bps
        } else {
            let Some(prev) = self.prev_bbo else {
                return false;
            };
            match side {
                Side::Buy => price <= prev.ask_price * (1.0 + BBO_PRICE_EPS_REL),
                Side::Sell => price >= prev.bid_price * (1.0 - BBO_PRICE_EPS_REL),
            }
        }
    }

    fn resting_quantity(&self, side: Side, price: f64) -> f64 {
        if self.levels.is_none() && self.band_bps == 0.0 {
            let Some(prev) = self.prev_bbo else {
                return 0.;
            };
            let (level_price, level_qty) = match side {
                Side::Buy => (prev.ask_price, prev.ask_qty),
                Side::Sell => (prev.bid_price, prev.bid_qty),
            };
            return if level_qty > 0.0
                && (price - level_price).abs() <= level_price * BBO_PRICE_EPS_REL
            {
                level_qty
            } else {
                0.
            };
        }
        let levels = match side {
            Side::Buy => &self.prev_asks,
            Side::Sell => &self.prev_bids,
        };
        levels
            .iter()
            .find(|(p, _)| (*p - price).abs() <= p.abs() * BBO_PRICE_EPS_REL)
            .map_or(0., |(_, qty)| *qty)
    }

    fn compute_delta(&mut self, feed: &Feed, new_bbo: BboState) -> OfiDelta {
        self.removals.clear();
        if let Some(n) = self.levels {
            self.compute_top_n_delta(feed, n)
        } else if self.band_bps == 0.0 {
            self.compute_bbo_delta(new_bbo)
        } else {
            self.compute_band_delta(feed)
        }
    }

    fn compute_bbo_delta(&mut self, new_bbo: BboState) -> OfiDelta {
        let Some(prev) = self.prev_bbo else {
            return OfiDelta::default();
        };
        let mut record = removal_recorder(&mut self.removals, self.match_trades);
        let mut d = OfiDelta {
            prev_depth_notional: prev.bid_price * prev.bid_qty + prev.ask_price * prev.ask_qty,
            new_depth_notional: new_bbo.bid_price * new_bbo.bid_qty
                + new_bbo.ask_price * new_bbo.ask_qty,
            ..Default::default()
        };

        // Bid side (Cont-Kukanov-Stoikov 2014):
        // P_new^b > P_prev^b => +q_new^b (reprice_add)
        // P_new^b < P_prev^b => -q_prev^b (reprice_cancel)
        // P_new^b == P_prev^b => q_new^b - q_prev^b (queue_add / queue_cancel)
        if new_bbo.bid_price > prev.bid_price {
            d.reprice_add += new_bbo.bid_qty * self.unit.price_weight(new_bbo.bid_price);
        } else if new_bbo.bid_price < prev.bid_price {
            let mag = prev.bid_qty * self.unit.price_weight(prev.bid_price);
            d.reprice_cancel -= mag;
            record(Side::Buy, prev.bid_price, prev.bid_qty, 0., -mag);
        } else {
            let dq = new_bbo.bid_qty - prev.bid_qty;
            let w = self.unit.price_weight(new_bbo.bid_price);
            if dq > 0.0 {
                d.queue_add += dq * w;
            } else if dq < 0.0 {
                d.queue_cancel += dq * w;
                record(
                    Side::Buy,
                    prev.bid_price,
                    prev.bid_qty,
                    new_bbo.bid_qty,
                    dq * w,
                );
            }
        }

        // Ask side (negated so ask add is bearish and ask cancel is bullish):
        // P_new^a < P_prev^a => -q_new^a (reprice_add)
        // P_new^a > P_prev^a => +q_prev^a (reprice_cancel)
        // P_new^a == P_prev^a => -(q_new^a - q_prev^a) (queue_add / queue_cancel)
        if new_bbo.ask_price < prev.ask_price {
            d.reprice_add -= new_bbo.ask_qty * self.unit.price_weight(new_bbo.ask_price);
        } else if new_bbo.ask_price > prev.ask_price {
            let mag = prev.ask_qty * self.unit.price_weight(prev.ask_price);
            d.reprice_cancel += mag;
            record(Side::Sell, prev.ask_price, prev.ask_qty, 0., mag);
        } else {
            let dq = new_bbo.ask_qty - prev.ask_qty;
            let w = self.unit.price_weight(new_bbo.ask_price);
            if dq > 0.0 {
                d.queue_add -= dq * w;
            } else if dq < 0.0 {
                d.queue_cancel -= dq * w;
                record(
                    Side::Sell,
                    prev.ask_price,
                    prev.ask_qty,
                    new_bbo.ask_qty,
                    -dq * w,
                );
            }
        }

        d
    }

    fn compute_top_n_delta(&mut self, feed: &Feed, n: usize) -> OfiDelta {
        let mut record = removal_recorder(&mut self.removals, self.match_trades);
        let mut d = OfiDelta::default();

        // Anchor the top-N price cutoffs on the pre-update book so a small move
        // does not pop resting tail levels in and out of the diff.
        let bid_low = top_n_cutoff(&self.prev_bids, n).unwrap_or(0.0);
        let ask_high = top_n_cutoff(&self.prev_asks, n).unwrap_or(f64::INFINITY);

        let mut accumulate = |side: Side, price: f64, pq: f64, nq: f64, rank: usize| {
            let rw = 1.0 / rank as f64;
            d.prev_depth_notional += price * pq * rw;
            d.new_depth_notional += price * nq * rw;
            let weighted = (nq - pq) * self.unit.price_weight(price) * rw * side_sign(side);
            if pq == 0.0 && nq > 0.0 {
                d.reprice_add += weighted;
            } else if pq > 0.0 && nq == 0.0 {
                d.reprice_cancel += weighted;
                record(side, price, pq, nq, weighted);
            } else if nq > pq {
                d.queue_add += weighted;
            } else if nq < pq {
                d.queue_cancel += weighted;
                record(side, price, pq, nq, weighted);
            }
        };
        let mut rank = 0;
        visit_levels::<true>(
            &self.prev_bids[..n.min(self.prev_bids.len())],
            feed.buy_book()
                .levels()
                .iter()
                .take_while(|l| l.price >= bid_low)
                .map(|l| (l.price, l.quantity())),
            |p, before, after| {
                rank += 1;
                accumulate(Side::Buy, p, before, after, rank);
            },
        );
        rank = 0;
        visit_levels::<false>(
            &self.prev_asks[..n.min(self.prev_asks.len())],
            feed.sell_book()
                .levels()
                .iter()
                .take_while(|l| l.price <= ask_high)
                .map(|l| (l.price, l.quantity())),
            |p, before, after| {
                rank += 1;
                accumulate(Side::Sell, p, before, after, rank);
            },
        );
        d
    }

    fn compute_band_delta(&mut self, feed: &Feed) -> OfiDelta {
        let prev_mid = self.prev_mid;
        let low = prev_mid * (1.0 - self.band_bps / 10_000.0);
        let high = prev_mid * (1.0 + self.band_bps / 10_000.0);
        let needs_depth = matches!(self.unit, Unit::Normalized);
        let decay_bps = self.decay_bps.filter(|_| prev_mid > 0.0);
        let use_cache = needs_depth && decay_bps.is_some();
        if use_cache && self.cached_dw_mid != prev_mid {
            self.cached_bid_dw.clear();
            self.cached_ask_dw.clear();
            self.cached_dw_mid = prev_mid;
        }
        let mut record = removal_recorder(&mut self.removals, self.match_trades);
        let mut d = OfiDelta::default();

        // Bid side: sorted descending by price.
        let prev_bids = &self.prev_bids;
        let new_bids = feed.buy_book().levels();
        let mut i = 0;
        let mut j = 0;
        let mut k = 0;
        while i < prev_bids.len() && prev_bids[i].0 > high {
            i += 1;
        }
        while j < new_bids.len() && new_bids[j].price > high {
            j += 1;
        }
        if use_cache {
            self.dw_scratch.clear();
        }
        loop {
            let prev_item = prev_bids.get(i).copied().filter(|(p, _)| *p >= low);
            let new_item = new_bids
                .get(j)
                .map(|l| (l.price, l.quantity()))
                .filter(|(p, _)| *p >= low);
            let (price, pq, nq) = match (prev_item, new_item) {
                (Some((pp, pq)), Some((np, nq))) if pp == np => {
                    i += 1;
                    j += 1;
                    (pp, pq, nq)
                }
                (Some((pp, pq)), Some((np, _))) if pp > np => {
                    i += 1;
                    (pp, pq, 0.0)
                }
                (Some(_), Some((np, nq))) => {
                    j += 1;
                    (np, 0.0, nq)
                }
                (Some((pp, pq)), None) => {
                    i += 1;
                    (pp, pq, 0.0)
                }
                (None, Some((np, nq))) => {
                    j += 1;
                    (np, 0.0, nq)
                }
                (None, None) => break,
            };
            if !needs_depth && pq == nq {
                continue;
            }
            let dw = band_distance_weight(
                price,
                prev_mid,
                decay_bps,
                use_cache,
                true,
                &self.cached_bid_dw,
                &mut k,
                &mut self.dw_scratch,
            );
            if needs_depth {
                d.prev_depth_notional += price * pq * dw;
                d.new_depth_notional += price * nq * dw;
            }
            if pq == nq {
                continue;
            }
            let weighted = (nq - pq) * self.unit.price_weight(price) * dw;
            if pq == 0.0 && nq > 0.0 {
                d.reprice_add += weighted;
            } else if pq > 0.0 && nq == 0.0 {
                d.reprice_cancel += weighted;
                record(Side::Buy, price, pq, nq, weighted);
            } else if weighted > 0.0 {
                d.queue_add += weighted;
            } else if weighted < 0.0 {
                d.queue_cancel += weighted;
                record(Side::Buy, price, pq, nq, weighted);
            }
        }
        if use_cache {
            std::mem::swap(&mut self.cached_bid_dw, &mut self.dw_scratch);
            self.dw_scratch.clear();
        }

        // Ask side: sorted ascending by price.
        let prev_asks = &self.prev_asks;
        let new_asks = feed.sell_book().levels();
        let mut i = 0;
        let mut j = 0;
        let mut k = 0;
        while i < prev_asks.len() && prev_asks[i].0 < low {
            i += 1;
        }
        while j < new_asks.len() && new_asks[j].price < low {
            j += 1;
        }
        loop {
            let prev_item = prev_asks.get(i).copied().filter(|(p, _)| *p <= high);
            let new_item = new_asks
                .get(j)
                .map(|l| (l.price, l.quantity()))
                .filter(|(p, _)| *p <= high);
            let (price, pq, nq) = match (prev_item, new_item) {
                (Some((pp, pq)), Some((np, nq))) if pp == np => {
                    i += 1;
                    j += 1;
                    (pp, pq, nq)
                }
                (Some((pp, pq)), Some((np, _))) if pp < np => {
                    i += 1;
                    (pp, pq, 0.0)
                }
                (Some(_), Some((np, nq))) => {
                    j += 1;
                    (np, 0.0, nq)
                }
                (Some((pp, pq)), None) => {
                    i += 1;
                    (pp, pq, 0.0)
                }
                (None, Some((np, nq))) => {
                    j += 1;
                    (np, 0.0, nq)
                }
                (None, None) => break,
            };
            if !needs_depth && pq == nq {
                continue;
            }
            let dw = band_distance_weight(
                price,
                prev_mid,
                decay_bps,
                use_cache,
                false,
                &self.cached_ask_dw,
                &mut k,
                &mut self.dw_scratch,
            );
            if needs_depth {
                d.prev_depth_notional += price * pq * dw;
                d.new_depth_notional += price * nq * dw;
            }
            if pq == nq {
                continue;
            }
            let weighted = (nq - pq) * self.unit.price_weight(price) * dw;
            if pq == 0.0 && nq > 0.0 {
                d.reprice_add -= weighted;
            } else if pq > 0.0 && nq == 0.0 {
                d.reprice_cancel -= weighted;
                record(Side::Sell, price, pq, nq, -weighted);
            } else if weighted > 0.0 {
                d.queue_add -= weighted;
            } else if weighted < 0.0 {
                d.queue_cancel -= weighted;
                record(Side::Sell, price, pq, nq, -weighted);
            }
        }
        if use_cache {
            std::mem::swap(&mut self.cached_ask_dw, &mut self.dw_scratch);
            self.dw_scratch.clear();
        }

        d
    }
}
impl MutableSignalState for PassiveOfiImpulseSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

#[inline]
fn band_distance_weight(
    price: f64,
    prev_mid: f64,
    decay_bps: Option<f64>,
    use_cache: bool,
    descending: bool,
    cached: &[(f64, f64)],
    cursor: &mut usize,
    scratch: &mut Vec<(f64, f64)>,
) -> f64 {
    let Some(decay) = decay_bps else {
        return 1.0;
    };
    if !use_cache {
        return libm::exp(-(((price - prev_mid).abs() / prev_mid) * 10_000.0) / decay);
    }
    while *cursor < cached.len()
        && if descending {
            cached[*cursor].0 > price
        } else {
            cached[*cursor].0 < price
        }
    {
        *cursor += 1;
    }
    let w = if *cursor < cached.len() && cached[*cursor].0 == price {
        let w = cached[*cursor].1;
        *cursor += 1;
        w
    } else {
        libm::exp(-(((price - prev_mid).abs() / prev_mid) * 10_000.0) / decay)
    };
    scratch.push((price, w));
    w
}

// Scope the print and the associated book diff identically on thin books.
fn top_n_cutoff(levels: &[(f64, f64)], n: usize) -> Option<f64> {
    levels[..levels.len().min(n)]
        .last()
        .map(|(price, _)| *price)
}

fn removal_recorder(
    removals: &mut Vec<Removal>,
    enabled: bool,
) -> impl FnMut(Side, f64, f64, f64, f64) {
    move |side, price, before, after, signed| {
        if enabled {
            removals.push(Removal {
                level: Level::new(side, price),
                before,
                qty: before - after,
                signed,
                wipe: after == 0.,
            });
        }
    }
}

fn side_sign(side: Side) -> f64 {
    match side {
        Side::Buy => 1.0,
        Side::Sell => -1.0,
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct OfiKey {
    instrument: InstrumentId,
    band_bits: u64,
    decay_bits: Option<u64>,
    levels: Option<usize>,
    unit: Unit,
    passive_only: bool,
}

#[derive(Default)]
pub(crate) struct PassiveOfiFactory {
    books: BTreeMap<OfiKey, Rc<RefCell<OfiBook>>>,
}

impl crate::SignalFactory for PassiveOfiFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        let instrument: InstrumentId = required_string_param(config, "instrument")?.into();
        let band_bps = optional_f64_param(config, "band_bps")?.unwrap_or(DEFAULT_BAND_BPS);
        if !band_bps.is_finite() || band_bps < 0.0 {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "band_bps".to_owned(),
                message: "must be finite and non-negative".to_owned(),
            });
        }
        let decay_bps = optional_f64_param(config, "decay_bps")?;
        if let Some(d) = decay_bps
            && (!d.is_finite() || d <= 0.0)
        {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "decay_bps".to_owned(),
                message: "must be finite and positive".to_owned(),
            });
        }
        let levels = match optional_f64_param(config, "levels")? {
            None => None,
            Some(v) => {
                if !v.is_finite() || v < 1.0 || v.fract() != 0.0 {
                    return Err(BuildError::InvalidField {
                        signal: config.id.clone(),
                        field: "levels".to_owned(),
                        message: "must be a positive integer".to_owned(),
                    });
                }
                Some(v as usize)
            }
        };
        let power = optional_f64_param(config, "power")?.unwrap_or(1.0);
        if !power.is_finite() || power < 0.0 {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "power".to_owned(),
                message: "must be finite and non-negative".to_owned(),
            });
        }
        let unit = Unit::parse(config, Unit::Notional)?;
        let component = OfiComponent::parse(config)?;
        let passive_only = optional_bool_param(config, "passive_only", true)?;
        // Canonicalize parameters ignored by top-N and BBO mode. Component
        // and power are applied to the shared delta by each output.
        let band_bps = if levels.is_some() || band_bps == 0.0 {
            0.0
        } else {
            band_bps
        };
        let decay_bps = decay_bps.filter(|_| band_bps > 0.0);
        let retain_bps = (band_bps * 2.0).max(band_bps + EXTRA_RETAIN_BPS);

        let trade_update_subscriptions = if passive_only {
            vec![instrument.clone()]
        } else {
            Vec::new()
        };

        let key = OfiKey {
            instrument: instrument.clone(),
            band_bits: band_bps.to_bits(),
            decay_bits: decay_bps.map(f64::to_bits),
            levels,
            unit,
            passive_only,
        };
        let book = self.books.entry(key).or_insert_with(|| {
            Rc::new(RefCell::new(OfiBook {
                last: None,
                match_trades: false,
                removals: Vec::new(),
                band_bps,
                retain_bps,
                decay_bps,
                levels,
                unit,
                seeded: false,
                prev_mid: 0.0,
                prev_bbo: None,
                prev_bids: Vec::new(),
                prev_asks: Vec::new(),
                cached_dw_mid: 0.0,
                cached_bid_dw: Vec::new(),
                cached_ask_dw: Vec::new(),
                dw_scratch: Vec::new(),
            }))
        });
        book.borrow_mut().match_trades |= passive_only && !component.is_add_only();
        Ok(Box::new(PassiveOfiImpulseSignal {
            id: required_id(config)?,
            book_update_subscriptions: vec![instrument],
            trade_update_subscriptions,
            book: Rc::clone(book),
            unit,
            component,
            power,
            passive_only,
            packet: Packet::default(),
            packet_ofi: 0.0,
            value: SignalValue::default(),
            is_valid: false,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalFactory, SignalGraph, SignalRegistry,
        test_support::{assert_signal_number_close, signal_config},
    };
    use monte_core::Side;
    use monte_feed::{
        BookUpdate, Feed, FeedBookLevel, FeedBookUpdate, FeedMultiLevelBookUpdate, FeedTradeUpdate,
        MultiLevelBookUpdate, TradeUpdate,
    };
    use serde_json::{Value, json};

    fn seeded_feed(graph: &SignalGraph, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> Feed {
        let mut feed = Feed::from_levels(
            "EX.A",
            bids.iter()
                .map(|&(p, q)| FeedBookLevel::aggregate(p, q))
                .collect::<Vec<_>>(),
            asks.iter()
                .map(|&(p, q)| FeedBookLevel::aggregate(p, q))
                .collect::<Vec<_>>(),
        );
        graph.apply_feed_subscriptions(&mut feed);
        feed
    }

    fn book_upd(side: Side, price: f64, qty: f64, ts: u64) -> BookUpdate {
        BookUpdate::new(ts, side, price, 0.0, qty)
    }

    fn send_snapshot(graph: &mut SignalGraph, feed: &Feed, ts: u64) {
        graph.on_multi_level_book_update(&FeedMultiLevelBookUpdate::snapshot(feed, ts));
        graph.on_after_packet();
    }

    fn send_book_delta(
        graph: &mut SignalGraph,
        feed: &Feed,
        side: Side,
        price: f64,
        qty: f64,
        ts: u64,
    ) {
        graph.on_book_update(&FeedBookUpdate::new(feed, book_upd(side, price, qty, ts)));
    }

    #[test]
    fn factory_keys_book_history_and_enables_matching_only_when_needed() {
        let mut factory = PassiveOfiFactory::default();
        let mut config = signal_config(
            "add",
            "PassiveOFIImpulse",
            vec![("instrument", json!("EX.A")), ("component", json!("add"))],
        );
        let _add = factory.build(&config).unwrap();
        let book = Rc::clone(factory.books.values().next().unwrap());
        assert!(!book.borrow().match_trades);

        config.id = Some("cancel".into());
        config.params.insert("component".into(), json!("cancel"));
        config.params.insert("power".into(), json!(0.5));
        let _cancel = factory.build(&config).unwrap();
        assert_eq!(factory.books.len(), 1);
        assert!(book.borrow().match_trades);

        for (field, value) in [
            ("instrument", json!("EX.B")),
            ("band_bps", json!(0)),
            ("decay_bps", json!(5)),
            ("levels", json!(3)),
            ("unit", json!("normalized")),
            ("passive_only", json!(false)),
        ] {
            let mut other = config.clone();
            other.params.insert(field.into(), value);
            factory.build(&other).unwrap();
        }
        assert_eq!(factory.books.len(), 7);

        // Neither top-N nor BBO uses distance decay. Top-N also ignores the band.
        config.params.insert("decay_bps".into(), json!(2));
        config.params.insert("band_bps".into(), json!(-0.0));
        factory.build(&config).unwrap();
        config.params.insert("levels".into(), json!(3));
        factory.build(&config).unwrap();
        assert_eq!(factory.books.len(), 7);
    }

    #[test]
    fn sibling_outputs_preserve_values_validity_and_notifications() {
        let configs = [
            ("add", "add", 1.0),
            ("net", "net", 1.0),
            ("sqrt", "net", 0.5),
            ("cancel", "cancel", 0.0),
            ("queue", "queue_cancel", 1.0),
            ("wipe", "reprice_cancel", 1.0),
        ]
        .map(|(id, component, power)| {
            signal_config(
                id,
                "PassiveOFIImpulse",
                vec![
                    ("instrument", json!("EX.A")),
                    ("band_bps", json!(300)),
                    ("component", json!(component)),
                    ("power", json!(power)),
                ],
            )
        });
        let registry = SignalRegistry::with_builtins();
        let trace = |configs: &[SignalConfig], id: &SignalId| {
            let mut graph = SignalGraph::from_configs(configs, &registry).unwrap();
            let mut feed = seeded_feed(&graph, &[(100., 10.)], &[(101., 5.), (102., 10.)]);
            let mut trace = Vec::new();
            let mut record =
                |graph: &SignalGraph, notifications: Vec<crate::SignalNotification>| {
                    let updates = notifications
                        .into_iter()
                        .filter(|n| &n.id == id)
                        .collect::<Vec<_>>();
                    trace.push((graph.signal_snapshot(id).unwrap(), updates));
                };
            let updates =
                graph.on_multi_level_book_update(&FeedMultiLevelBookUpdate::snapshot(&feed, 1));
            record(&graph, updates);
            // A partial reduction, two identical prints, a wipe and a fresh addition.
            let trade = TradeUpdate::new(2, Side::Buy, 101., 1.);
            for qty in [Some(4.), None, None, Some(0.), Some(3.)] {
                let updates = if let Some(qty) = qty {
                    let update = book_upd(Side::Sell, 101., qty, 2);
                    feed.apply_book_update(&update);
                    graph.on_book_update(&FeedBookUpdate::new(&feed, update))
                } else {
                    graph.on_trade_update(&FeedTradeUpdate::new(&feed, trade))
                };
                record(&graph, updates);
            }
            let updates = graph.on_after_packet();
            record(&graph, updates);
            let empty = seeded_feed(&graph, &[], &[]);
            for state in [&empty, &feed] {
                let updates =
                    graph.on_multi_level_book_update(&FeedMultiLevelBookUpdate::snapshot(state, 3));
                record(&graph, updates);
            }
            trace
        };
        for config in &configs {
            let id = config.id.as_ref().unwrap();
            assert_eq!(
                trace(&configs, id),
                trace(std::slice::from_ref(config), id),
                "{id:?}"
            );
        }
    }

    #[test]
    fn band_mode_signs_units_and_components() {
        let mut graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:notional",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(20.0)),
                        ("unit", json!("notional")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:base",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(20.0)),
                        ("unit", json!("base")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:norm",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(20.0)),
                        ("unit", json!("normalized")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:add",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(20.0)),
                        ("unit", json!("base")),
                        ("component", json!("add")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(20.0)),
                        ("unit", json!("base")),
                        ("component", json!("cancel")),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        // Initial snapshot: mid = 100.0, band = [99.8, 100.2].
        // Depth in band: bid 99.9 * 10 = 999, ask 100.1 * 10 = 1001 => total = 2000.
        let mut feed = seeded_feed(
            &graph,
            &[(99.9, 10.0), (99.0, 50.0)],
            &[(100.1, 10.0), (101.0, 50.0)],
        );
        send_snapshot(&mut graph, &feed, 1);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:notional", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:base", 0.0);

        // 1. Bid add inside band (+5 @ 99.9) => positive OFI.
        feed.apply_book_update(&book_upd(Side::Buy, 99.9, 15.0, 2));
        send_book_delta(&mut graph, &feed, Side::Buy, 99.9, 15.0, 2);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:base", 5.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:notional", 5.0 * 99.9);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:add", 5.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:cancel", 0.0);
        // new_depth = 15 * 99.9 + 10 * 100.1 = 2499.5
        assert_signal_number_close(
            &graph,
            "PassiveOFIImpulse:norm",
            (5.0 * 99.9) / (15.0 * 99.9 + 10.0 * 100.1),
        );
        graph.on_after_packet();
        assert_signal_number_close(&graph, "PassiveOFIImpulse:base", 0.0);

        // 2. Bid cancel inside band (-3 @ 99.9) => negative OFI.
        feed.apply_book_update(&book_upd(Side::Buy, 99.9, 12.0, 3));
        send_book_delta(&mut graph, &feed, Side::Buy, 99.9, 12.0, 3);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:base", -3.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:add", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:cancel", -3.0);
        graph.on_after_packet();

        // 3. Ask add inside band (+4 @ 100.1) => negative OFI.
        feed.apply_book_update(&book_upd(Side::Sell, 100.1, 14.0, 4));
        send_book_delta(&mut graph, &feed, Side::Sell, 100.1, 14.0, 4);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:base", -4.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:add", -4.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:cancel", 0.0);
        graph.on_after_packet();

        // 4. Ask cancel inside band (-6 @ 100.1) => positive OFI.
        feed.apply_book_update(&book_upd(Side::Sell, 100.1, 8.0, 5));
        send_book_delta(&mut graph, &feed, Side::Sell, 100.1, 8.0, 5);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:base", 6.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:add", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:cancel", 6.0);
        graph.on_after_packet();

        // 5. Update outside band (99.0 is 100 bps away > 20 bps) => 0.0 OFI.
        feed.apply_book_update(&book_upd(Side::Buy, 99.0, 200.0, 6));
        send_book_delta(&mut graph, &feed, Side::Buy, 99.0, 200.0, 6);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:base", 0.0);
        graph.on_after_packet();
    }

    #[test]
    fn bbo_mode_step_up_and_down_signs() {
        let mut graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:bbo",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:bbo_add",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("add")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:bbo_cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("cancel")),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        let mut feed = seeded_feed(
            &graph,
            &[(100.0, 10.0), (99.0, 25.0)],
            &[(102.0, 12.0), (103.0, 30.0)],
        );
        send_snapshot(&mut graph, &feed, 1);

        // Bid steps UP to 101.0 (qty 7) => +7 (add).
        feed.apply_book_update(&book_upd(Side::Buy, 101.0, 7.0, 2));
        send_book_delta(&mut graph, &feed, Side::Buy, 101.0, 7.0, 2);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo", 7.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_add", 7.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_cancel", 0.0);
        graph.on_after_packet();

        // Bid steps DOWN from 101.0 (qty 7) to 100.0 (qty 10) => -7 (cancel of old BBO).
        feed.apply_book_update(&book_upd(Side::Buy, 101.0, 0.0, 3));
        send_book_delta(&mut graph, &feed, Side::Buy, 101.0, 0.0, 3);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo", -7.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_add", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_cancel", -7.0);
        graph.on_after_packet();

        // Ask steps DOWN (undercut) to 101.5 (qty 9) => -9 (add).
        feed.apply_book_update(&book_upd(Side::Sell, 101.5, 9.0, 4));
        send_book_delta(&mut graph, &feed, Side::Sell, 101.5, 9.0, 4);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo", -9.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_add", -9.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_cancel", 0.0);
        graph.on_after_packet();

        // Ask steps UP from 101.5 (qty 9) to 102.0 (qty 12) => +9 (cancel of old BBO).
        feed.apply_book_update(&book_upd(Side::Sell, 101.5, 0.0, 5));
        send_book_delta(&mut graph, &feed, Side::Sell, 101.5, 0.0, 5);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo", 9.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_add", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:bbo_cancel", 9.0);
        graph.on_after_packet();
    }

    #[test]
    fn excludes_trade_induced_removals_on_both_leading_and_non_leading_venues() {
        let mut graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:passive",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(20.0)),
                        ("unit", json!("base")),
                        ("passive_only", json!(true)),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:total",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(20.0)),
                        ("unit", json!("base")),
                        ("passive_only", json!(false)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        let mut feed = seeded_feed(&graph, &[(99.9, 20.0)], &[(100.1, 20.0)]);
        send_snapshot(&mut graph, &feed, 1);

        // Case 1: Order-by-order / non-leading-trade venue (book removal + trade in same packet).
        // Buy trade of size 6 @ 100.1 reduces ask from 20 -> 14.
        feed.apply_book_update(&book_upd(Side::Sell, 100.1, 14.0, 2));
        send_book_delta(&mut graph, &feed, Side::Sell, 100.1, 14.0, 2);
        graph.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(2, Side::Buy, 100.1, 6.0),
        ));
        assert_signal_number_close(&graph, "PassiveOFIImpulse:passive", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:total", 6.0);
        graph.on_after_packet();

        // Case 2: Leading-trade venue (Engine applies `apply_trade_impact` before `on_trade_update`,
        // then emits synthetic book callback, then later the venue sends the matching level update).
        let trade = TradeUpdate::new(3, Side::Sell, 99.9, 5.0);
        assert!(feed.apply_trade_impact(&trade));
        graph.on_trade_update(&FeedTradeUpdate::new(&feed, trade));
        graph.on_book_update(&FeedBookUpdate::synthetic(&feed, 3));
        assert_signal_number_close(&graph, "PassiveOFIImpulse:passive", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:total", -5.0);
        graph.on_after_packet();

        // Later venue book update arrives with the exact reduced bid qty (15.0) + a passive ask add (+4.0).
        let mut batch = MultiLevelBookUpdate::new(
            4,
            vec![
                book_upd(Side::Buy, 99.9, 15.0, 4),
                book_upd(Side::Sell, 100.1, 18.0, 4),
            ],
        );
        feed.apply_multi_level_book_update(&mut batch);
        graph.on_multi_level_book_update(&FeedMultiLevelBookUpdate::new(&feed, batch));
        // Only the passive ask add (+4 => -4 OFI) should be emitted.
        assert_signal_number_close(&graph, "PassiveOFIImpulse:passive", -4.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:total", -4.0);
        graph.on_after_packet();
    }

    #[test]
    fn snapshot_invalidation_and_recovery_emit_no_spurious_spike() {
        let mut graph = SignalGraph::from_configs(
            &[signal_config(
                "PassiveOFIImpulse:net",
                "PassiveOFIImpulse",
                vec![
                    ("instrument", json!("EX.A")),
                    ("band_bps", json!(20.0)),
                    ("unit", json!("base")),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        let net_id = SignalId::from("PassiveOFIImpulse:net");

        // Starts invalid before feed is seeded.
        assert!(!graph.signal_snapshot(&net_id).unwrap().is_valid);

        let mut feed = seeded_feed(&graph, &[(99.9, 10.0)], &[(100.1, 10.0)]);
        send_snapshot(&mut graph, &feed, 1);
        assert!(graph.signal_snapshot(&net_id).unwrap().is_valid);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:net", 0.0);

        // Reseed snapshot with completely different quantities must emit 0.0, not a spike.
        let resync_feed = seeded_feed(&graph, &[(99.9, 500.0)], &[(100.1, 2.0)]);
        graph.on_multi_level_book_update(&FeedMultiLevelBookUpdate::snapshot(&resync_feed, 2));
        assert_signal_number_close(&graph, "PassiveOFIImpulse:net", 0.0);
        graph.on_after_packet();

        // Crossed / empty book invalidates signal and clears reference state.
        let empty_feed = seeded_feed(&graph, &[], &[(100.1, 2.0)]);
        send_book_delta(&mut graph, &empty_feed, Side::Buy, 99.9, 0.0, 3);
        assert!(!graph.signal_snapshot(&net_id).unwrap().is_valid);
        graph.on_after_packet();
        assert!(!graph.signal_snapshot(&net_id).unwrap().is_valid);

        // Recovery via non-snapshot update re-seeds cleanly at 0.0 without spiking.
        feed = seeded_feed(&graph, &[(99.9, 100.0)], &[(100.1, 100.0)]);
        send_book_delta(&mut graph, &feed, Side::Buy, 99.9, 100.0, 4);
        assert!(graph.signal_snapshot(&net_id).unwrap().is_valid);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:net", 0.0);
    }

    #[test]
    fn decay_bps_weights_levels_by_distance_from_midpoint() {
        let mut graph = SignalGraph::from_configs(
            &[signal_config(
                "PassiveOFIImpulse:decayed",
                "PassiveOFIImpulse",
                vec![
                    ("instrument", json!("EX.A")),
                    ("band_bps", json!(20.0)),
                    ("decay_bps", json!(10.0)),
                    ("unit", json!("base")),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        // Mid = 100.0; level at 99.9 is 10 bps away => exp(-10/10) = exp(-1).
        let mut feed = seeded_feed(&graph, &[(99.9, 10.0)], &[(100.1, 10.0)]);
        send_snapshot(&mut graph, &feed, 1);

        feed.apply_book_update(&book_upd(Side::Buy, 99.9, 20.0, 2));
        send_book_delta(&mut graph, &feed, Side::Buy, 99.9, 20.0, 2);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:decayed", 10.0 * libm::exp(-1.0));
    }

    #[test]
    fn bbo_queue_reprice_and_power_compression() {
        let mut graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:qadd",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("queue_add")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:qcan",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("queue_cancel")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:radd",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("reprice_add")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:rcan",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("reprice_cancel")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:sqrt",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("net")),
                        ("power", json!(0.5)),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:sign",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("net")),
                        ("power", json!(0.0)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        let mut feed = seeded_feed(&graph, &[(100.0, 10.0)], &[(101.0, 10.0)]);
        send_snapshot(&mut graph, &feed, 1);

        // Same-price bid add (+9) => queue_add=+9, reprice_add=0, sqrt=+3, sign=+1.
        feed.apply_book_update(&book_upd(Side::Buy, 100.0, 19.0, 2));
        send_book_delta(&mut graph, &feed, Side::Buy, 100.0, 19.0, 2);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:qadd", 9.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:radd", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:sqrt", 3.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:sign", 1.0);
        graph.on_after_packet();

        // New best bid at 100.5 (qty=16) => reprice_add=+16, queue_add=0, sqrt=+4, sign=+1.
        feed.apply_book_update(&book_upd(Side::Buy, 100.5, 16.0, 3));
        send_book_delta(&mut graph, &feed, Side::Buy, 100.5, 16.0, 3);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:qadd", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:radd", 16.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:sqrt", 4.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:sign", 1.0);
        graph.on_after_packet();

        // Full wipe of best bid at 100.5 => reprice_cancel=-16, queue_cancel=0, sqrt=-4, sign=-1.
        feed.apply_book_update(&book_upd(Side::Buy, 100.5, 0.0, 4));
        send_book_delta(&mut graph, &feed, Side::Buy, 100.5, 0.0, 4);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:qcan", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:rcan", -16.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:sqrt", -4.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:sign", -1.0);
        graph.on_after_packet();
    }

    #[test]
    fn top_n_levels_uses_harmonic_weights_and_partitions_queue_vs_reprice() {
        let mut graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:l2_qadd",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("levels", json!(2)),
                        ("unit", json!("base")),
                        ("component", json!("queue_add")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:l2_radd",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("levels", json!(2)),
                        ("unit", json!("base")),
                        ("component", json!("reprice_add")),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:l2_rcan",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("levels", json!(2)),
                        ("unit", json!("base")),
                        ("component", json!("reprice_cancel")),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        // Top 2 bids: 100.0 (rank 0, w=1.0), 99.0 (rank 1, w=0.5). 98.0 is outside top 2.
        let mut feed = seeded_feed(
            &graph,
            &[(100.0, 10.0), (99.0, 20.0), (98.0, 30.0)],
            &[(101.0, 10.0), (102.0, 20.0)],
        );
        send_snapshot(&mut graph, &feed, 1);

        // Add +8 at rank-1 bid 99.0 => queue_add = 8 * (1 / 2) = +4.0.
        feed.apply_book_update(&book_upd(Side::Buy, 99.0, 28.0, 2));
        send_book_delta(&mut graph, &feed, Side::Buy, 99.0, 28.0, 2);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:l2_qadd", 4.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:l2_radd", 0.0);
        graph.on_after_packet();

        // Update outside top-2 cutoff (98.0) => 0.0 impulse.
        feed.apply_book_update(&book_upd(Side::Buy, 98.0, 50.0, 3));
        send_book_delta(&mut graph, &feed, Side::Buy, 98.0, 50.0, 3);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:l2_qadd", 0.0);
        graph.on_after_packet();

        // New inside bid at 100.5 (qty=6, rank 0, w=1.0) => reprice_add=+6.0, queue_add=0.0.
        feed.apply_book_update(&book_upd(Side::Buy, 100.5, 6.0, 4));
        send_book_delta(&mut graph, &feed, Side::Buy, 100.5, 6.0, 4);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:l2_radd", 6.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:l2_qadd", 0.0);
        graph.on_after_packet();

        // Full wipe of rank-0 bid 100.5 (qty 6 -> 0) => reprice_cancel=-6.0.
        feed.apply_book_update(&book_upd(Side::Buy, 100.5, 0.0, 5));
        send_book_delta(&mut graph, &feed, Side::Buy, 100.5, 0.0, 5);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:l2_rcan", -6.0);
        graph.on_after_packet();
    }

    #[test]
    fn rejects_invalid_parameters() {
        for (field, bad_val) in [
            ("band_bps", json!(-1.0)),
            ("decay_bps", json!(0.0)),
            ("decay_bps", json!(-5.0)),
            ("levels", json!(0)),
            ("levels", json!(1.5)),
            ("levels", json!(-2)),
            ("power", json!(-0.5)),
            ("unit", json!("usd")),
            ("component", json!("both")),
        ] {
            let mut params = vec![("instrument", Value::String("EX.A".to_owned()))];
            params.push((field, bad_val));
            let cfg = signal_config("PassiveOFIImpulse:bad", "PassiveOFIImpulse", params);
            assert!(
                PassiveOfiFactory::default().build(&cfg).is_err(),
                "expected error for invalid {field}"
            );
        }
    }

    #[test]
    fn trade_deduction_partitions_queue_and_reprice_cancel_without_phantom_impulses() {
        let mut graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("cancel")),
                        ("passive_only", json!(true)),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:queue_cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("queue_cancel")),
                        ("passive_only", json!(true)),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:reprice_cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(0.0)),
                        ("unit", json!("base")),
                        ("component", json!("reprice_cancel")),
                        ("passive_only", json!(true)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("graph should build");

        let mut feed = seeded_feed(
            &graph,
            &[(100.0, 1.0), (99.0, 2.0)],
            &[(101.0, 1.0), (102.0, 2.0)],
        );
        send_snapshot(&mut graph, &feed, 1);

        // 1. Leading-trade partial fill: Buy 0.4 @ 101.0 leaves 0.6 at 101.0.
        let partial = TradeUpdate::new(2, Side::Buy, 101.0, 0.4);
        assert!(feed.apply_trade_impact(&partial));
        graph.on_trade_update(&FeedTradeUpdate::new(&feed, partial));
        graph.on_book_update(&FeedBookUpdate::synthetic(&feed, 2));
        assert_signal_number_close(&graph, "PassiveOFIImpulse:cancel", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:reprice_cancel", 0.0);
        graph.on_after_packet();

        // 2. Leading-trade full wipe: Buy 0.6 @ 101.0 wipes best ask to 102.0.
        let wipe = TradeUpdate::new(3, Side::Buy, 101.0, 0.6);
        assert!(feed.apply_trade_impact(&wipe));
        graph.on_trade_update(&FeedTradeUpdate::new(&feed, wipe));
        graph.on_book_update(&FeedBookUpdate::synthetic(&feed, 3));
        assert_signal_number_close(&graph, "PassiveOFIImpulse:cancel", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:reprice_cancel", 0.0);
        graph.on_after_packet();

        // 3. Non-leading-trade venue: book wipe followed by matching trade in same packet.
        feed.apply_book_update(&book_upd(Side::Buy, 100.0, 0.0, 4));
        send_book_delta(&mut graph, &feed, Side::Buy, 100.0, 0.0, 4);
        graph.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(4, Side::Sell, 100.0, 1.0),
        ));
        assert_signal_number_close(&graph, "PassiveOFIImpulse:cancel", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:reprice_cancel", 0.0);
        graph.on_after_packet();

        // 4. Non-leading-trade venue: trade arrives before matching book update.
        // Resting ask at 102.0 is 2.0; Buy 2.0 @ 102.0 matches a full wipe.
        graph.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(5, Side::Buy, 102.0, 2.0),
        ));
        let cancel = graph
            .signal_snapshot(&SignalId::from("PassiveOFIImpulse:cancel"))
            .unwrap()
            .value
            .as_f64()
            .unwrap();
        let qc = graph
            .signal_snapshot(&SignalId::from("PassiveOFIImpulse:queue_cancel"))
            .unwrap()
            .value
            .as_f64()
            .unwrap();
        let rc = graph
            .signal_snapshot(&SignalId::from("PassiveOFIImpulse:reprice_cancel"))
            .unwrap()
            .value
            .as_f64()
            .unwrap();
        assert!(
            ((qc + rc) - cancel).abs() <= 1e-9,
            "queue_cancel ({qc}) + reprice_cancel ({rc}) must equal cancel ({cancel})"
        );
        assert_signal_number_close(&graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&graph, "PassiveOFIImpulse:reprice_cancel", -2.0);
        graph.on_after_packet();

        // 5. Leading-trade crossing stale level in band mode: Sell 2 @ 99.0 clears
        // stale bid 100.0 (qty 5) and consumes 2 of 99.0 (qty 10 -> 8).
        // The stale-level wipe stays in reprice_cancel (-5) while queue_cancel is 0.
        let mut band_graph = SignalGraph::from_configs(
            &[
                signal_config(
                    "PassiveOFIImpulse:cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(200.0)),
                        ("unit", json!("base")),
                        ("component", json!("cancel")),
                        ("passive_only", json!(true)),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:queue_cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(200.0)),
                        ("unit", json!("base")),
                        ("component", json!("queue_cancel")),
                        ("passive_only", json!(true)),
                    ],
                ),
                signal_config(
                    "PassiveOFIImpulse:reprice_cancel",
                    "PassiveOFIImpulse",
                    vec![
                        ("instrument", json!("EX.A")),
                        ("band_bps", json!(200.0)),
                        ("unit", json!("base")),
                        ("component", json!("reprice_cancel")),
                        ("passive_only", json!(true)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .expect("band graph should build");
        let mut band_feed =
            seeded_feed(&band_graph, &[(100.0, 5.0), (99.0, 10.0)], &[(101.0, 10.0)]);
        send_snapshot(&mut band_graph, &band_feed, 1);
        let crossing = TradeUpdate::new(2, Side::Sell, 99.0, 2.0);
        assert!(band_feed.apply_trade_impact(&crossing));
        band_graph.on_trade_update(&FeedTradeUpdate::new(&band_feed, crossing));
        band_graph.on_book_update(&FeedBookUpdate::synthetic(&band_feed, 2));
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:cancel", -5.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:reprice_cancel", -5.0);

        // 6. Second trade in the SAME packet after a crossing trade must not
        // consume passive_synth_r as an available reprice cancel.
        // Resting bid at 99.0 is now 8.0; unmatched Sell 3 @ 99.0 is a partial fill.
        band_graph.on_trade_update(&FeedTradeUpdate::new(
            &band_feed,
            TradeUpdate::new(2, Side::Sell, 99.0, 3.0),
        ));
        // Book update arrives reducing 99.0 from 8.0 -> 5.0 (queue_cancel = -3.0).
        band_feed.apply_book_update(&book_upd(Side::Buy, 99.0, 5.0, 2));
        send_book_delta(&mut band_graph, &band_feed, Side::Buy, 99.0, 5.0, 2);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:cancel", -5.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:reprice_cancel", -5.0);
        band_graph.on_after_packet();

        // 7. Two opposite-side trades before book updates in one packet must not
        // cross-contaminate via signed debt.
        let mut mixed_feed = seeded_feed(
            &band_graph,
            &[(100.0, 5.0), (99.0, 10.0)],
            &[(101.0, 2.0), (102.0, 10.0)],
        );
        send_snapshot(&mut band_graph, &mixed_feed, 3);
        band_graph.on_trade_update(&FeedTradeUpdate::new(
            &mixed_feed,
            TradeUpdate::new(4, Side::Sell, 100.0, 2.0),
        ));
        band_graph.on_trade_update(&FeedTradeUpdate::new(
            &mixed_feed,
            TradeUpdate::new(4, Side::Buy, 101.0, 2.0),
        ));
        // Matching book updates arrive: bid 100.0 partial (5 -> 3), ask 101.0 wiped (2 -> 0).
        mixed_feed.apply_book_update(&book_upd(Side::Buy, 100.0, 3.0, 4));
        send_book_delta(&mut band_graph, &mixed_feed, Side::Buy, 100.0, 3.0, 4);
        mixed_feed.apply_book_update(&book_upd(Side::Sell, 101.0, 0.0, 4));
        send_book_delta(&mut band_graph, &mixed_feed, Side::Sell, 101.0, 0.0, 4);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:cancel", 0.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:reprice_cancel", 0.0);
        band_graph.on_after_packet();

        // 8. Simultaneous opposite-side cancels in one packet (passive ask wipe +5,
        // trade-induced bid wipe -3) followed by Sell 3 trade: per-side buckets keep
        // the bid wipe visible even when net reprice_cancel is +2.
        let mut sim_feed = seeded_feed(
            &band_graph,
            &[(100.0, 3.0), (99.0, 10.0)],
            &[(101.0, 5.0), (102.0, 10.0)],
        );
        send_snapshot(&mut band_graph, &sim_feed, 5);
        sim_feed.apply_book_update(&book_upd(Side::Sell, 101.0, 0.0, 6));
        send_book_delta(&mut band_graph, &sim_feed, Side::Sell, 101.0, 0.0, 6);
        sim_feed.apply_book_update(&book_upd(Side::Buy, 100.0, 0.0, 6));
        send_book_delta(&mut band_graph, &sim_feed, Side::Buy, 100.0, 0.0, 6);
        band_graph.on_trade_update(&FeedTradeUpdate::new(
            &sim_feed,
            TradeUpdate::new(6, Side::Sell, 100.0, 3.0),
        ));
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:cancel", 5.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:reprice_cancel", 5.0);
        band_graph.on_after_packet();

        // 9. Non-finite trade size must be ignored consistently across all cancel components.
        band_graph.on_trade_update(&FeedTradeUpdate::new(
            &sim_feed,
            TradeUpdate::new(7, Side::Buy, 102.0, f64::NAN),
        ));
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:cancel", 0.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:queue_cancel", 0.0);
        assert_signal_number_close(&band_graph, "PassiveOFIImpulse:reprice_cancel", 0.0);
    }

    fn attribution_graph(unit: &str, power: f64, levels: Option<usize>) -> SignalGraph {
        let configs = ["cancel", "queue_cancel", "reprice_cancel", "net"].map(|component| {
            let mut params = vec![
                ("instrument", json!("EX.A")),
                ("component", json!(component)),
                ("unit", json!(unit)),
                ("power", json!(power)),
                ("band_bps", json!(300.0)),
            ];
            if let Some(n) = levels {
                params.push(("levels", json!(n)));
            }
            signal_config(component, "PassiveOFIImpulse", params)
        });
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }

    fn ask(graph: &mut SignalGraph, feed: &mut Feed, price: f64, qty: f64) {
        feed.apply_book_update(&book_upd(Side::Sell, price, qty, 2));
        send_book_delta(graph, feed, Side::Sell, price, qty, 2);
    }

    fn buy(graph: &mut SignalGraph, feed: &Feed, price: f64, qty: f64) {
        graph.on_trade_update(&FeedTradeUpdate::new(
            feed,
            TradeUpdate::new(2, Side::Buy, price, qty),
        ));
    }

    fn assert_cancels(graph: &SignalGraph, cancel: f64, queue: f64, reprice: f64) {
        assert_signal_number_close(graph, "cancel", cancel);
        assert_signal_number_close(graph, "queue_cancel", queue);
        assert_signal_number_close(graph, "reprice_cancel", reprice);
    }

    #[test]
    fn mixed_prices_keep_the_unrelated_wipe_in_reprice_cancel() {
        // The second batch in the Databento MBO live/replay test. Fill records
        // do not mutate the book. The corresponding Cancel carries the reduction.
        for trade_first in [true, false] {
            let mut graph = attribution_graph("base", 1.0, None);
            let mut feed = seeded_feed(&graph, &[(500., 100.)], &[(500.02, 200.), (500.05, 10.)]);
            send_snapshot(&mut graph, &feed, 1);
            ask(&mut graph, &mut feed, 500.05, 0.);
            if trade_first {
                buy(&mut graph, &feed, 500.02, 50.);
            }
            ask(&mut graph, &mut feed, 500.02, 150.);
            if !trade_first {
                buy(&mut graph, &feed, 500.02, 50.);
            }
            assert_cancels(&graph, 10., 0., 10.);
            assert_signal_number_close(&graph, "net", 10.);
        }
    }

    #[test]
    fn split_trades_match_one_wipe_before_compression() {
        for power in [1., 0.5, 0.] {
            for trade_first in [true, false] {
                let mut graph = attribution_graph("base", power, None);
                let mut feed = seeded_feed(&graph, &[(100., 5.)], &[(101., 5.), (102., 2.)]);
                send_snapshot(&mut graph, &feed, 1);
                if !trade_first {
                    ask(&mut graph, &mut feed, 101., 0.);
                }
                buy(&mut graph, &feed, 101., 2.);
                if !trade_first {
                    let expected = libm::pow(3.0, power);
                    assert_cancels(&graph, expected, 0., expected);
                }
                buy(&mut graph, &feed, 101., 3.);
                if trade_first {
                    ask(&mut graph, &mut feed, 101., 0.);
                }
                assert_cancels(&graph, 0., 0., 0.);
                assert_signal_number_close(&graph, "net", 0.);
            }
        }
    }

    #[test]
    fn matched_trade_uses_original_rank_and_depth_in_both_orders() {
        for trade_first in [true, false] {
            // The book has fewer than three levels on both sides.
            let mut graph = attribution_graph("normalized", 0.5, Some(3));
            let mut feed = seeded_feed(&graph, &[(100., 5.)], &[(101., 5.), (102., 4.)]);
            send_snapshot(&mut graph, &feed, 1);
            if trade_first {
                buy(&mut graph, &feed, 102., 1.);
            }
            ask(&mut graph, &mut feed, 102., 2.);
            if !trade_first {
                buy(&mut graph, &feed, 102., 1.);
            }
            // One lot remains passive at rank 1, with pre-update depth 500 + 505 + 204.
            let expected = (51_f64 / 1209.).sqrt();
            assert_cancels(&graph, expected, expected, 0.);
            assert_signal_number_close(&graph, "net", expected);
        }
    }

    #[test]
    fn unmatched_trades_do_not_carry_over_to_another_packet() {
        let mut graph = attribution_graph("base", 1., None);
        let mut feed = seeded_feed(&graph, &[(100., 5.)], &[(101., 5.), (102., 2.)]);
        send_snapshot(&mut graph, &feed, 1);
        buy(&mut graph, &feed, 101., 2.);
        assert_cancels(&graph, -2., -2., 0.);
        graph.on_after_packet();
        ask(&mut graph, &mut feed, 101., 3.);
        assert_cancels(&graph, 2., 2., 0.);
    }

    #[test]
    fn trade_order_prefers_its_own_wipe_over_an_earlier_same_price_reduction() {
        let mut graph = attribution_graph("base", 1., None);
        let mut feed = seeded_feed(&graph, &[(100., 5.)], &[(101., 7.), (102., 2.)]);
        send_snapshot(&mut graph, &feed, 1);
        ask(&mut graph, &mut feed, 101., 5.);
        for (qty, size) in [(3., 2.), (0., 3.)] {
            let update = book_upd(Side::Sell, 101., qty, 2);
            feed.apply_book_update(&update);
            let mut event = FeedBookUpdate::new(&feed, update);
            event.is_trade_order = true;
            graph.on_book_update(&event);
            buy(&mut graph, &feed, 101., size);
            assert_cancels(&graph, 2., 2., 0.);
        }
    }

    #[test]
    fn partial_fill_leaves_the_unmatched_part_of_a_wipe_passive() {
        let mut graph = attribution_graph("base", 0.5, None);
        let mut feed = seeded_feed(&graph, &[(100., 5.)], &[(101., 5.), (102., 2.)]);
        send_snapshot(&mut graph, &feed, 1);
        buy(&mut graph, &feed, 101., 1.);
        ask(&mut graph, &mut feed, 101., 0.);
        assert_cancels(&graph, 2., 0., 2.);
    }

    #[test]
    fn decimal_fill_does_not_leave_a_rounding_event() {
        for trade_first in [true, false] {
            let mut graph = attribution_graph("base", 0., None);
            let mut feed = seeded_feed(&graph, &[(100., 5.)], &[(101., 10000.)]);
            send_snapshot(&mut graph, &feed, 1);
            if trade_first {
                buy(&mut graph, &feed, 101., 0.1);
            }
            ask(&mut graph, &mut feed, 101., 9999.9);
            if !trade_first {
                buy(&mut graph, &feed, 101., 0.1);
            }
            assert_cancels(&graph, 0., 0., 0.);
        }
    }
}
