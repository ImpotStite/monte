//! Uniform top-N book additions and cancellations. All views of the same
//! window share one book, one packet matcher and the three unit totals.
use super::passive_flow::{
    Execution, Level, PendingLevels, Unit, consume_quantity, valid_book_bbo, visit_levels,
};
use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalFactory, SignalUpdate,
    SignalValue, optional_bool_param, optional_usize_param, required_id, required_string_param,
};
use monte_config::SignalConfig;
use monte_core::{InstrumentId, Side, SignalId};
use monte_feed::{
    BookUpdate, Feed, FeedBookUpdate, FeedMultiLevelBookUpdate, FeedTradeUpdate,
    MIN_RETAINED_LEVELS,
};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

/// The feed's depth cap can drop any level past this many on a side, which
/// would look like a cancellation. A window no deeper never sees that.
const MAX_LEVELS: usize = MIN_RETAINED_LEVELS;

#[derive(Clone, Copy)]
enum Metric {
    GrossAdd,
    GrossCancel,
    NetLiquidity,
    BidAdd,
    AskAdd,
    BidCancel,
    AskCancel,
}

#[derive(Default, Clone, Copy)]
struct Amount {
    base: f64,
    notional: f64,
    normalized: f64,
}

impl Amount {
    fn accumulate(&mut self, price: f64, qty: f64, depth: f64) {
        self.base += qty;
        self.notional += price * qty;
        if depth > 0. {
            self.normalized += price * qty / depth;
        }
    }

    fn value(self, unit: Unit) -> f64 {
        // A later trade can reverse the entire original contribution.
        match unit {
            Unit::Base => self.base,
            Unit::Notional => self.notional,
            Unit::Normalized => self.normalized,
        }
        .max(0.)
    }
}

#[derive(Default)]
struct Flow {
    add: Amount,
    cancel: Amount,
}

#[derive(Default)]
struct Activity {
    bid: Flow,
    ask: Flow,
}

impl Activity {
    fn side(&mut self, side: Side) -> &mut Flow {
        match side {
            Side::Buy => &mut self.bid,
            Side::Sell => &mut self.ask,
        }
    }

    fn select(&self, metric: Metric, unit: Unit) -> f64 {
        let add = || self.bid.add.value(unit) + self.ask.add.value(unit);
        let cancel = || self.bid.cancel.value(unit) + self.ask.cancel.value(unit);
        match metric {
            Metric::GrossAdd => add(),
            Metric::GrossCancel => cancel(),
            Metric::NetLiquidity => add() - cancel(),
            Metric::BidAdd => self.bid.add.value(unit),
            Metric::AskAdd => self.ask.add.value(unit),
            Metric::BidCancel => self.bid.cancel.value(unit),
            Metric::AskCancel => self.ask.cancel.value(unit),
        }
    }
}

#[derive(Default)]
struct Packet {
    activity: Activity,
    // An early execution has no published contribution. A later execution
    // needs the original book depth to reverse exactly the matched quantity.
    trades: PendingLevels<()>,
    removals: PendingLevels<f64>,
    linked: Option<Linked>,
}

struct Linked {
    level: Level,
    before: f64,
    removed: f64,
    depth: f64,
}

impl Packet {
    fn clear(&mut self) {
        self.activity = Activity::default();
        self.trades.clear();
        self.removals.clear();
        self.linked = None;
    }

    fn change(
        &mut self,
        side: Side,
        price: f64,
        before: f64,
        after: f64,
        depth: f64,
        passive: bool,
    ) {
        if after > before {
            self.activity
                .side(side)
                .add
                .accumulate(price, after - before, depth);
            return;
        }
        let mut qty = before - after;
        let level = Level::new(side, price);
        if let Some(pair) = &mut self.linked
            && pair.level == level
        {
            // The next callback supplies the execution size. Keep the removal
            // private until then so even intra-packet consumers see no false pull.
            pair.before = before;
            pair.removed = qty;
            pair.depth = depth;
            return;
        }
        if passive {
            self.trades.consume(level, &mut qty, before, |_, _, _| {});
            if qty > 0. {
                self.removals.push(level, false, before, qty, depth);
            }
        }
        self.activity
            .side(side)
            .cancel
            .accumulate(price, qty, depth);
    }

    fn trade(&mut self, event: &FeedTradeUpdate, execution: Execution) {
        let trade = &event.update;
        let price = trade.price;
        let level = execution.level;
        let side = match trade.side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let mut qty = execution.remaining;
        if let Some(mut pair) = self.linked.take() {
            if pair.level == level && pair.removed > 0. {
                consume_quantity(&mut pair.removed, &mut qty, pair.before);
                if pair.removed > 0. {
                    self.activity
                        .side(side)
                        .cancel
                        .accumulate(price, pair.removed, pair.depth);
                    self.removals
                        .push(level, true, pair.before, pair.removed, pair.depth);
                }
            }
            return;
        }
        if !qty.is_finite() || qty <= 0. || !price.is_finite() || price <= 0. {
            return;
        }
        let cancel = &mut self.activity.side(side).cancel;
        self.removals
            .consume(level, &mut qty, 0., |depth, original, remaining| {
                cancel.accumulate(price, remaining - original, *depth);
            });
        if qty > 0. {
            self.trades.push(level, false, qty, qty, ());
        }
    }
}

#[derive(Default)]
struct Window {
    previous: Vec<(f64, f64)>,
    current: Vec<(f64, f64)>,
    depth: f64,
}

impl Window {
    fn load(&mut self, levels: impl Iterator<Item = (f64, f64)>, n: usize) {
        self.current.clear();
        self.depth = 0.;
        self.current.extend(levels.take(n).inspect(|(p, q)| {
            self.depth += p * q;
        }));
    }

    fn advance<const BID: bool>(
        &mut self,
        n: usize,
        sync: bool,
        explicit: &[BookUpdate],
        mut change: impl FnMut(Side, f64, f64, f64),
    ) {
        if !sync {
            let side = if BID { Side::Buy } else { Side::Sell };
            // Ignore levels exposed or displaced solely by the moving boundary.
            let outside = |levels: &[(f64, f64)], price: f64| {
                levels.len() == n
                    && if BID {
                        price < levels[n - 1].0
                    } else {
                        price > levels[n - 1].0
                    }
            };
            visit_levels::<BID>(
                &self.previous,
                self.current.iter().copied(),
                |p, mut before, mut after| {
                    // A missing price outside a full window may still be resting.
                    // Only explicit changes count, from a batch or an order
                    // move. Repeated prices in one batch contribute once, from
                    // their first quantity to their last.
                    let matches = |u: &&BookUpdate| u.side == side && u.price == p;
                    if before == 0. && outside(&self.previous, p) {
                        let Some(first) = explicit.iter().find(matches) else {
                            return;
                        };
                        before = first.qty_before;
                    } else if after == 0. && outside(&self.current, p) {
                        let Some(last) = explicit.iter().rfind(matches) else {
                            return;
                        };
                        after = last.qty_after.max(0.);
                    }
                    if before != after {
                        change(side, p, before, after);
                    }
                },
            );
        }
        std::mem::swap(&mut self.previous, &mut self.current);
    }
}

#[derive(Default)]
struct Book {
    last: Option<u64>,
    seeded: bool,
    levels: usize,
    passive: bool,
    bid: Window,
    ask: Window,
    packet: Packet,
}

impl Book {
    fn update(
        &mut self,
        feed: &Feed,
        touched: Option<(Side, f64)>,
        explicit: &[BookUpdate],
        snapshot: bool,
        mut execution: Option<&mut Execution>,
    ) {
        if snapshot {
            self.packet.clear();
        }
        let sync = snapshot || !self.seeded;
        let n = self.levels;
        if !sync && let Some((side, price)) = touched {
            let old = match side {
                Side::Buy => &self.bid.previous,
                Side::Sell => &self.ask.previous,
            };
            if old.len() == n
                && match side {
                    Side::Buy => price < old[n - 1].0,
                    Side::Sell => price > old[n - 1].0,
                }
            {
                return;
            }
        }
        let Some((_, bbo)) = valid_book_bbo(feed)
            .filter(|(_, bbo)| bbo.ask_price.is_finite() && bbo.bid_qty > 0. && bbo.ask_qty > 0.)
        else {
            self.seeded = false;
            self.packet.clear();
            return;
        };
        // Trade impact only removes a prefix and reduces the printed level.
        // An unchanged touch therefore means the entire side is unchanged.
        let (bids, asks) = if execution.is_some() {
            (
                self.bid.previous.first() != Some(&(bbo.bid_price, bbo.bid_qty)),
                self.ask.previous.first() != Some(&(bbo.ask_price, bbo.ask_qty)),
            )
        } else {
            (
                sync || !matches!(touched, Some((Side::Sell, _))),
                sync || !matches!(touched, Some((Side::Buy, _))),
            )
        };
        if !bids && !asks {
            return;
        }
        let previous = self.bid.depth + self.ask.depth;
        if bids {
            self.bid.load(
                feed.buy_book()
                    .levels()
                    .iter()
                    .map(|l| (l.price, l.quantity())),
                n,
            );
        }
        if asks {
            self.ask.load(
                feed.sell_book()
                    .levels()
                    .iter()
                    .map(|l| (l.price, l.quantity())),
                n,
            );
        }
        let depth = previous.max(self.bid.depth + self.ask.depth);
        let mut change = |side, price, before, after| {
            if let Some(print) = execution.as_deref_mut() {
                if before > after {
                    let residual = print.residual(Level::new(side, price), before, before - after);
                    self.packet
                        .activity
                        .side(side)
                        .cancel
                        .accumulate(price, residual, depth);
                }
            } else {
                self.packet
                    .change(side, price, before, after, depth, self.passive);
            }
        };
        if bids {
            self.bid.advance::<true>(n, sync, explicit, &mut change);
        }
        if asks {
            self.ask.advance::<false>(n, sync, explicit, change);
        }
        self.seeded = true;
    }
}

#[derive(Default)]
pub(crate) struct BookActivityFactory {
    books: BTreeMap<(InstrumentId, usize, bool), Rc<RefCell<Book>>>,
}

impl SignalFactory for BookActivityFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        let id = required_id(config)?;
        let instrument = required_string_param(config, "instrument")?;
        let levels = optional_usize_param(config, "levels", 3)?;
        let passive = optional_bool_param(config, "passive_only", true)?;
        let invalid = |field: &str, message: &str| BuildError::InvalidField {
            signal: Some(id.clone()),
            field: field.to_owned(),
            message: message.to_owned(),
        };
        if instrument.trim().is_empty() {
            return Err(invalid("instrument", "must be a non-empty string"));
        }
        let instrument = InstrumentId::from(instrument.trim());
        if !(1..=MAX_LEVELS).contains(&levels) {
            return Err(invalid(
                "levels",
                &format!("must be between 1 and {MAX_LEVELS}"),
            ));
        }
        let metric = match config
            .params
            .get("metric")
            .map_or(Some("gross_cancel"), |v| v.as_str())
        {
            Some("gross_cancel") => Metric::GrossCancel,
            Some("gross_add") => Metric::GrossAdd,
            Some("net_liquidity") => Metric::NetLiquidity,
            Some("bid_add") => Metric::BidAdd,
            Some("ask_add") => Metric::AskAdd,
            Some("bid_cancel") => Metric::BidCancel,
            Some("ask_cancel") => Metric::AskCancel,
            _ => return Err(invalid("metric", "unknown book activity metric")),
        };
        let unit = Unit::parse(config, Unit::Normalized)?;
        let shared = self
            .books
            .entry((instrument.clone(), levels, passive))
            .or_insert_with(|| {
                Rc::new(RefCell::new(Book {
                    levels,
                    passive,
                    packet: Packet {
                        trades: PendingLevels::with_capacity(if passive { 64 } else { 0 }),
                        ..Packet::default()
                    },
                    ..Book::default()
                }))
            });
        Ok(Box::new(Output {
            id,
            instruments: [instrument],
            passive,
            advanced: false,
            book: Rc::clone(shared),
            metric,
            unit,
            value: SignalValue::Number(0.),
            valid: false,
        }))
    }
}

struct Output {
    id: SignalId,
    instruments: [InstrumentId; 1],
    passive: bool,
    advanced: bool,
    book: Rc<RefCell<Book>>,
    metric: Metric,
    unit: Unit,
    value: SignalValue,
    valid: bool,
}

impl Output {
    fn apply(&mut self, ctx: &SignalContext, advance: impl FnOnce(&mut Book)) -> SignalUpdate {
        let mut book = self.book.borrow_mut();
        self.advanced = book.last != Some(ctx.feed_event_id());
        if self.advanced {
            advance(&mut book);
            book.last = Some(ctx.feed_event_id());
        }
        let value = book
            .seeded
            .then(|| book.packet.activity.select(self.metric, self.unit));
        drop(book);
        self.set_number_and_validity(value)
    }
}

impl MutableSignalState for Output {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.valid
    }
}

impl Signal for Output {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.instruments
    }

    fn trade_update_subscriptions(&self) -> &[InstrumentId] {
        if self.passive { &self.instruments } else { &[] }
    }

    fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        self.apply(ctx, |b| {
            if event.is_synthetic && b.passive && b.seeded {
                // The trade callback already compared and advanced the windows.
                return;
            }
            let touched = event.update.as_ref().map(|u| (u.side, u.price));
            if b.passive && event.is_trade_order {
                b.packet.linked = touched.map(|(side, price)| Linked {
                    level: Level::new(side, price),
                    before: 0.,
                    removed: 0.,
                    depth: 0.,
                });
            }
            b.update(
                event.feed,
                touched.filter(|_| !event.changed_other_levels),
                event.order_move.as_ref().map_or(&[], |levels| levels),
                false,
                None,
            );
        })
    }

    fn on_multi_level_book_update(
        &mut self,
        ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.apply(ctx, |b| {
            b.update(event.feed, None, &event.updates, event.is_snapshot, None)
        })
    }

    fn on_trade_update(&mut self, ctx: &SignalContext, event: &FeedTradeUpdate) -> SignalUpdate {
        // An off-book trade took nothing from the visible book. Holding it
        // for a match would hide a real cancellation at its price.
        if !event.book_trade {
            return SignalUpdate::none();
        }
        self.apply(ctx, |b| {
            if b.seeded {
                let mut execution = Execution::new(&event.update);
                if b.packet.linked.is_none() {
                    b.update(event.feed, None, &[], false, Some(&mut execution));
                    // The window never held the printed price, but the feed
                    // did. That part of the print is already accounted for.
                    if execution.remaining == event.update.size {
                        let mut reduction = event.book_reduction;
                        consume_quantity(
                            &mut reduction,
                            &mut execution.remaining,
                            event.book_reduction,
                        );
                    }
                }
                if b.seeded {
                    b.packet.trade(event, execution);
                }
            }
        })
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    fn after_packet_only_when_updated(&self) -> bool {
        true
    }

    // A trade-only packet can leave matches without changing any output.
    // One subscriber schedules cleanup even when every projection is zero.
    fn needs_after_packet_cleanup(&self) -> bool {
        self.advanced
    }

    fn on_after_packet(&mut self, _: &SignalContext) -> SignalUpdate {
        let mut book = self.book.borrow_mut();
        if book.last.take().is_some() {
            book.packet.clear();
        }
        drop(book);
        if self.valid {
            self.set_number_and_validity(Some(0.))
        } else {
            SignalUpdate::none()
        }
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.valid
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::signal_config;
    use crate::{SignalGraph, SignalRegistry};
    use monte_feed::{FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
    use serde_json::json;

    const INST: &str = "EX.A";

    fn build(n: usize) -> (SignalGraph, Feed) {
        let configs = [
            ("cancel", "gross_cancel", "base", true),
            ("bid", "bid_cancel", "base", true),
            ("ask", "ask_cancel", "base", true),
            ("add", "gross_add", "base", true),
            ("net", "net_liquidity", "notional", true),
            ("normalized", "gross_cancel", "normalized", true),
            ("all", "gross_cancel", "base", false),
        ]
        .map(|(id, metric, unit, passive)| {
            signal_config(
                id,
                "BookActivityImpulse",
                vec![
                    ("instrument", json!(INST)),
                    ("levels", json!(n)),
                    ("metric", json!(metric)),
                    ("unit", json!(unit)),
                    ("passive_only", json!(passive)),
                ],
            )
        });
        let mut g = SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();
        let mut f = Feed::from_levels(
            INST,
            vec![
                FeedBookLevel::aggregate(100., 10.),
                FeedBookLevel::aggregate(99., 10.),
            ],
            vec![
                FeedBookLevel::aggregate(101., 10.),
                FeedBookLevel::aggregate(102., 10.),
            ],
        );
        g.apply_feed_subscriptions(&mut f);
        assert!(!g.is_valid(&SignalId::from("cancel")));
        g.set_now_ns(1);
        g.on_multi_level_book_update(&FeedMultiLevelBookUpdate::snapshot(&f, 1));
        assert_eq!(num(&g, "cancel"), 0.);
        g.on_after_packet();
        g.set_now_ns(2);
        (g, f)
    }

    fn num(g: &SignalGraph, id: &str) -> f64 {
        let id = SignalId::from(id);
        assert!(g.is_valid(&id));
        let Some(SignalValue::Number(x)) = g.signal_value(&id) else {
            panic!("expected number")
        };
        x
    }

    fn ask(g: &mut SignalGraph, f: &mut Feed, p: f64, q: f64) {
        let u = f.update_level_quantity(2, Side::Sell, p, q);
        g.on_book_update(&FeedBookUpdate::new(f, u));
    }

    fn buy(g: &mut SignalGraph, f: &Feed, q: f64) {
        g.on_trade_update(&FeedTradeUpdate::new(
            f,
            TradeUpdate::new(2, Side::Buy, 101., q),
        ));
    }

    #[test]
    fn two_sided_pull_uses_each_transitions_depth_and_resets() {
        let (mut g, mut f) = build(2);
        let u = f.update_level_quantity(2, Side::Buy, 100., 6.);
        g.on_book_update(&FeedBookUpdate::new(&f, u));
        ask(&mut g, &mut f, 101., 6.);
        g.on_before_end_of_packet();
        assert_eq!(num(&g, "bid"), 4.);
        assert_eq!(num(&g, "ask"), 4.);
        assert_eq!(num(&g, "cancel"), 8.);
        assert_eq!(num(&g, "net"), -804.);
        assert!((num(&g, "normalized") - 400. / 4020. - 404. / 3620.).abs() < 1e-12);
        g.on_after_packet();
        assert_eq!(num(&g, "cancel"), 0.);
        assert_eq!(num(&g, "net"), 0.);
    }

    #[test]
    fn split_fills_survive_other_prices_in_both_arrival_orders() {
        for trade_first in [false, true] {
            let (mut g, mut f) = build(2);
            if trade_first {
                buy(&mut g, &f, 2.);
                buy(&mut g, &f, 1.);
                assert_eq!(num(&g, "cancel"), 0.);
            } else {
                ask(&mut g, &mut f, 101., 5.);
                assert_eq!(num(&g, "cancel"), 5.);
            }
            ask(&mut g, &mut f, 102., 12.);
            if trade_first {
                ask(&mut g, &mut f, 101., 5.);
            } else {
                buy(&mut g, &f, 2.);
                buy(&mut g, &f, 1.);
            }
            assert_eq!(num(&g, "cancel"), 2.);
            assert_eq!(num(&g, "all"), 5.);
            assert_eq!(num(&g, "add"), 2.);
            assert_eq!(num(&g, "net"), 2.);
            let depth = if trade_first { 4224. } else { 4020. };
            assert!((num(&g, "normalized") - 202. / depth).abs() < 1e-12);
        }
    }

    #[test]
    fn trades_expire_even_when_no_metric_fired_and_snapshots_restart_the_packet() {
        let (mut g, mut f) = build(2);
        buy(&mut g, &f, 3.);
        g.on_after_packet();
        ask(&mut g, &mut f, 101., 7.);
        assert_eq!(num(&g, "cancel"), 3.);
        buy(&mut g, &f, 1.);
        assert_eq!(num(&g, "cancel"), 2.);
        g.on_multi_level_book_update(&FeedMultiLevelBookUpdate::snapshot(&f, 2));
        assert_eq!(num(&g, "cancel"), 0.);
        buy(&mut g, &f, 1.);
        ask(&mut g, &mut f, 101., 5.);
        assert_eq!(num(&g, "cancel"), 1.);
    }

    #[test]
    fn linked_wipe_matches_its_own_fill_and_keeps_only_the_tail() {
        let (mut g, mut f) = build(2);
        ask(&mut g, &mut f, 101., 8.);
        let u = f.update_level_quantity(2, Side::Sell, 101., 0.);
        let mut event = FeedBookUpdate::new(&f, u);
        event.is_trade_order = true;
        g.on_book_update(&event);
        assert_eq!(num(&g, "cancel"), 2.);
        buy(&mut g, &f, 7.);
        assert_eq!(num(&g, "cancel"), 3.);
        assert_eq!(num(&g, "all"), 10.);
        assert!((num(&g, "normalized") - 202. / 4020. - 101. / 3818.).abs() < 1e-12);
    }

    #[test]
    fn sweep_counts_only_unmatched_prices_even_when_print_is_outside_window() {
        for n in [1, 2] {
            let (mut g, mut f) = build(n);
            let t = TradeUpdate::new(2, Side::Buy, 102., 3.);
            assert!(f.apply_trade_impact(&t));
            g.on_trade_update(&FeedTradeUpdate::new(&f, t));
            assert_eq!(num(&g, "ask"), 10.);
            g.on_book_update(&FeedBookUpdate::synthetic(&f, 2));
            assert_eq!(num(&g, "ask"), 10.);
            assert_eq!(num(&g, "all"), if n == 1 { 10. } else { 13. });
            let depth = if n == 1 { 2010. } else { 4020. };
            assert!((num(&g, "normalized") - 1010. / depth).abs() < 1e-12);
            g.on_after_packet();
            ask(&mut g, &mut f, 102., 5.);
            assert_eq!(num(&g, "ask"), 2.);
        }
    }

    #[test]
    fn synthetic_impact_is_counted_once_and_loss_of_the_last_ask_invalidates() {
        let (mut g, mut f) = build(2);
        let t = TradeUpdate::new(2, Side::Buy, 101., 3.);
        assert!(f.apply_trade_impact(&t));
        g.on_trade_update(&FeedTradeUpdate::new(&f, t));
        g.on_book_update(&FeedBookUpdate::synthetic(&f, 2));
        assert_eq!(num(&g, "cancel"), 0.);
        assert_eq!(num(&g, "all"), 3.);
        ask(&mut g, &mut f, 101., 5.);
        assert_eq!(num(&g, "cancel"), 2.);
        ask(&mut g, &mut f, 102., 0.);
        let t = TradeUpdate::new(2, Side::Buy, 101., 5.);
        assert!(f.apply_trade_impact(&t));
        g.on_trade_update(&FeedTradeUpdate::new(&f, t));
        g.on_book_update(&FeedBookUpdate::synthetic(&f, 2));
        assert!(!g.is_valid(&SignalId::from("cancel")));
        assert!(!g.is_valid(&SignalId::from("add")));
        g.on_after_packet();
        assert!(!g.is_valid(&SignalId::from("cancel")));
        ask(&mut g, &mut f, 101., 5.);
        assert_eq!(num(&g, "cancel"), 0.);
        assert_eq!(num(&g, "add"), 0.);
    }

    fn batch(g: &mut SignalGraph, f: &mut Feed, changes: &[(Side, f64, f64)]) {
        // Absolute-size sources leave qty_before at zero even for resting prices.
        let mut batch = MultiLevelBookUpdate::new(
            2,
            changes
                .iter()
                .map(|&(side, price, qty)| BookUpdate::new(2, side, price, 0., qty))
                .collect(),
        );
        f.apply_multi_level_book_update(&mut batch);
        g.on_multi_level_book_update(&FeedMultiLevelBookUpdate::new(f, batch));
    }

    #[test]
    fn displaced_bid_counts_only_its_explicit_change() {
        for (remaining, removed) in [(None, 0.), (Some(0.), 10.), (Some(4.), 6.)] {
            let (mut g, mut f) = build(1);
            let mut changes = vec![(Side::Buy, 100.5, 10.)];
            if let Some(qty) = remaining {
                changes.push((Side::Buy, 100., qty));
            }
            batch(&mut g, &mut f, &changes);
            assert_eq!(num(&g, "bid"), removed);
            assert_eq!(num(&g, "add"), 10.);
            assert!((num(&g, "normalized") - 100. * removed / 2015.).abs() < 1e-12);
        }
    }

    #[test]
    fn boundary_changes_use_first_and_last_quantities_and_match_trades() {
        let (mut g, mut f) = build(1);
        batch(
            &mut g,
            &mut f,
            &[
                (Side::Sell, 101., 2.),
                (Side::Sell, 100.5, 10.),
                (Side::Sell, 101., 4.),
            ],
        );
        assert_eq!(num(&g, "ask"), 6.);
        assert_eq!(num(&g, "add"), 10.);
        buy(&mut g, &f, 5.);
        assert_eq!(num(&g, "ask"), 1.);
        assert_eq!(num(&g, "all"), 6.);
        assert!((num(&g, "normalized") - 101. / 2010.).abs() < 1e-12);
        g.on_after_packet();
        batch(
            &mut g,
            &mut f,
            &[
                (Side::Sell, 101., 1.),
                (Side::Sell, 100.5, 0.),
                (Side::Sell, 101., 7.),
            ],
        );
        assert_eq!(num(&g, "ask"), 10.);
        assert_eq!(num(&g, "add"), 3.);
    }

    #[test]
    fn window_motion_does_not_create_flow_and_batch_uses_one_depth() {
        let (mut g, mut f) = build(1);
        ask(&mut g, &mut f, 101., 0.);
        assert_eq!(num(&g, "cancel"), 10.);
        assert_eq!(num(&g, "add"), 0.);
        ask(&mut g, &mut f, 101., 10.);
        assert_eq!(num(&g, "cancel"), 10.);
        assert_eq!(num(&g, "add"), 10.);
        g.on_after_packet();
        let bid = f.update_level_quantity(2, Side::Buy, 100., 6.);
        let ask = f.update_level_quantity(2, Side::Sell, 101., 6.);
        g.on_multi_level_book_update(&FeedMultiLevelBookUpdate::new(
            &f,
            MultiLevelBookUpdate::new(2, vec![bid, ask]),
        ));
        assert!((num(&g, "normalized") - 804. / 2010.).abs() < 1e-12);
    }

    #[test]
    fn factory_shares_only_equivalent_windows_and_rejects_invalid_config() {
        let mut factory = BookActivityFactory::default();
        let base = signal_config(
            "test",
            "BookActivityImpulse",
            vec![("instrument", json!(INST))],
        );
        let _ = factory.build(&base).unwrap();
        for (key, value) in [
            ("unit", json!("base")),
            ("metric", json!("bid_add")),
            ("levels", json!(3)),
        ] {
            let mut config = base.clone();
            config.params.insert(key.into(), value);
            let _ = factory.build(&config).unwrap();
        }
        assert_eq!(factory.books.len(), 1);
        for (key, value) in [
            ("levels", json!(1)),
            ("instrument", json!("EX.B")),
            ("passive_only", json!(false)),
        ] {
            let mut config = base.clone();
            config.params.insert(key.into(), value);
            let _ = factory.build(&config).unwrap();
        }
        assert_eq!(factory.books.len(), 4);
        let mut deepest = base.clone();
        deepest.params.insert("levels".into(), json!(20));
        assert!(factory.build(&deepest).is_ok());
        for (key, value) in [
            ("metric", json!("bad")),
            ("unit", json!(false)),
            ("levels", json!(0)),
            ("levels", json!(21)),
            ("passive_only", json!(1)),
        ] {
            let mut config = base.clone();
            config.params.insert(key.into(), value);
            assert!(factory.build(&config).is_err());
        }
    }
}
