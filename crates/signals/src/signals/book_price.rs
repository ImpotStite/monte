//! Shared shape of the signals that price a side of the book
//! (`PriceForSize`, `PriceForNotional`, `PriceForRestingQuantity`): they
//! subscribe to one instrument's book and emit the bid price, the ask price,
//! or their mean, differing only in how one side is priced.
//!
//! `exclude_own_orders` (default `false`) prices the book without this
//! strategy's own resting orders, as in `Microprice`.

use monte_config::SignalConfig;
use monte_core::{InstrumentId, Side, SignalId};
use monte_feed::{Feed, FeedBookUpdate, FeedMultiLevelBookUpdate};

use crate::book_pricing::{BookPricingCache, PricedBook};
use crate::own_orders::raw_depth;
use crate::{
    BookReach, BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_bool_param, required_id, required_string_param,
};

/// Prices one side of the book for a [`BookPriceSignal`].
pub(super) trait BookSidePricer {
    /// The price on `side`: [`Side::Buy`] for the bid metric, [`Side::Sell`]
    /// for the ask metric.
    fn price(
        &self,
        cache: &mut BookPricingCache,
        book: &impl PricedBook,
        side: Side,
    ) -> Option<f64>;

    /// See [`Signal::book_reach`].
    fn reach(&self) -> BookReach;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BookPriceMetric {
    Bid,
    Ask,
    Mean,
}

#[derive(Clone, Debug)]
pub(super) struct BookPriceSignal<P> {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    exclude_own_orders: bool,
    metric: BookPriceMetric,
    pricer: P,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl<P: BookSidePricer> BookPriceSignal<P> {
    /// Builds the signal from `config`'s `id` and `instrument`.
    pub(super) fn build(
        config: &SignalConfig,
        metric: BookPriceMetric,
        pricer: P,
    ) -> Result<Self, BuildError> {
        Ok(Self {
            id: required_id(config)?,
            book_update_subscriptions: vec![required_string_param(config, "instrument")?.into()],
            exclude_own_orders: optional_bool_param(config, "exclude_own_orders", false)?,
            metric,
            pricer,
            value: SignalValue::default(),
            is_valid: false,
            dependencies: Vec::new(),
        })
    }

    fn update_from_book(&mut self, ctx: &SignalContext, feed: &Feed) -> SignalUpdate {
        // With none of our orders in it, the book is priced as for any signal.
        let own = self
            .exclude_own_orders
            .then(|| ctx.own_resting_orders(feed.instrument()))
            .flatten();
        let next = match own {
            Some(own) => ctx.price_adjusted_book(feed, own, |cache, book| self.price(cache, book)),
            None => ctx.price_book(feed, |cache, book| self.price(cache, book)),
        };
        self.set_number_and_validity(next)
    }

    fn price(&self, cache: &mut BookPricingCache, book: &impl PricedBook) -> Option<f64> {
        let mut price = |side| self.pricer.price(cache, book, side);
        match self.metric {
            BookPriceMetric::Bid => price(Side::Buy),
            BookPriceMetric::Ask => price(Side::Sell),
            BookPriceMetric::Mean => match (price(Side::Buy), price(Side::Sell)) {
                (Some(bid), Some(ask)) => Some((bid + ask) / 2.0),
                _ => None,
            },
        }
    }
}

impl<P: BookSidePricer> Signal for BookPriceSignal<P> {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn own_resting_order_subscriptions(&self) -> &[InstrumentId] {
        if self.exclude_own_orders {
            &self.book_update_subscriptions
        } else {
            &[]
        }
    }

    fn book_reach(&self) -> BookReach {
        let reach = self.pricer.reach();
        if self.exclude_own_orders {
            BookReach {
                levels: raw_depth(reach.levels),
                own_levels: raw_depth(reach.levels) - reach.levels,
                ..reach
            }
        } else {
            reach
        }
    }

    fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        self.update_from_book(ctx, event.feed)
    }

    fn on_multi_level_book_update(
        &mut self,
        ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.update_from_book(ctx, event.feed)
    }

    fn on_own_resting_orders_update_with_feed(
        &mut self,
        ctx: &SignalContext,
        _instrument: &InstrumentId,
        feed: Option<&Feed>,
    ) -> SignalUpdate {
        // No feed yet: nothing to price, and the first book will.
        feed.map_or_else(SignalUpdate::none, |feed| self.update_from_book(ctx, feed))
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl<P> MutableSignalState for BookPriceSignal<P> {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

/// Parses `metric`: `bid`, `ask`, or `mean`, defaulting to `mean`.
pub(super) fn book_price_metric(config: &SignalConfig) -> Result<BookPriceMetric, BuildError> {
    let Some(value) = config.params.get("metric") else {
        return Ok(BookPriceMetric::Mean);
    };
    let Some(metric) = value.as_str() else {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "metric".to_owned(),
            message: "must be a string".to_owned(),
        });
    };
    match metric {
        "bid" => Ok(BookPriceMetric::Bid),
        "ask" => Ok(BookPriceMetric::Ask),
        "mean" => Ok(BookPriceMetric::Mean),
        _ => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "metric".to_owned(),
            message: "must be 'bid', 'ask', or 'mean'".to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::{assert_notification, signal_config};
    use crate::{OwnRestingOrders, SignalGraph, SignalId, SignalRegistry, SignalValue};
    use monte_core::{InstrumentId, Side};
    use monte_feed::{
        BookCurves, BookUpdate, CurveRange, Feed, FeedBookLevel, FeedBookUpdate, LevelCurve,
    };
    use serde_json::{Value, json};

    type Levels = Vec<(f64, f64)>;

    const INSTRUMENT: &str = "EX.A";

    /// Each depth price twice: as `name:whole` and, without our orders, as
    /// `name:excluding`.
    fn graph(prices: &[(&str, &str, Value)]) -> SignalGraph {
        let mut configs = Vec::new();
        for (name, kind, params) in prices {
            for (suffix, exclude) in [("whole", false), ("excluding", true)] {
                let params = params.as_object().unwrap().iter();
                let mut params: Vec<_> = params
                    .map(|(key, value)| (key.as_str(), value.clone()))
                    .collect();
                params.push(("instrument", json!(INSTRUMENT)));
                params.push(("exclude_own_orders", json!(exclude)));
                configs.push(signal_config(&format!("{name}:{suffix}"), kind, params));
            }
        }
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }

    fn depth_prices() -> Vec<(&'static str, &'static str, Value)> {
        let (size, notional) = ("PriceForSize", "PriceForNotional");
        let resting = "PriceForRestingQuantity";
        vec![
            ("size", size, json!({"target_qty": 7.0})),
            (
                "size_bid_capped",
                size,
                json!({
                    "target_qty": 20.0, "metric": "bid", "max_depth_bps": 300.0,
                    "invalid_if_out_of_size": false,
                }),
            ),
            ("notional", notional, json!({"target_notional": 900.0})),
            (
                "notional_ask_capped",
                notional,
                json!({
                    "target_notional": 2500.0, "metric": "ask", "max_depth_bps": 300.0,
                    "invalid_if_out_of_size": false,
                }),
            ),
            (
                "resting",
                resting,
                json!({"levels": 2, "max_depth_bps": 500.0}),
            ),
        ]
    }

    /// Applies a book whose level at each price covers a curve range that
    /// ends there, if `curves`.
    fn apply(graph: &mut SignalGraph, bids: &Levels, asks: &Levels, curves: bool) -> Feed {
        let levels = |levels: &Levels| -> Vec<_> {
            levels
                .iter()
                .map(|(price, quantity)| FeedBookLevel::aggregate(*price, *quantity))
                .collect()
        };
        let ranges = |levels: &Levels, near: f64| -> Vec<_> {
            levels
                .iter()
                .map(|(price, _)| LevelCurve {
                    price: *price,
                    curve: CurveRange::new(price + near, *price),
                })
                .collect()
        };
        let curves = curves.then(|| BookCurves {
            bids: ranges(bids, 0.5),
            asks: ranges(asks, -0.5),
        });
        let mut feed =
            Feed::from_levels(INSTRUMENT, levels(bids), levels(asks)).with_curves(curves.as_ref());
        graph.apply_feed_subscriptions(&mut feed);
        let update = BookUpdate::new(1, Side::Buy, 0.0, 0.0, 0.0);
        graph.on_book_update(&FeedBookUpdate::new(&feed, update));
        feed
    }

    fn value(graph: &SignalGraph, id: &str) -> Option<f64> {
        let id = SignalId::from(id);
        graph.is_valid(&id).then(|| match graph.signal_value(&id) {
            Some(SignalValue::Number(value)) => value,
            other => panic!("expected a number, got {other:?}"),
        })
    }

    /// Pricing a book without our orders is pricing the book they were never
    /// in, whether they or the book are known first, on books of plain levels
    /// and of AMM curve ranges.
    #[test]
    fn excluding_our_orders_prices_the_book_they_were_never_in() {
        let mut seed = 7_u64;
        let mut random = |below: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695);
            (seed >> 33) % below
        };
        let prices = depth_prices();
        let mut differed = 0;
        for round in 0..400 {
            let curves = round % 4 == 3;
            let mut orders = Vec::new();
            let sides = [(Side::Buy, -1.0), (Side::Sell, 1.0)].map(|(side, away)| {
                let (mut whole, mut others): (Levels, Levels) = Default::default();
                let depth = random(8) + 2;
                for level in 1..=depth {
                    let price = 100.0 + away * level as f64;
                    // Never only ours at the last level, so neither book is empty.
                    let theirs = random(5) as f64 + f64::from(level == depth);
                    let ours = random(3).saturating_sub(1) as f64 * (1 + random(4)) as f64;
                    if theirs + ours > 0.0 {
                        whole.push((price, theirs + ours));
                        orders.push((side, price, ours));
                    }
                    if theirs > 0.0 {
                        others.push((price, theirs));
                    }
                    // One of ours the book doesn't show yet changes nothing.
                    if random(4) == 0 {
                        orders.push((side, price - away * 0.5, 3.0));
                    }
                }
                (whole, others)
            });
            let own = OwnRestingOrders::from_orders(orders);
            let [(bids, other_bids), (asks, other_asks)] = &sides;

            let mut expected = graph(&prices);
            apply(&mut expected, other_bids, other_asks, curves);
            let mut book_first = graph(&prices);
            let feed = apply(&mut book_first, bids, asks, curves);
            let instrument = InstrumentId::from(INSTRUMENT);
            book_first.set_own_resting_orders(&instrument, own.clone(), Some(&feed));
            let mut orders_first = graph(&prices);
            orders_first.set_own_resting_orders(&instrument, own, None);
            apply(&mut orders_first, bids, asks, curves);

            for (name, ..) in &prices {
                let expected = value(&expected, &format!("{name}:whole"));
                for graph in [&book_first, &orders_first] {
                    let id = format!("{name}:excluding");
                    assert_eq!(value(graph, &id), expected, "round {round} {id}: {sides:?}");
                }
                // The price that counts them doesn't change when they arrive.
                let whole = value(&book_first, &format!("{name}:whole"));
                assert_eq!(value(&orders_first, &format!("{name}:whole")), whole);
                differed += usize::from(whole != expected);
            }
        }
        assert!(differed > 500, "our orders moved only {differed} prices");
    }

    /// Our order alone at the best bid moves the whole price and not the other,
    /// and only the signal that leaves it out hears about our orders.
    #[test]
    fn our_quote_moves_only_the_price_that_counts_it() {
        for price in depth_prices().into_iter().filter(|price| price.0.len() < 9) {
            let name = price.0;
            let mut graph = graph(&[price]);
            let (whole, excluding) = (format!("{name}:whole"), format!("{name}:excluding"));
            let asks = vec![(101.0, 10.0), (102.0, 10.0)];
            let market = vec![(99.0, 10.0), (98.0, 10.0)];
            apply(&mut graph, &market, &asks, false);
            let before = value(&graph, &excluding);
            assert!(before.is_some());
            assert_eq!(value(&graph, &whole), before, "{name}");

            let ours = [(Side::Buy, 100.0, 5.0)];
            let quoted = [vec![(100.0, 5.0)], market.clone()].concat();
            let feed = apply(&mut graph, &quoted, &asks, false);
            assert_ne!(value(&graph, &whole), before, "{name}");
            let instrument = InstrumentId::from(INSTRUMENT);
            let own = OwnRestingOrders::from_orders(ours);
            let notifications = graph.set_own_resting_orders(&instrument, own, Some(&feed));
            assert_notification(&notifications, &excluding, true, false);
            assert_eq!(notifications.len(), 1, "{name}: {notifications:?}");
            assert_eq!(value(&graph, &excluding), before, "{name}");
        }
    }

    #[test]
    fn a_side_of_only_our_orders_is_empty() {
        let mut graph = graph(&depth_prices());
        let bids = vec![(99.0, 50.0)];
        let feed = apply(&mut graph, &bids, &vec![(101.0, 50.0)], false);
        let own = OwnRestingOrders::from_orders([(Side::Buy, 99.0, 50.0)]);
        graph.set_own_resting_orders(&InstrumentId::from(INSTRUMENT), own, Some(&feed));
        for name in ["size", "size_bid_capped", "notional"] {
            assert_eq!(value(&graph, &format!("{name}:excluding")), None, "{name}");
            assert!(value(&graph, &format!("{name}:whole")).is_none_or(f64::is_finite));
        }
        assert!(value(&graph, "notional_ask_capped:excluding").is_some());
    }

    /// However many levels hold only our orders, the walk goes on to the
    /// liquidity behind them.
    #[test]
    fn a_wide_ladder_of_our_orders_does_not_hide_the_book_behind_it() {
        let strict = json!({"target_qty": 100.0, "metric": "bid"});
        let mut loose = strict.clone();
        loose["invalid_if_out_of_size"] = json!(false);
        let prices = [
            ("strict", "PriceForSize", strict),
            ("loose", "PriceForSize", loose),
        ];
        let asks = vec![(1001.0, 1000.0)];
        for ours in [15, 16, 40] {
            // Our levels alternate with others', above one large bid.
            let mut whole = Levels::new();
            for level in 0..ours {
                let price = 1000.0 - 2.0 * f64::from(level);
                whole.extend([(price, 1.0), (price - 1.0, 1.0)]);
            }
            whole.push((900.0, 1000.0));
            let is_ours = |price: f64| price > 900.0 && price % 2.0 == 1.0;
            let mut others = whole.clone();
            others.retain(|(price, _)| !is_ours(*price));
            let own = whole.iter().filter(|(price, _)| is_ours(*price));
            let own = own.map(|(price, quantity)| (Side::Buy, *price, *quantity));
            let own = OwnRestingOrders::from_orders(own);

            let mut expected = graph(&prices);
            apply(&mut expected, &others, &asks, false);
            let mut graph = graph(&prices);
            let feed = apply(&mut graph, &whole, &asks, false);
            graph.set_own_resting_orders(&InstrumentId::from(INSTRUMENT), own, Some(&feed));
            for name in ["strict", "loose"] {
                let expected = value(&expected, &format!("{name}:whole"));
                assert!(expected.is_some());
                let excluding = value(&graph, &format!("{name}:excluding"));
                assert_eq!(excluding, expected, "{name}, {ours} levels of ours");
            }
        }
    }

    /// Each change of our orders is priced afresh, with no book in between.
    #[test]
    fn our_orders_can_change_twice_between_books() {
        let mut graph = graph(&[("size", "PriceForSize", json!({"target_qty": 4.0}))]);
        let side = |away: f64| -> Levels {
            let price = |level: u32| 100.0 + away * f64::from(level);
            (1..=40).map(|level| (price(level), 1.0)).collect()
        };
        let feed = apply(&mut graph, &side(-1.0), &side(1.0), false);
        let instrument = InstrumentId::from(INSTRUMENT);
        // The ask averages the four levels behind ours; the bid, 1 to 4 away.
        for (ours, ask) in [(30, 32.5), (10, 12.5), (0, 2.5)] {
            let ours = (1..=ours).map(|level| (Side::Sell, 100.0 + f64::from(level), 1.0));
            let own = OwnRestingOrders::from_orders(ours);
            graph.set_own_resting_orders(&instrument, own, Some(&feed));
            let mean = 100.0 + (ask - 2.5) / 2.0;
            assert_eq!(value(&graph, "size:excluding"), Some(mean));
        }
    }

    /// The graph copies no levels for a depth price: it walks the feed.
    #[test]
    fn depth_prices_keep_no_copy_of_the_book() {
        assert!(graph(&depth_prices()).context.adjusted_books.is_empty());
    }
}
