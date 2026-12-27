//! Random PENDLELOB histories, checked against a queue at each implied rate: our
//! order behind the makers already there, or in front of them.

use super::shuffled_trades::Rng;
use super::*;

const EXPIRY: Timestamp = 1_801_094_400_000_000_000;
const DAY: Timestamp = 86_400 * SEC;
const SEC: Timestamp = 1_000_000_000;
/// Rates are whole numbers of this, a tenth of a Pendle APY step.
const RATE_UNIT: f64 = 1e-6;

fn quantity(random: &mut Rng) -> f64 {
    f64::from(100 + random.below(5_000)) + 0.123_456_789
}

/// One side of the public book: rate and quantity, best level first, and when
/// Pendle priced it.
struct PublicSide {
    levels: Vec<(u64, f64)>,
    priced: Timestamp,
}

struct History {
    yt: bool,
    sim: OrderBookExchangeSimulator,
    /// Makers who buy PT, then makers who sell it.
    sides: [PublicSide; 2],
    now: Timestamp,
}

impl History {
    fn new(random: &mut Rng, yt: bool, on_grid: bool, model: LevelQueueModel) -> Self {
        let kind = if yt { "YT" } else { "PT" };
        let instrument = format!("PENDLELOB.143.{kind}_SUSDE_28JAN2027_9BF15C");
        let now =
            EXPIRY - u64::from(25 + random.below(150)) * DAY + u64::from(random.below(1_000)) * SEC;
        // A PT buyer wants a high rate, so the best one asks for the lowest.
        let mid = i64::from(10 * (4_000 + random.below(10_000)) + if on_grid { 0 } else { 3 });
        let depth = 1 + random.below(4) as usize;
        // Pendle caches its prices, so an image can come long after them.
        let lag = u64::from(random.below(180)) * SEC;
        let mut levels = |sign: i64| {
            let mut rate = mid;
            (0..depth)
                .map(|i| {
                    // The third level shares the 0.001% bucket of the second.
                    rate += sign * if i == 2 { 4 } else { 30 };
                    if i == 3 {
                        rate -= sign * 4;
                    }
                    (rate as u64, quantity(random))
                })
                // Deep enough never to run out: an empty book tells nothing.
                .chain([((mid + sign * 500) as u64, 1e6)])
                .collect::<Vec<_>>()
        };
        let sides = [1, -1].map(|sign| PublicSide {
            levels: levels(sign),
            priced: now - lag,
        });
        let config = OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap())
            .with_level_queue_model(model);
        let mut history = Self {
            yt,
            sim: OrderBookExchangeSimulator::new(instrument.as_str(), config),
            sides,
            now,
        };
        history.show();
        history
    }

    fn instrument(&self) -> InstrumentId {
        self.sim.instrument().clone()
    }

    fn price(&self, rate: u64, timestamp: Timestamp) -> f64 {
        let years = (EXPIRY - timestamp) as f64 / (365.0 * DAY as f64);
        let pt = libm::pow(1.0 + rate as f64 * RATE_UNIT, -years);
        if self.yt { 1.0 - pt } else { pt }
    }

    /// The instrument side of makers who buy PT (`side` 0) or sell it (1).
    fn book_side(&self, side: usize) -> Side {
        if (side == 0) == self.yt {
            Side::Sell
        } else {
            Side::Buy
        }
    }

    fn show(&mut self) {
        let [mut bids, mut asks] = [0, 1].map(|side| {
            let public = &self.sides[side];
            public
                .levels
                .iter()
                .filter(|level| level.1 > 0.0)
                .map(|&(rate, quantity)| {
                    monte_core::BookLevel::new(self.price(rate, public.priced), quantity).into()
                })
                .collect::<Vec<FeedBookLevel>>()
        });
        if self.yt {
            std::mem::swap(&mut bids, &mut asks);
        }
        self.sim.on_book_snapshot(&BookSnapshot {
            instrument: self.instrument(),
            timestamp: self.now,
            bids,
            asks,
            curves: None,
        });
    }

    fn rest(&mut self, side: usize, rate: u64, quantity: f64) {
        self.sim
            .submit(SubmitOrderRequest {
                timestamp: self.now,
                internal_order_id: InternalOrderId::from("ours"),
                actor_id: ActorId::from("Quoter:q1"),
                instrument: self.instrument(),
                side: self.book_side(side),
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: self.price(rate, self.sides[side].priced),
                quantity,
                post_only: true,
                reference_price: None,
            })
            .unwrap();
        self.sim.advance_to(self.now);
        self.sim.poll_order_events();
    }

    fn print(&mut self, side: usize, rate: u64, quantity: f64) {
        // Amounts settle in whole token units, so the price is a little off.
        let up = (quantity as u64).is_multiple_of(2);
        let rounding = if up { 1e-6 } else { -1e-6 } / quantity;
        let mut update = monte_feed::MarketDataUpdate::trade_update(
            self.instrument(),
            TradeUpdate::new(
                self.now,
                opposite_side(self.book_side(side)),
                self.price(rate, self.now) + rounding,
                quantity,
            ),
        );
        update.header.venue_timestamp_ns = Some(self.now);
        self.sim.on_market_data_update(&update);
    }

    fn filled(&mut self) -> f64 {
        self.sim
            .poll_order_events()
            .into_iter()
            .map(|event| match event {
                OrderEvent::Filled { quantity, .. } => quantity,
                other => panic!("{other:?}"),
            })
            .sum()
    }

    /// A taker sweeps `side`, and each level it takes prints on its own.
    /// Returns what it took, before the next image shows it.
    fn sweep(&mut self, side: usize, mut size: f64) -> Vec<(u64, f64)> {
        let mut taken = Vec::new();
        for level in &mut self.sides[side].levels {
            let quantity = level.1.min(size);
            if quantity > 0.0 {
                level.1 -= quantity;
                size -= quantity;
                taken.push((level.0, quantity));
            }
        }
        taken
    }

    fn refresh(&mut self, sides: &[usize], lag: Timestamp) {
        self.now += 180 * SEC;
        for &side in sides {
            self.sides[side].priced = self.now - lag;
        }
        self.show();
    }
}

/// Plays one history and returns the first fill that is not the queue's, and
/// the number of fills.
fn play(seed: u64, on_grid: bool, model: LevelQueueModel) -> (Option<String>, u32) {
    let mut random = Rng(seed);
    let mut history = History::new(&mut random, seed.is_multiple_of(2), on_grid, model);
    let own = random.below(2) as usize;
    if random.below(3) == 0 {
        // The order joins between a trade and the image that shows it.
        for (rate, quantity) in history.sweep(own, quantity(&mut random) / 4.0) {
            history.print(own, rate, quantity);
        }
    }
    let depth = history.sides[own].levels.len() - 1;
    let public = history.sides[own].levels[random.below(depth as u32) as usize];
    // On the level, or just better than it.
    let better = if public.1 == 0.0 || random.below(3) == 0 {
        10
    } else {
        0
    };
    let rate = if own == 0 {
        public.0 - better
    } else {
        public.0 + better
    };
    let mut ahead = if better == 0 && model != LevelQueueModel::PendleFront {
        public.1
    } else {
        0.0
    };
    let mut left = quantity(&mut random);
    let mut fills = 0;
    history.now += SEC;
    history.rest(own, rate, left);
    for step in 0..8 {
        history.now += u64::from(1 + random.below(20)) * SEC;
        let side = random.below(2) as usize;
        match random.below(6) {
            0 => history.refresh(&[0, 1], u64::from(random.below(5)) * SEC),
            1 => history.refresh(&[side], u64::from(random.below(5)) * SEC),
            2 => {
                let levels = &mut history.sides[side].levels;
                let added = quantity(&mut random);
                if side == own && random.below(3) == 0 {
                    // Another maker joins at our rate, behind us.
                    match levels.iter_mut().find(|level| level.0 == rate) {
                        Some(level) => level.1 += added,
                        None => levels.push((rate, added)),
                    }
                    levels.sort_by_key(|level| {
                        if own == 0 {
                            level.0
                        } else {
                            u64::MAX - level.0
                        }
                    });
                } else {
                    let level = random.below(levels.len() as u32) as usize;
                    levels[level].1 += added;
                }
                history.show();
            }
            _ => {
                let first = |level: &&(u64, f64)| level.1 > 0.0;
                let best = history.sides[own]
                    .levels
                    .iter()
                    .find(first)
                    .map(|level| level.0);
                let alone =
                    best.is_none_or(|best| if own == 0 { rate < best } else { rate > best });
                let size = 1.5 * quantity(&mut random);
                let trades = if side == own && alone && left > 0.0 && random.below(2) == 0 {
                    // The taker meets our order alone.
                    vec![(rate, size.min(left))]
                } else {
                    history.sweep(side, size)
                };
                for (at, taken) in trades {
                    history.print(side, at, taken);
                    let mut expected = 0.0;
                    if side == own && at == rate {
                        expected = (taken - ahead).max(0.0).min(left);
                        ahead = (ahead - taken).max(0.0);
                    } else if side == own && (at > rate) == (own == 0) {
                        expected = taken.min(left);
                    }
                    left -= expected;
                    fills += u32::from(expected > 0.0);
                    let filled = history.filled();
                    if (filled - expected).abs() > 1e-6 {
                        let wrong = format!("{seed}, step {step}: {filled}, not {expected}");
                        return (Some(wrong), fills);
                    }
                }
                history.now += SEC;
                history.show();
            }
        }
        let filled = history.filled();
        if filled != 0.0 {
            return (
                Some(format!("{seed}, step {step}: {filled} without a trade")),
                fills,
            );
        }
    }
    (None, fills)
}

#[test]
fn one_order_fills_from_its_place_in_the_queue_at_its_rate() {
    // Off the 0.001% grid, nothing tells when Pendle priced the book, so some
    // of those histories go wrong. In front, a print at our own level that is
    // taken as worse than our limit costs a fill that the queue would hide.
    for (model, on_grid, allowed) in [
        (LevelQueueModel::default(), true, 0),
        (LevelQueueModel::default(), false, 18),
        (LevelQueueModel::PendleFront, true, 0),
        (LevelQueueModel::PendleFront, false, 42),
    ] {
        let (wrong, fills): (Vec<_>, Vec<u32>) =
            (1..=150).map(|seed| play(seed, on_grid, model)).unzip();
        let wrong: Vec<_> = wrong.into_iter().flatten().collect();
        assert!(wrong.len() <= allowed, "{model:?} {on_grid}: {wrong:#?}");
        assert!(fills.iter().sum::<u32>() > 100, "{fills:?}");
    }
}
