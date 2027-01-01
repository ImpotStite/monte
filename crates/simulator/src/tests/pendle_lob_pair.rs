//! `PT` and `YT` of one `PENDLELOB` market show the same orders, so our orders on
//! both share each trade and the depth our IOCs take.

use super::shuffled_trades::Rng;
use super::*;
use monte_engine::MarketDataPacket;
use std::collections::BTreeMap;

const SEC: Timestamp = 1_000_000_000;
const EXPIRY: Timestamp = 1_801_094_400 * SEC;
const START: Timestamp = EXPIRY - 30 * 86_400 * SEC;
const IDS: [&str; 2] = [
    "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
    "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
];
const PT: usize = 0;
const YT: usize = 1;

/// The `PT` price of an implied APY.
fn pt_price(apy: f64, at: Timestamp) -> f64 {
    let years = (EXPIRY - at) as f64 / (365.0 * 86_400.0 * SEC as f64);
    libm::pow(1.0 + apy, -years)
}

/// `side` and `price` of a `PT` order as the same order on `token`.
fn on(token: usize, side: Side, price: f64) -> (Side, f64) {
    match (token, side) {
        (PT, _) => (side, price),
        (_, Side::Buy) => (Side::Sell, 1.0 - price),
        (_, Side::Sell) => (Side::Buy, 1.0 - price),
    }
}

struct Market(MultiInstrumentOrderBookExchangeSimulator);

impl Market {
    fn new() -> Self {
        Self::with_latency([0, 0])
    }

    fn with_latency(submit_ms: [u64; 2]) -> Self {
        let config = |token: usize| {
            OrderBookExchangeSimulatorConfig::new(submit_ms[token], 0)
                .with_fees(monte_execution::FeeBps::new(0.0, 0.0).unwrap())
                .with_pendle_lob_pt_decimals(18)
        };
        let configs = [PT, YT].map(|token| (InstrumentId::from(IDS[token]), config(token)));
        Self(MultiInstrumentOrderBookExchangeSimulator::new(configs).unwrap())
    }

    fn deliver(&mut self, update: MarketDataUpdate) {
        self.0
            .on_market_data_packet(&MarketDataPacket::new(vec![update]));
    }

    /// A book of `PT` makers, each an APY and a quantity, priced at `priced`.
    fn show_on(
        &mut self,
        token: usize,
        (at, priced): (Timestamp, Timestamp),
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
    ) {
        let levels = |makers: &[(f64, f64)], side| -> Vec<FeedBookLevel> {
            let level = |&(apy, quantity): &(f64, f64)| {
                let price = on(token, side, pt_price(apy, priced)).1;
                monte_core::BookLevel::new(price, quantity).into()
            };
            makers.iter().map(level).collect()
        };
        let (mut bids, mut asks) = (levels(bids, Side::Buy), levels(asks, Side::Sell));
        if token == YT {
            std::mem::swap(&mut bids, &mut asks);
        }
        self.deliver(MarketDataUpdate::book_snapshot(BookSnapshot::new(
            at, IDS[token], bids, asks,
        )));
    }

    fn show(&mut self, at: Timestamp, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
        for token in [PT, YT] {
            self.show_on(token, (at, at), bids, asks);
        }
    }

    /// A trade whose taker takes `side` in `PT`, as `token` prints it.
    fn print(&mut self, token: usize, at: Timestamp, side: Side, apy: f64, size: f64) {
        let (side, price) = on(token, side, pt_price(apy, at - SEC));
        let trade = TradeUpdate::new(at, side, price, size);
        let mut update = MarketDataUpdate::trade_update(IDS[token], trade);
        update.header.venue_timestamp_ns = Some(at - SEC);
        self.deliver(update);
    }

    fn trade(&mut self, at: Timestamp, side: Side, apy: f64, size: f64) {
        for token in [PT, YT] {
            self.print(token, at, side, apy, size);
        }
    }

    /// An order at the price an APY shows in an image of `START`, given as a
    /// `PT` order.
    fn send(&mut self, token: usize, at: Timestamp, id: &str, side: Side, apy: f64, size: f64) {
        self.send_as(token, at, id, side, pt_price(apy, START), size, false);
    }

    fn take(&mut self, token: usize, at: Timestamp, id: &str, side: Side, size: f64) {
        let limit = if side == Side::Buy { 0.9999 } else { 0.9 };
        self.send_as(token, at, id, side, limit, size, true);
    }

    fn send_as(
        &mut self,
        token: usize,
        at: Timestamp,
        id: &str,
        side: Side,
        price: f64,
        size: f64,
        ioc: bool,
    ) {
        let (side, price) = on(token, side, price);
        let request = SubmitOrderRequest {
            timestamp: at,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from(IDS[token]),
            side,
            order_type: if ioc {
                OrderType::Ioc
            } else {
                OrderType::Limit
            },
            time_in_force: if ioc {
                TimeInForce::Ioc
            } else {
                TimeInForce::Gtc
            },
            price,
            quantity: size,
            post_only: !ioc,
            reference_price: None,
        };
        self.0.submit(request).unwrap();
    }

    /// What each order filled since the last call, in order id order.
    fn filled(&mut self) -> Vec<(String, f64)> {
        let mut filled = BTreeMap::<String, f64>::new();
        for event in self.0.poll() {
            if let OrderEvent::Filled {
                internal_order_id,
                quantity,
                ..
            } = event
            {
                *filled.entry(internal_order_id.to_string()).or_default() += quantity;
            }
        }
        filled.into_iter().collect()
    }
}

fn assert_filled(market: &mut Market, expected: &[(&str, f64)]) {
    let filled = market.filled();
    let close = filled.len() == expected.len()
        && filled
            .iter()
            .zip(expected)
            .all(|((id, quantity), (other, size))| id == other && (quantity - size).abs() < 1e-6);
    assert!(close, "{filled:?}, not {expected:?}");
}

const BIDS: &[(f64, f64)] = &[(0.071, 1_000.0), (0.079, 7_000.0)];
const ASKS: &[(f64, f64)] = &[(0.065, 1_000.0), (0.060, 7_000.0)];

#[test]
fn one_trade_fills_pt_and_yt_orders_up_to_its_size() {
    // Makers who buy PT or sell YT, then those who do the opposite.
    for (side, ours, through) in [(Side::Buy, 0.070, 0.071), (Side::Sell, 0.066, 0.065)] {
        for first in [PT, YT] {
            let mut market = Market::new();
            market.show(START, BIDS, ASKS);
            market.send(PT, START + SEC, "a", side, ours, 100.0);
            market.send(YT, START + SEC, "b", side, ours, 100.0);
            let taker = if side == Side::Buy {
                Side::Sell
            } else {
                Side::Buy
            };
            for token in [first, 1 - first] {
                market.print(token, START + 5 * SEC, taker, through, 130.0);
            }
            assert_filled(&mut market, &[("a", 100.0), ("b", 30.0)]);
            // The same size again is another trade.
            for token in [first, 1 - first] {
                market.print(token, START + 5 * SEC, taker, through, 130.0);
            }
            assert_filled(&mut market, &[("b", 70.0)]);
        }
    }
}

#[test]
fn a_trade_takes_the_best_rate_then_the_oldest_order() {
    let mut market = Market::new();
    market.show(START, BIDS, ASKS);
    market.send(PT, START + SEC, "pt_worse", Side::Buy, 0.0705, 100.0);
    market.send(YT, START + 2 * SEC, "yt_old", Side::Buy, 0.070, 100.0);
    market.send(PT, START + 3 * SEC, "pt_new", Side::Buy, 0.070, 100.0);
    market.trade(START + 5 * SEC, Side::Sell, 0.071, 150.0);
    assert_filled(&mut market, &[("pt_new", 50.0), ("yt_old", 100.0)]);
    market.trade(START + 6 * SEC, Side::Sell, 0.071, 60.0);
    assert_filled(&mut market, &[("pt_new", 50.0), ("pt_worse", 10.0)]);
}

#[test]
fn both_orders_wait_behind_the_same_queue_once() {
    let mut market = Market::new();
    market.show(START, BIDS, ASKS);
    let level = pt_price(0.071, START);
    market.send_as(YT, START + SEC, "a", Side::Buy, level, 50.0, false);
    market.send_as(PT, START + SEC, "b", Side::Buy, level, 50.0, false);
    market.trade(START + 5 * SEC, Side::Sell, 0.071, 1_070.0);
    assert_filled(&mut market, &[("a", 50.0), ("b", 20.0)]);
}

#[test]
fn iocs_on_pt_and_yt_take_the_same_depth_once() {
    let ask = &ASKS[..1];
    for first in [PT, YT] {
        let mut market = Market::new();
        market.show(START, BIDS, ask);
        market.take(first, START + SEC, "a", Side::Buy, 600.0);
        market.take(1 - first, START + 2 * SEC, "b", Side::Buy, 1_000.0);
        market.0.advance_to(START + 3 * SEC);
        assert_filled(&mut market, &[("a", 600.0), ("b", 400.0)]);

        // Neither a repeated image nor new prices bring it back.
        for (at, priced) in [(5, 0), (185, 180)] {
            for token in [PT, YT] {
                market.show_on(token, (START + at * SEC, START + priced * SEC), BIDS, ask);
            }
            market.take(first, START + (at + 1) * SEC, "c", Side::Buy, 1_000.0);
            market.0.advance_to(START + (at + 2) * SEC);
            assert_filled(&mut market, &[]);
        }
        // Depth a maker adds is there for one of them.
        market.show(START + 200 * SEC, BIDS, &[(0.065, 1_250.0)]);
        market.take(first, START + 201 * SEC, "d", Side::Buy, 200.0);
        market.take(1 - first, START + 202 * SEC, "e", Side::Buy, 200.0);
        market.0.advance_to(START + 203 * SEC);
        assert_filled(&mut market, &[("d", 200.0), ("e", 50.0)]);
    }
}

/// The two images of one book arrive one after the other.
#[test]
fn an_ioc_between_the_two_images_takes_from_both() {
    let ask = &ASKS[..1];
    let mut market = Market::new();
    market.show(START, BIDS, ask);
    let next = START + 180 * SEC;
    market.show_on(PT, (next, next), BIDS, ask);
    market.take(PT, next, "a", Side::Buy, 600.0);
    market.0.advance_to(next);
    market.show_on(YT, (next, next), BIDS, ask);
    market.take(YT, next, "b", Side::Buy, 1_000.0);
    market.0.advance_to(next);
    assert_filled(&mut market, &[("a", 600.0), ("b", 400.0)]);
}

/// Until the second image arrives, the two books show one level at two prices.
#[test]
fn iocs_on_both_tokens_between_the_two_images_share_the_depth() {
    let next = START + 180 * SEC;
    for (first, refreshed) in [(PT, PT), (YT, PT), (PT, YT), (YT, YT)] {
        // The second level must stay untouched.
        let asks = &[(0.065, 1_000.0), (0.064_99, 500.0)];
        let mut market = Market::new();
        market.show(START, BIDS, asks);
        market.show_on(refreshed, (next, next), BIDS, asks);
        let limit = (pt_price(0.065, START) + pt_price(0.064_99, next)) / 2.0;
        let limit = limit.max(pt_price(0.065, next));
        for (token, id) in [(first, "a"), (1 - first, "b")] {
            market.send_as(token, next, id, Side::Buy, limit, 600.0, true);
            market.0.advance_to(next);
        }
        assert_filled(&mut market, &[("a", 600.0), ("b", 400.0)]);
        market.show_on(1 - refreshed, (next, next), BIDS, asks);
        for (token, id) in [(PT, "c"), (YT, "d")] {
            market.take(token, next, id, Side::Buy, 400.0);
            market.0.advance_to(next);
        }
        assert_filled(&mut market, &[("c", 400.0), ("d", 100.0)]);
    }
}

/// A level our IOC took leaves the book while a small one right next to it, whose
/// price is rounded by more than the gap, gets a new price.
#[test]
fn a_taken_level_that_leaves_takes_nothing_from_its_neighbor() {
    let next = START + 180 * SEC;
    for first in [PT, YT] {
        let mut market = Market::new();
        market.show(START, BIDS, &[(0.065, 1_000.0), (0.064_99, 1.0)]);
        market.take(first, START + SEC, "a", Side::Buy, 1_000.0);
        market.0.advance_to(START + SEC);
        for token in [first, 1 - first] {
            market.show_on(token, (next, next), BIDS, &[(0.064_99, 1.0)]);
        }
        market.take(first, next + SEC, "b", Side::Buy, 5.0);
        market.0.advance_to(next + SEC);
        assert_filled(&mut market, &[("a", 1_000.0), ("b", 1.0)]);
    }
}

/// With unequal latency, the first IOC at the venue takes the depth, whichever
/// was sent first.
#[test]
fn iocs_match_in_the_order_they_arrive() {
    let mut market = Market::with_latency([3_000, 0]);
    market.show(START, BIDS, &ASKS[..1]);
    market.take(PT, START + SEC, "pt", Side::Buy, 1_000.0);
    market.take(YT, START + 2 * SEC, "yt", Side::Buy, 800.0);
    market.0.advance_to(START + 10 * SEC);
    assert_filled(&mut market, &[("pt", 200.0), ("yt", 800.0)]);
}

#[test]
fn two_markets_do_not_share_trades() {
    let other = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
    let config = OrderBookExchangeSimulatorConfig::new(0, 0);
    let configs = [IDS[PT], other].map(|id| (InstrumentId::from(id), config));
    let mut market = Market(MultiInstrumentOrderBookExchangeSimulator::new(configs).unwrap());
    market.show_on(PT, (START, START), BIDS, ASKS);
    market.send(PT, START + SEC, "a", Side::Buy, 0.070, 100.0);
    market.print(PT, START + 5 * SEC, Side::Sell, 0.071, 100.0);
    assert_filled(&mut market, &[("a", 100.0)]);
}

/// A negative delta matches against later market data, so it must be shared. Any
/// other only delays the report.
#[test]
fn a_market_matches_on_one_timeline() {
    let build = |deltas: [i64; 2]| {
        let config =
            |ms| OrderBookExchangeSimulatorConfig::new(10, 10).with_fill_delta_vs_md_ms(ms);
        MultiInstrumentOrderBookExchangeSimulator::new(
            [PT, YT].map(|token| (InstrumentId::from(IDS[token]), config(deltas[token]))),
        )
    };
    for deltas in [[0, -5], [-5, 20], [-5, -6]] {
        let error = build(deltas).err().unwrap();
        assert!(format!("{error:?}").contains("fill_delta_vs_md_ms"));
    }
    build([-5, -5]).unwrap_or_else(|error| panic!("{error:?}"));
    for deltas in [[0, 20], [20, 30]] {
        let mut market = Market(build(deltas).unwrap());
        market.show(START, BIDS, ASKS);
        market.send(PT, START + SEC, "a", Side::Buy, 0.070, 100.0);
        market.send(YT, START + SEC, "b", Side::Buy, 0.070, 100.0);
        market.trade(START + 5 * SEC, Side::Sell, 0.071, 130.0);
        market.0.advance_to(START + 6 * SEC);
        assert_filled(&mut market, &[("a", 100.0), ("b", 30.0)]);
    }
}

/// Whether an order is sent on `PT` or as its mirror on `YT` changes nothing to
/// what it fills.
#[test]
fn random_orders_fill_the_same_on_either_token() {
    let mut filled = 0;
    for seed in 0..150 {
        let run = |tokens: u32| {
            let mut random = Rng(seed);
            let mut placed = Rng(seed + 1_000);
            let mut market = Market::new();
            let mut now = START;
            let mut fills = Vec::new();
            let mut priced = START;
            let quantity = |random: &mut Rng| f64::from(50 + random.below(1_000)) + 0.123_456_789;
            let mut sides = [[0.0; 3]; 2];
            for quantities in &mut sides {
                *quantities = [(); 3].map(|()| quantity(&mut random));
            }
            for step in 0..40 {
                now += u64::from(1 + random.below(9)) * SEC;
                let side = [Side::Buy, Side::Sell][random.below(2) as usize];
                let step_apy = f64::from(random.below(4)) * 0.000_5;
                let token = match tokens {
                    0 => PT,
                    1 => YT,
                    _ => placed.below(2) as usize,
                };
                let id = format!("{step:02}");
                let (mid, size) = (0.068, quantity(&mut random));
                let sign = if side == Side::Buy { 1.0 } else { -1.0 };
                match random.below(6) {
                    0 | 1 => {
                        let price = pt_price(mid + sign * (0.001 + step_apy), priced);
                        market.send_as(token, now, &id, side, price, size, false);
                    }
                    2 => market.take(token, now, &id, side, size),
                    3 => market.trade(now, side, mid - sign * (0.001 + step_apy), size),
                    _ => {
                        if random.below(3) == 0 {
                            priced = now;
                        }
                        let changed = random.below(3) as usize;
                        sides[random.below(2) as usize][changed] = quantity(&mut random);
                        let [bids, asks] = [0, 1].map(|i| {
                            let sign = if i == 0 { 1.0 } else { -1.0 };
                            [0, 1, 2].map(|level| {
                                let apy = mid + sign * (0.001 + level as f64 * 0.000_5);
                                (apy, sides[i][level])
                            })
                        });
                        for token in [PT, YT] {
                            market.show_on(token, (now, priced), &bids, &asks);
                        }
                    }
                }
                market.0.advance_to(now);
                fills.push(market.filled());
            }
            fills
        };
        let on_pt = run(0);
        filled += on_pt.iter().flatten().count();
        for tokens in [1, 2] {
            for (step, (a, b)) in on_pt.iter().zip(&run(tokens)).enumerate() {
                let same = a.len() == b.len()
                    && a.iter()
                        .zip(b)
                        .all(|(a, b)| a.0 == b.0 && (a.1 - b.1).abs() < 1e-6);
                assert!(
                    same,
                    "seed {seed} step {step} on {tokens}: {a:?}, not {b:?}"
                );
            }
        }
    }
    assert!(filled > 500, "only {filled} fills");
}
