//! What a `PENDLELOB` simulator reports about the orders in range for Pendle's
//! maker rewards.

use super::*;

const PT: &str = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";
const YT: &str = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8";
const EXPIRY: Timestamp = 1_799_884_800_000_000_000;
const SEC: Timestamp = 1_000_000_000;
const DAY: Timestamp = 86_400 * SEC;
/// A tenth of a year before maturity.
const T: Timestamp = EXPIRY - 73 * DAY / 2;

/// The `PT` price of an implied APY at `T`.
fn pt_price(apy: f64) -> f64 {
    libm::pow(1.0 + apy, -0.1)
}

fn ranges(at: Timestamp) -> RewardRanges {
    RewardRanges {
        at,
        long: 0.07..=0.08,
        short: 0.06..=0.09,
    }
}

/// A simulator that samples once a second from `T`, over a 10% wide book.
fn metered(instrument: &str, samples: u64) -> OrderBookExchangeSimulator {
    let mut sim = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_fees(monte_execution::FeeBps::new(0.0, 5.0).unwrap()),
    );
    sim.meter_rewards((0..samples).map(|i| ranges(T + i * SEC)).collect());
    let (low, high) = (pt_price(0.12), pt_price(0.02));
    let (bid, ask) = if instrument == YT {
        (1.0 - high, 1.0 - low)
    } else {
        (low, high)
    };
    sim.on_book_snapshot(&BookSnapshot {
        instrument: instrument.into(),
        timestamp: T - SEC,
        bids: vec![monte_core::BookLevel::new(bid, 1_000.0).into()],
        asks: vec![monte_core::BookLevel::new(ask, 1_000.0).into()],
        curves: None,
    });
    sim
}

fn rest(sim: &mut OrderBookExchangeSimulator, at: Timestamp, id: &str, side: Side, price: f64) {
    let instrument = sim.instrument().clone();
    let mut request = submit_request(id, instrument, side);
    request.timestamp = at;
    request.price = price;
    request.quantity = 200.0;
    request.post_only = true;
    sim.submit(request).unwrap();
}

fn assert_close(actual: QualifyingOrders, notional: f64, capital: f64) {
    assert!(
        (actual.notional - notional).abs() < 1e-6 && (actual.capital - capital).abs() < 1e-6,
        "{actual:?}, not {notional} and {capital}"
    );
}

#[test]
fn a_pt_order_and_the_yt_order_on_the_same_side_share_notional_but_not_capital() {
    let price = pt_price(0.075);
    // Selling PT and buying YT both quote the long yield side.
    for (instrument, side, price_of_order, long) in [
        (PT, Side::Sell, price, true),
        (PT, Side::Buy, price, false),
        (YT, Side::Buy, 1.0 - price, true),
        (YT, Side::Sell, 1.0 - price, false),
    ] {
        let mut sim = metered(instrument, 1);
        rest(&mut sim, T - 1, "ours", side, price_of_order);
        sim.advance_to(T);
        let [sample] = sim.reward_samples() else {
            panic!("one sample");
        };
        let (paid, other) = if long {
            (sample.long, sample.short)
        } else {
            (sample.short, sample.long)
        };
        assert_close(paid, 200.0 * price, 200.0 * price_of_order);
        assert_eq!(other, QualifyingOrders::default());
    }
}

#[test]
fn each_side_has_its_own_range() {
    // 8.5% is in range for makers who buy PT, not for those who sell it.
    for (side, pays) in [(Side::Sell, false), (Side::Buy, true)] {
        let mut sim = metered(PT, 1);
        rest(&mut sim, T - 1, "ours", side, pt_price(0.085));
        sim.advance_to(T);
        let sample = sim.reward_samples()[0];
        assert_eq!(sample.long, QualifyingOrders::default());
        assert_eq!(sample.short.notional > 0.0, pays);
    }
}

#[test]
fn the_others_are_the_recorded_levels_up_to_the_edge_of_each_range() {
    // Level labels are rounded away from our prices: down for makers who sell
    // PT, up for those who buy it. So 6.9995% can be shown as 6.999%.
    let level = |apy: f64, size: f64| monte_core::BookLevel::new(pt_price(apy), size).into();
    for instrument in [PT, YT] {
        let mut sim = metered(instrument, 1);
        let mut bids: Vec<FeedBookLevel> = vec![
            level(0.080, 1.0),
            level(0.090004, 10.0), // shown at 9.001%, the last in range
            level(0.09002, 100.0),
        ];
        let mut asks: Vec<FeedBookLevel> = vec![
            level(0.075, 2.0),
            level(0.069996, 20.0), // shown at 6.999%, the last in range
            level(0.06998, 200.0),
        ];
        if instrument == YT {
            for level in bids.iter_mut().chain(&mut asks) {
                *level = monte_core::BookLevel::new(1.0 - level.price, level.quantity()).into();
            }
            std::mem::swap(&mut bids, &mut asks);
        }
        sim.on_book_snapshot(&BookSnapshot {
            instrument: instrument.into(),
            timestamp: T - 1,
            bids,
            asks,
            curves: None,
        });
        // Ours do not count among the others.
        let ours = if instrument == YT {
            1.0 - pt_price(0.075)
        } else {
            pt_price(0.075)
        };
        rest(&mut sim, T - 1, "ours", Side::Sell, ours);
        sim.advance_to(T);
        let sample = sim.reward_samples()[0];
        let long = 2.0 * pt_price(0.075) + 20.0 * pt_price(0.07);
        let short = pt_price(0.08) + 10.0 * pt_price(0.09);
        assert!((sample.long.others - long).abs() < 1e-3, "{sample:?}");
        assert!((sample.short.others - short).abs() < 1e-3, "{sample:?}");
        assert_eq!(sample.long.notional > 0.0, instrument == PT);
        assert_eq!(sample.short.notional > 0.0, instrument == YT);
    }
}

#[test]
fn nothing_is_earned_before_the_first_book() {
    let mut sim = OrderBookExchangeSimulator::new(PT, OrderBookExchangeSimulatorConfig::new(0, 0));
    sim.meter_rewards([ranges(T)].into());
    rest(&mut sim, T - 1, "ours", Side::Sell, pt_price(0.075));
    sim.advance_to(T);
    assert_eq!(sim.reward_samples(), [RewardSample::default()]);
}

#[test]
fn a_sample_counts_only_what_rests_at_its_time() {
    let price = pt_price(0.075);
    let mut sim = metered(PT, 4);
    // Submitted after the first sample, filled in part after the second and
    // canceled after the third, all before the simulator advances again.
    rest(&mut sim, T + SEC / 2, "ours", Side::Sell, price);
    sim.advance_to(T + 3 * SEC / 2);
    sim.on_trade_update(
        &InstrumentId::from(PT),
        &TradeUpdate::new(T + 3 * SEC / 2, Side::Buy, price, 50.0),
    );
    sim.cancel_order(T + 5 * SEC / 2, GenericCancel::new("ours", None))
        .unwrap();
    sim.advance_to(T + 10 * SEC);

    let notional: Vec<_> = sim
        .reward_samples()
        .iter()
        .map(|sample| sample.long.notional.round())
        .collect();
    let full = (200.0 * price).round();
    assert_eq!(notional, [0.0, full, (150.0 * price).round(), 0.0]);
}

#[test]
fn what_trades_and_our_own_iocs_took_no_longer_competes() {
    let price = pt_price(0.075);
    let books = |sim: &mut OrderBookExchangeSimulator, at: Timestamp, size: f64| {
        sim.on_book_snapshot(&BookSnapshot {
            instrument: PT.into(),
            timestamp: at,
            bids: vec![monte_core::BookLevel::new(pt_price(0.12), 1_000.0).into()],
            asks: vec![monte_core::BookLevel::new(price, size).into()],
            curves: None,
        });
    };
    let others = |sim: &OrderBookExchangeSimulator| -> Vec<f64> {
        sim.reward_samples()
            .iter()
            .map(|sample| (sample.long.others / price).round())
            .collect()
    };
    let take = |sim: &mut OrderBookExchangeSimulator, at: Timestamp| {
        let mut request = submit_request("ioc", PT, Side::Buy);
        request.timestamp = at;
        request.order_type = OrderType::Ioc;
        request.time_in_force = TimeInForce::Ioc;
        request.price = price + 1e-4;
        request.quantity = 90.0;
        sim.submit(request).unwrap();
    };

    // The recorded book never shows our IOC, so what it took stays gone, until
    // the level shrinks below it.
    let mut sim = metered(PT, 4);
    books(&mut sim, T - 10, 100.0);
    take(&mut sim, T + 1);
    books(&mut sim, T + SEC + 1, 100.0);
    sim.advance_to(T + 2 * SEC);
    books(&mut sim, T + 2 * SEC + 1, 40.0);
    books(&mut sim, T + 2 * SEC + 2, 100.0);
    sim.advance_to(T + 3 * SEC);
    assert_eq!(others(&sim), [100.0, 10.0, 10.0, 60.0]);

    // A trade is gone until the book shows it.
    let mut sim = metered(PT, 3);
    books(&mut sim, T - 10, 100.0);
    sim.advance_to(T);
    sim.on_trade_update(
        &InstrumentId::from(PT),
        &TradeUpdate::new(T + 1, Side::Buy, price, 90.0),
    );
    sim.advance_to(T + SEC);
    books(&mut sim, T + SEC + 1, 25.0);
    sim.advance_to(T + 2 * SEC);
    assert_eq!(others(&sim), [100.0, 10.0, 25.0]);
}
