use super::*;
use crate::clmm::{ClmmMarket, Fees};
use monte_core::{ActorId, InternalOrderId, OrderType, TimeInForce};
use monte_engine::{LevelUpdate, MarketDataUpdatePayload};
use monte_execution::{ExecutionVenue, Gateway, OrderEvent, SubmitOrderRequest};
use monte_feed::CurveRange;
use monte_simulator::{OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig};
use num_bigint::BigUint;

/// MON/USDC 0.05% on Uniswap v4, as resolved on mainnet.
pub(crate) fn mon_usdc() -> ClmmMarket {
    ClmmMarket {
        instrument: "UNIV4.143.MONUSDC_500".to_owned(),
        base_decimals: 18,
        quote_decimals: 6,
        fees: Fees::Univ4 { lp_fee: 500 },
        tick_spacing: 10,
        inverted: false,
    }
}

/// The price a quarter of the way into `tick`.
fn price_in(tick: i32) -> BigUint {
    let lower = sqrt_price_x96_at_tick(tick);
    let upper = sqrt_price_x96_at_tick(tick + 1);
    &lower + (upper - &lower) / 4u32
}

/// A pool at `tick` with `liquidity` over `-324_000..-322_000` and nothing
/// else.
fn pool_at(tick: i32, liquidity: u128) -> PoolState {
    let mut pool = PoolState {
        sqrt_price_x96: price_in(tick),
        tick,
        liquidity: 0,
        protocol_fee: 0,
        dynamic_fee_pips: None,
        unstaked_fee_pips: None,
        net: BTreeMap::new(),
    };
    pool.modify(-324_000, -322_000, liquidity as i128).unwrap();
    pool
}

const L: u128 = 6_000_000_000_000_000_000;
const TICK: i32 = -323_000;

fn ctx(block: u64, log: u64) -> EventContext {
    EventContext {
        timestamp_ns: block * 1_000,
        block_number: block,
        transaction_index: 0,
        log_index: log,
        transaction_hash: format!("0x{block:064x}"),
    }
}

fn book() -> PoolBook {
    PoolBook::new(mon_usdc(), pool_at(TICK, L)).unwrap()
}

fn swap_to(tick: i32, amount0: i128, amount1: i128) -> PoolChange {
    PoolChange::Swap {
        fee_pips: None,
        amount0,
        amount1,
        sqrt_price_x96: price_in(tick),
        liquidity: L,
        tick,
    }
}

fn level_changes(updates: &[MarketDataUpdate]) -> Vec<BookUpdate> {
    updates
        .iter()
        .filter_map(MarketDataUpdate::as_multi_level_book_update)
        .flat_map(|update| update.updates.clone())
        .collect()
}

fn best(levels: &Levels, side: Side) -> Level {
    *match side {
        Side::Buy => levels.values().next_back(),
        Side::Sell => levels.values().next(),
    }
    .unwrap()
}

#[test]
fn the_book_shows_each_tick_within_its_depth() {
    let book = book();
    // 500 ticks below plus the one the price is in, and the same above.
    assert_eq!(book.bids().len(), 501);
    assert_eq!(book.asks().len(), 501);
    assert_eq!(*book.bids().keys().next().unwrap(), TICK - 500);
    assert_eq!(*book.asks().keys().next_back().unwrap(), TICK + 500);
}

#[test]
fn the_touch_straddles_the_pool_price() {
    let book = book();
    let pool_price = sqrt_price(&book.pool().sqrt_price_x96).powi(2) * 1e12;
    let bid = best(book.bids(), Side::Buy);
    let ask = best(book.asks(), Side::Sell);
    assert!(bid.price < ask.price);
    let bps = |price: f64| (price / pool_price - 1.0) * 1e4;
    // Fee 5 bps; the price is a quarter of the way into a 1 bp tick.
    assert!((-0.3..-0.2).contains(&bps(bid.price)), "{}", bps(bid.price));
    assert!((0.7..0.8).contains(&bps(ask.price)), "{}", bps(ask.price));
}

/// What the asks add up to is what the pool sells moving its price over
/// them; the bids, what it buys plus the seller's fee.
#[test]
fn levels_hold_what_the_curve_trades() {
    let book = book();
    let price = sqrt_price(&book.pool().sqrt_price_x96);
    let lower = sqrt_price(&sqrt_price_x96_at_tick(TICK - 500));
    let upper = sqrt_price(&sqrt_price_x96_at_tick(TICK + 501));
    let asks: f64 = book.asks().values().map(|level| level.quantity).sum();
    let bids: f64 = book.bids().values().map(|level| level.quantity).sum();
    let expect_asks = amount0(L as f64, price, upper) / 1e18;
    let expect_bids = amount0(L as f64, lower, price) / 1e18 / 0.9995;
    assert!(
        (asks / expect_asks - 1.0).abs() < 1e-9,
        "{asks} {expect_asks}"
    );
    assert!(
        (bids / expect_bids - 1.0).abs() < 1e-9,
        "{bids} {expect_bids}"
    );
    // At the mainnet pool's liquidity and MON ≈ $0.0092, a basis point holds
    // about 3,100 MON: L * 0.00005 / sqrt(price).
    let one_tick = book.asks()[&(TICK + 1)].quantity;
    assert!((3_000.0..3_200.0).contains(&one_tick), "{one_tick}");
}

#[test]
fn levels_get_worse_away_from_the_touch() {
    let book = book();
    let bids: Vec<f64> = book.bids().values().map(|level| level.price).collect();
    let asks: Vec<f64> = book.asks().values().map(|level| level.price).collect();
    assert!(bids.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(asks.windows(2).all(|pair| pair[0] < pair[1]));
}

/// A swap within the tick changes only that tick's bid and ask, after its
/// trade.
#[test]
fn a_swap_within_a_tick_changes_its_two_levels() {
    let mut book = book();
    let mut event = swap_to(TICK, 1_000_000_000_000_000_000_000, -9_100_000);
    let PoolChange::Swap { sqrt_price_x96, .. } = &mut event else {
        unreachable!()
    };
    *sqrt_price_x96 += 1_000_000_000u64;
    let updates = book.apply(&event, &ctx(1, 0)).unwrap();
    let trade = updates[0].as_trade_update().unwrap();
    assert_eq!(trade.side, Side::Buy);
    assert_eq!(trade.size, 1_000.0);
    assert!((trade.price - 0.0091 * 0.9995).abs() < 1e-12);
    let changes = level_changes(&updates);
    assert_eq!(changes.len(), 2, "{changes:?}");
    assert_eq!(changes[0].side, Side::Buy);
    assert_eq!(changes[1].side, Side::Sell);
    // The bid grew and the ask shrank, at unchanged prices.
    assert!(changes[0].qty_after > changes[0].qty_before);
    assert!(changes[1].qty_after < changes[1].qty_before);
    assert_eq!(
        changes[0].blockchain_attrs.as_ref().unwrap().block_number,
        1
    );
}

/// Crossing ticks moves them from one side to the other, and the window's
/// edges along with it.
#[test]
fn a_swap_across_ticks_moves_them_to_the_other_side() {
    let mut book = book();
    let updates = book.apply(&swap_to(TICK + 3, 1, -1), &ctx(1, 0)).unwrap();
    let changes = level_changes(&updates);
    let bids: Vec<_> = changes
        .iter()
        .filter(|change| change.side == Side::Buy)
        .collect();
    let asks: Vec<_> = changes
        .iter()
        .filter(|change| change.side == Side::Sell)
        .collect();
    // Bids: ticks TICK..=TICK+3 change or appear; three fall off the bottom.
    assert_eq!(bids.len(), 4 + 3, "{bids:?}");
    // Asks: ticks TICK..TICK+3 empty and TICK+3 shrinks; three appear on top.
    assert_eq!(asks.len(), 4 + 3, "{asks:?}");
    assert_eq!(book.bids().len(), 501);
    assert!(best(book.bids(), Side::Buy).price < best(book.asks(), Side::Sell).price);
    // Listed best first.
    assert!(bids.windows(2).all(|pair| pair[0].price > pair[1].price));
    assert!(asks.windows(2).all(|pair| pair[0].price < pair[1].price));
}

#[test]
fn a_sell_prints_a_sell() {
    let mut book = book();
    let updates = book
        .apply(
            &swap_to(TICK - 1, -2_000_000_000_000_000_000, 18_000),
            &ctx(1, 0),
        )
        .unwrap();
    let trade = updates[0].as_trade_update().unwrap();
    assert_eq!((trade.side, trade.size), (Side::Sell, 2.0));
    assert!((trade.price - 0.009 / 0.9995).abs() < 1e-12);
}

#[test]
fn liquidity_added_in_range_changes_only_its_ticks() {
    let mut book = book();
    let event = PoolChange::Liquidity {
        lower: TICK - 20,
        upper: TICK + 20,
        delta: 1_000_000_000_000_000_000,
    };
    let updates = book.apply(&event, &ctx(1, 0)).unwrap();
    let changes = level_changes(&updates);
    // 20 ticks below, the price's tick on both sides, 19 above.
    assert_eq!(changes.len(), 20 + 2 + 19, "{}", changes.len());
    assert!(
        changes
            .iter()
            .all(|change| change.qty_after > change.qty_before)
    );
    assert_eq!(book.pool().liquidity, L + 1_000_000_000_000_000_000);
}

#[test]
fn liquidity_outside_the_depth_changes_nothing_shown() {
    let mut book = book();
    let event = PoolChange::Liquidity {
        lower: TICK + 600,
        upper: TICK + 700,
        delta: 1_000_000_000_000_000_000,
    };
    assert!(book.apply(&event, &ctx(1, 0)).unwrap().is_empty());
    assert_eq!(book.pool().net.len(), 4);
}

#[test]
fn protocol_fees_change_directional_costs_without_moving_prices() {
    let mut book = book();
    let before = best(book.bids(), Side::Buy).price;
    let event = PoolChange::ProtocolFee((250 << 12) | 125);
    let changes = level_changes(&book.apply(&event, &ctx(1, 0)).unwrap());
    assert_eq!(changes.len(), 2 * 501);
    assert_eq!(best(book.bids(), Side::Buy).price, before);
    assert_eq!(best(book.bids(), Side::Buy).curve.swap_fee_pips, Some(625));
    assert_eq!(best(book.asks(), Side::Sell).curve.swap_fee_pips, Some(750));
}

#[test]
fn the_snapshot_lists_best_first() {
    let book = book();
    let snapshot = book.book_snapshot(7);
    assert_eq!(snapshot.timestamp, 7);
    assert_eq!(snapshot.bids.len(), 501);
    assert_eq!(snapshot.bids[0].price, best(book.bids(), Side::Buy).price);
    assert_eq!(snapshot.asks[0].price, best(book.asks(), Side::Sell).price);
    assert!(snapshot.bids[0].price > snapshot.bids[1].price);
}

/// Applying a batch of changes to the snapshot gives the next snapshot, as
/// a consumer's feed would.
#[test]
fn changes_take_one_snapshot_to_the_next() {
    let mut book = book();
    let seed = book.book_snapshot(0);
    let mut feed = monte_feed::Feed::from_levels("UNIV4.143.MONUSDC_500", seed.bids, seed.asks)
        .with_curves(seed.curves.as_deref());
    for (block, event) in [
        swap_to(TICK + 7, 5, -1),
        swap_to(TICK - 4, -5, 1),
        PoolChange::Liquidity {
            lower: TICK - 30,
            upper: TICK - 10,
            delta: 3_000_000_000_000_000_000,
        },
        PoolChange::ProtocolFee(200),
    ]
    .iter()
    .enumerate()
    {
        for update in book.apply(event, &ctx(block as u64 + 1, 0)).unwrap() {
            if let MarketDataUpdatePayload::Level(level) = update.payload {
                let LevelUpdate::MultiLevelBookUpdate(mut batch) = level else {
                    panic!("expected a multi-level update");
                };
                feed.apply_multi_level_book_update(&mut batch);
            }
        }
        // Price, quantity, and curve range: a feed holds the same levels the
        // recorder drew, ranges included, as a feed seeded from the drawn
        // book's snapshot does.
        let snapshot = book.book_snapshot(0);
        let expected =
            monte_feed::Feed::from_levels("UNIV4.143.MONUSDC_500", snapshot.bids, snapshot.asks)
                .with_curves(snapshot.curves.as_deref());
        let levels = |levels: &std::collections::VecDeque<FeedBookLevel>,
                      curves: &monte_feed::CurveTable|
         -> Vec<(f64, f64, Option<CurveRange>)> {
            levels
                .iter()
                .map(|level| (level.price, level.quantity(), curves.get(level.price)))
                .collect()
        };
        let bids = levels(feed.buy_book().levels(), feed.buy_book().curves());
        let asks = levels(feed.sell_book().levels(), feed.sell_book().curves());
        assert_eq!(
            bids,
            levels(expected.buy_book().levels(), expected.buy_book().curves()),
            "bids after {event:?}"
        );
        assert_eq!(
            asks,
            levels(expected.sell_book().levels(), expected.sell_book().curves()),
            "asks after {event:?}"
        );
        assert!(bids.iter().chain(&asks).all(|level| level.2.is_some()));
    }
}

/// Both sides of the touch start at the pool's price: the near edge of the
/// tick the price is in, which no level price shows.
#[test]
fn the_touch_starts_at_the_pools_price() {
    let book = book();
    let pool_price = sqrt_price(&book.pool().sqrt_price_x96).powi(2) * 1e12;
    let bid = best(book.bids(), Side::Buy);
    let ask = best(book.asks(), Side::Sell);
    assert!((bid.curve.near_price / pool_price - 1.0).abs() < 1e-12);
    assert!((ask.curve.near_price / pool_price - 1.0).abs() < 1e-12);
    // Further out, each level starts where the one before it ended.
    let asks: Vec<Level> = book.asks().values().copied().collect();
    assert!(
        asks.windows(2)
            .all(|pair| (pair[1].curve.near_price / pair[0].curve.far_price - 1.0).abs() < 1e-12)
    );
}

/// Walking the levels' curve ranges prices a buy across several ticks as
/// the pool would: `L * (sqrt(end) - sqrt(start))` before fees.
#[test]
fn curve_ranges_price_a_buy_exactly() {
    let book = book();
    let asks: Vec<Level> = book.asks().values().copied().collect();
    // Three and a half levels' worth.
    let quantity: f64 =
        asks[..3].iter().map(|level| level.quantity).sum::<f64>() + asks[3].quantity / 2.0;
    let mut left = quantity;
    let mut walked = 0.0;
    for level in &asks {
        let take = left.min(level.quantity);
        walked += level
            .curve
            .notional_for_quantity(Side::Sell, level.price, level.quantity, take);
        left -= take;
        if left <= 0.0 {
            break;
        }
    }
    // The pool's own answer, in raw units: base out moves 1/sqrt(price) by
    // quantity / L, and the quote in is L times the change in sqrt(price).
    let start = sqrt_price(&book.pool().sqrt_price_x96);
    let end = 1.0 / (1.0 / start - quantity * 1e18 / L as f64);
    let exact = L as f64 * (end - start) / 1e6;
    assert!((walked / exact - 1.0).abs() < 1e-9, "{walked} {exact}");
    // The book's prices alone overstate it.
    let flat: f64 = asks[..3]
        .iter()
        .map(|level| level.quantity * level.price)
        .sum::<f64>()
        + asks[3].quantity / 2.0 * asks[3].price;
    assert!(flat > walked);
}

#[test]
fn a_swap_to_min_tick_does_not_panic() {
    let mut book = book();
    let event = PoolChange::Swap {
        fee_pips: None,
        amount0: -1,
        amount1: 1,
        sqrt_price_x96: sqrt_price_x96_at_tick(MIN_TICK),
        liquidity: 0,
        tick: MIN_TICK,
    };
    book.apply(&event, &ctx(1, 0)).unwrap();
    assert!(book.bids().is_empty());
    assert!(book.asks().is_empty());

    // Also exercise level and curve construction with active liquidity at MIN_TICK.
    let add = PoolChange::Liquidity {
        lower: MIN_TICK,
        upper: MIN_TICK + 10,
        delta: L as i128,
    };
    book.apply(&add, &ctx(2, 0)).unwrap();
    assert!(book.bids().is_empty());
    assert_eq!(book.asks().len(), 10);
    assert_eq!(*book.asks().keys().next().unwrap(), MIN_TICK);
    assert!(book.asks().values().all(|level| level.price.is_finite()
        && level.quantity.is_finite()
        && level.quantity > 0.0));
}

#[test]
fn a_swap_to_max_tick_minus_one_does_not_panic() {
    let mut book = book();
    let event = PoolChange::Swap {
        fee_pips: None,
        amount0: 1,
        amount1: -1,
        sqrt_price_x96: price_in(MAX_TICK - 1),
        liquidity: 0,
        tick: MAX_TICK - 1,
    };
    book.apply(&event, &ctx(1, 0)).unwrap();
    assert!(book.bids().is_empty());
    assert!(book.asks().is_empty());
}

/// MON/USDC drawn as if `currency1` (USDC) were the named base.
fn inverted_book() -> PoolBook {
    let mut market = mon_usdc();
    market.inverted = true;
    PoolBook::new(market, pool_at(TICK, L)).unwrap()
}

/// An inverted pool's snapshot is best first on both sides, as serialized:
/// bids by falling price, asks by rising price, and the book does not cross.
#[test]
fn an_inverted_snapshot_lists_best_first() {
    let snapshot = inverted_book().book_snapshot(7);
    assert!(snapshot.bids.len() > 100 && snapshot.asks.len() > 100);
    assert!(snapshot.bids.windows(2).all(|w| w[0].price > w[1].price));
    assert!(snapshot.asks.windows(2).all(|w| w[0].price < w[1].price));
    assert!(snapshot.bids[0].price < snapshot.asks[0].price);
    let curves = snapshot.curves.as_deref().unwrap();
    assert!(curves.bids.windows(2).all(|w| w[0].price > w[1].price));
    assert!(curves.asks.windows(2).all(|w| w[0].price < w[1].price));
    // The touch is the straight book's touch, inverted.
    let straight = book().book_snapshot(7);
    assert!((snapshot.asks[0].price * straight.bids[0].price - 1.0).abs() < 1e-12);
    assert!((snapshot.bids[0].price * straight.asks[0].price - 1.0).abs() < 1e-12);
}

/// Each inverted level holds the `currency1` the pool trades over its tick,
/// from the pool's own math, not from the level's price: a straight bid's
/// tick becomes an ask holding `L * (sqrt_upper - sqrt_lower)` with no fee,
/// a straight ask's tick becomes a bid holding that grossed up by the fee.
#[test]
fn inverted_levels_hold_the_currency1_the_pool_trades() {
    let book = inverted_book();
    let keep = 0.9995;
    for tick in [TICK - 40, TICK - 3, TICK + 3, TICK + 40] {
        let lower = sqrt_price(&sqrt_price_x96_at_tick(tick));
        let upper = sqrt_price(&sqrt_price_x96_at_tick(tick + 1));
        let amount1 = L as f64 * (upper - lower) / 1e6;
        let (level, expected) = if tick < TICK {
            (book.asks()[&-tick], amount1)
        } else {
            (book.bids()[&-tick], amount1 / keep)
        };
        assert!(
            (level.quantity / expected - 1.0).abs() < 1e-9,
            "tick {tick}: {} vs {expected}",
            level.quantity
        );
    }
}

/// Walking the inverted asks' curve ranges prices a buy of `currency1` as
/// the pool would: base out moves sqrt(price) down by `quantity / L`, and
/// the `currency0` in is `L * (1/end - 1/start)` before fees.
#[test]
fn inverted_curve_ranges_price_a_buy_exactly() {
    let book = inverted_book();
    let asks: Vec<Level> = book.asks().values().copied().collect();
    assert!(asks.windows(2).all(|w| w[0].price < w[1].price));
    let quantity: f64 =
        asks[..3].iter().map(|level| level.quantity).sum::<f64>() + asks[3].quantity / 2.0;
    let mut left = quantity;
    let mut walked = 0.0;
    for level in &asks {
        let take = left.min(level.quantity);
        walked += level
            .curve
            .notional_for_quantity(Side::Sell, level.price, level.quantity, take);
        left -= take;
        if left <= 0.0 {
            break;
        }
    }
    let start = sqrt_price(&book.pool().sqrt_price_x96);
    let end = start - quantity * 1e6 / L as f64;
    let exact = L as f64 * (1.0 / end - 1.0 / start) / 1e18;
    assert!((walked / exact - 1.0).abs() < 1e-8, "{walked} {exact}");
}

/// Applying an inverted book's changes to its snapshot gives the next
/// snapshot, as a consumer's feed would.
#[test]
fn inverted_changes_take_one_snapshot_to_the_next() {
    let mut book = inverted_book();
    let seed = book.book_snapshot(0);
    let mut feed = monte_feed::Feed::from_levels("UNIV4.143.USDCMON_500", seed.bids, seed.asks)
        .with_curves(seed.curves.as_deref());
    for (block, event) in [swap_to(TICK + 7, 5, -1), swap_to(TICK - 4, -5, 1)]
        .iter()
        .enumerate()
    {
        let updates = book.apply(event, &ctx(block as u64 + 1, 0)).unwrap();
        // Each side's changes arrive best first: bids by falling price, asks
        // by rising price.
        let changes = level_changes(&updates);
        let prices = |side: Side| -> Vec<f64> {
            changes
                .iter()
                .filter(|change| change.side == side)
                .map(|change| change.price)
                .collect()
        };
        let (bids, asks) = (prices(Side::Buy), prices(Side::Sell));
        assert!(bids.len() > 1 && asks.len() > 1, "{changes:?}");
        assert!(bids.windows(2).all(|w| w[0] > w[1]), "bids {bids:?}");
        assert!(asks.windows(2).all(|w| w[0] < w[1]), "asks {asks:?}");
        for update in updates {
            if let MarketDataUpdatePayload::Level(level) = update.payload {
                let LevelUpdate::MultiLevelBookUpdate(mut batch) = level else {
                    panic!("expected a multi-level update");
                };
                feed.apply_multi_level_book_update(&mut batch);
            }
        }
        let snapshot = book.book_snapshot(0);
        let expected =
            monte_feed::Feed::from_levels("UNIV4.143.USDCMON_500", snapshot.bids, snapshot.asks);
        let prices = |levels: &std::collections::VecDeque<FeedBookLevel>| -> Vec<(f64, f64)> {
            levels
                .iter()
                .map(|level| (level.price, level.quantity()))
                .collect()
        };
        assert_eq!(
            prices(feed.buy_book().levels()),
            prices(expected.buy_book().levels()),
            "bids after {event:?}"
        );
        assert_eq!(
            prices(feed.sell_book().levels()),
            prices(expected.sell_book().levels()),
            "asks after {event:?}"
        );
    }
}

/// An inverted swap prints from the named base's side: the swapper who got
/// `currency1` bought. Its size is `|amount1|` in `currency1` units and its
/// price `|amount0| / |amount1|`, both scaled by their own decimals.
#[test]
fn an_inverted_swap_prints_in_currency1() {
    let mut book = inverted_book();
    // Paid 9.1 USDC (currency1) for 1,000 MON (currency0): sold the base.
    let updates = book
        .apply(
            &swap_to(TICK + 1, 1_000_000_000_000_000_000_000, -9_100_000),
            &ctx(1, 0),
        )
        .unwrap();
    let trade = updates[0].as_trade_update().unwrap();
    assert_eq!((trade.side, trade.size), (Side::Sell, 9.1));
    assert!(
        (trade.price / (1_000.0 / 9.1 / 0.9995) - 1.0).abs() < 1e-12,
        "{}",
        trade.price
    );
    // Paid 2 MON for 0.018 USDC: bought the base.
    let updates = book
        .apply(
            &swap_to(TICK - 1, -2_000_000_000_000_000_000, 18_000),
            &ctx(2, 0),
        )
        .unwrap();
    let trade = updates[0].as_trade_update().unwrap();
    assert_eq!((trade.side, trade.size), (Side::Buy, 0.018));
    assert!(
        (trade.price / (2.0 / 0.018 * 0.9995) - 1.0).abs() < 1e-12,
        "{}",
        trade.price
    );
}

/// A direction whose LP and protocol fees add up to the whole input trades
/// nothing, so its side shows no levels; the other side stays finite.
#[test]
fn a_fee_that_takes_the_whole_input_empties_its_side() {
    let lp_fee = 999_999;
    // A one-pip protocol fee zero for one (low 12 bits) or one for zero.
    for (protocol_fee, selling_currency0_blocked) in [(1, true), (1 << 12, false)] {
        for inverted in [false, true] {
            let market = ClmmMarket {
                fees: Fees::Univ4 { lp_fee },
                inverted,
                ..mon_usdc()
            };
            let mut pool = pool_at(TICK, L);
            pool.protocol_fee = protocol_fee;
            let book = PoolBook::new(market, pool).unwrap();
            // Selling currency0 straight is a bid; inverted, buying currency1
            // is an ask.
            let (blocked, open) = match (selling_currency0_blocked, inverted) {
                (true, false) | (false, true) => (book.bids(), book.asks()),
                (true, true) | (false, false) => (book.asks(), book.bids()),
            };
            assert!(blocked.is_empty(), "{protocol_fee} inverted={inverted}");
            assert_eq!(open.len(), 501, "{protocol_fee} inverted={inverted}");
            assert!(open.values().all(|level| level.price.is_finite()
                && level.price > 0.0
                && level.quantity.is_finite()
                && level.quantity > 0.0));
            let snapshot = book.book_snapshot(0);
            assert!(
                snapshot
                    .bids
                    .iter()
                    .chain(&snapshot.asks)
                    .all(|level| level.price.is_finite() && level.quantity().is_finite())
            );
        }
    }
}

#[test]
fn a_slipstream_fee_changes_costs_without_moving_prices() {
    let market = ClmmMarket {
        instrument: "SLIPSTREAM.99901.KNTQHYPE_200".to_owned(),
        fees: Fees::Slipstream { default_fee: 2168 },
        inverted: true,
        ..mon_usdc()
    };
    let mut pool = pool_at(TICK, L);
    pool.dynamic_fee_pips = Some(2168);
    let mut book = PoolBook::new(market, pool).unwrap();
    let touch = |book: &PoolBook| (best(book.bids(), Side::Buy), best(book.asks(), Side::Sell));
    let (bid_before, ask_before) = touch(&book);
    assert!(bid_before.price < ask_before.price);
    assert_eq!(ask_before.curve.swap_fee_pips, Some(2168));

    // A new fee leaves prices alone and emits every level's new cost.
    let update = book
        .set_dynamic_fee_pips(Some(500), 123_456, 77)
        .unwrap()
        .expect("changing fee must emit MultiLevelBookUpdate");
    let (bid, ask) = touch(&book);
    assert_eq!((bid.price, ask.price), (bid_before.price, ask_before.price));
    assert_eq!((bid.curve.swap_fee_pips, ask.curve.swap_fee_pips), (Some(500), Some(500)));
    // A seller's fee comes out of the base sold, so it sizes the bid.
    let sold = bid.quantity / bid_before.quantity;
    assert!((sold / ((1.0 - 2168e-6) / (1.0 - 500e-6)) - 1.0).abs() < 1e-12, "{sold}");
    assert_eq!(ask.quantity, ask_before.quantity);
    let diff_count = match &update.payload {
        monte_engine::MarketDataUpdatePayload::Level(monte_engine::LevelUpdate::MultiLevelBookUpdate(multi)) => {
            assert_eq!(multi.timestamp, 123_456);
            assert!(multi.updates.iter().all(|u| {
                u.blockchain_attrs
                    .as_ref()
                    .is_some_and(|a| a.block_number == 77)
            }));
            multi.updates.len()
        }
        other => panic!("unexpected payload {other:?}"),
    };
    assert!(diff_count > 0);

    // Repeating the same fee produces no diff update.
    assert!(book.set_dynamic_fee_pips(Some(500), 123_999, 78).unwrap().is_none());

    // A pool that is not inverted shows its far edges before the fee too.
    let straight_market = ClmmMarket {
        instrument: "SLIPSTREAM.8453.ETHUSDC_100".to_owned(),
        fees: Fees::Slipstream { default_fee: 100 },
        inverted: false,
        ..mon_usdc()
    };
    let mut straight_pool = pool_at(TICK, L);
    straight_pool.dynamic_fee_pips = Some(1_000);
    let mut straight = PoolBook::new(straight_market, straight_pool).unwrap();
    let bid = straight.bids().values().next_back().unwrap();
    let ask = straight.asks().values().next().unwrap();
    assert_eq!((bid.price, ask.price), (bid.curve.far_price, ask.curve.far_price));

    // Fee >= 1_000_000 empties both sides without failing.
    assert!(straight.set_dynamic_fee_pips(Some(1_000_000), 200, 10).unwrap().is_some());
    assert!(straight.bids().is_empty() && straight.asks().is_empty());

    // An error inside draw() rolls dynamic_fee_pips back cleanly.
    straight.set_dynamic_fee_pips(Some(500), 201, 11).unwrap();
    let corrupt_tick = TICK + 5;
    straight.pool.net.insert(corrupt_tick, -(L as i128) * 10);
    assert!(straight.set_dynamic_fee_pips(Some(2_000), 202, 12).is_err());
    assert_eq!(straight.pool.dynamic_fee_pips, Some(500));
}

/// A Slipstream swap that pays another fee than the last one known: the print
/// is what the curve traded at, and the fee it paid is the book's from then on.
#[test]
fn a_slipstream_swap_shows_the_fee_it_paid() {
    let market = ClmmMarket {
        instrument: "SLIPSTREAM.8453.ETHUSDC_100".to_owned(),
        fees: Fees::Slipstream { default_fee: 100 },
        ..mon_usdc()
    };
    for inverted in [false, true] {
        let mut pool = pool_at(TICK, L);
        pool.dynamic_fee_pips = Some(500);
        let start = sqrt_price(&pool.sqrt_price_x96);
        let end = start * 1.0002;
        let mut book = PoolBook::new(ClmmMarket { inverted, ..market.clone() }, pool).unwrap();
        // A buy of token0 that paid 2,625 pips on the token1 it put in.
        let bought = L as f64 * (1.0 / start - 1.0 / end);
        let net = L as f64 * (end - start);
        let swap = PoolChange::Swap {
            fee_pips: None,
            amount0: bought as i128,
            amount1: -((net / (1.0 - 2_625e-6)) as i128),
            sqrt_price_x96: BigUint::from((end * monte_venues::clmm::math::Q96) as u128),
            liquidity: L,
            tick: TICK + 4,
        };
        let updates = book.apply(&swap, &ctx(1, 0)).unwrap();
        assert_eq!(book.pool().dynamic_fee_pips, Some(2_625));
        assert_eq!(best(book.asks(), Side::Sell).curve.swap_fee_pips, Some(2_625));
        let average = net / bought * 1e12;
        let average = if inverted { 1.0 / average } else { average };
        let print = updates[0].as_trade_update().unwrap().price;
        assert!((print / average - 1.0).abs() < 1e-6, "{print} {average}");
    }
}

/// An order fills at its range's edge as soon as the pool enters the tick
/// beyond it, whatever limit it was snapped from, and never on the print. The
/// simulator and the book must price the edge to the same bit: one rounding
/// step apart, the order waits a tick.
#[test]
fn a_resting_order_fills_at_its_edge_when_the_pool_enters_the_next_tick() {
    // How far inside the edge the limit was submitted, up to three ticks.
    for (offset, print) in [(0.0, false), (3e-4, false), (0.0, true), (3e-4, true)] {
        for inverted in [false, true] {
            for edge in (-323_400..=-322_600).step_by(10) {
                for rises in [true, false] {
                    assert_fills_at_edge(offset, print, inverted, edge, rises);
                }
            }
        }
    }
}

fn assert_fills_at_edge(offset: f64, print: bool, inverted: bool, edge: i32, rises: bool) {
    // The order rests across the edge from the pool.
    let (from, to) = match (rises, print) {
        (true, false) => (edge - 5, edge),
        (false, false) => (edge + 5, edge - 1),
        (true, true) => (edge - 5, edge + 5),
        (false, true) => (edge + 5, edge - 5),
    };
    let mut market = mon_usdc();
    market.inverted = inverted;
    let mut book = PoolBook::new(market, pool_at(from, L)).unwrap();
    // A rising pool price is a rising book price unless inverted.
    let side = if rises ^ inverted { Side::Sell } else { Side::Buy };
    // The displayed level whose far edge is the order's.
    let beside = if rises { edge - 1 } else { edge };
    let key = if inverted { -beside } else { beside };
    let (edge_price, limit) = match side {
        Side::Sell => (book.asks()[&key].price, 1.0 - offset),
        Side::Buy => (book.bids()[&key].price, 1.0 + offset),
    };
    let snapshot = book.book_snapshot(1);
    let mut sim = OrderBookExchangeSimulator::new(
        snapshot.instrument.clone(),
        OrderBookExchangeSimulatorConfig::new(0, 0),
    );
    sim.on_book_snapshot(&snapshot);
    sim.submit(SubmitOrderRequest {
        timestamp: 2,
        internal_order_id: InternalOrderId::from("maker"),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: snapshot.instrument.clone(),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: edge_price * limit,
        quantity: 1.0,
        post_only: true,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(2);
    let label = format!("{side:?} at {edge}, offset={offset} print={print} inverted={inverted}");
    let events = sim.poll_order_events();
    assert!(
        matches!(events.as_slice(), [OrderEvent::Accepted { .. }]),
        "{label}: {events:?}"
    );

    // Zero amounts print no trade, so only the book can fill the order. A
    // print averages three ticks past the edge, before its 5 bps input fee.
    let (amount0, amount1) = if print {
        let base = 1e24;
        let average = 1.0001_f64.powi(if rises { edge + 3 } else { edge - 3 });
        if rises {
            (base as i128, -(base * average / 0.9995) as i128)
        } else {
            (-base as i128, (base * average * 0.9995) as i128)
        }
    } else {
        (0, 0)
    };
    let updates = book.apply(&swap_to(to, amount0, amount1), &ctx(1, 0)).unwrap();
    for update in &updates {
        sim.on_market_data_update(update);
        if update.as_trade_update().is_some() {
            let events = sim.poll_order_events();
            assert!(events.is_empty(), "{label}: {events:?}");
        }
    }
    sim.advance_to(1_000);
    let events = sim.poll_order_events();
    let [OrderEvent::Filled { price, .. }] = events.as_slice() else {
        panic!("{label}: {events:?}");
    };
    assert_eq!(*price, edge_price, "{label}");
}

/// A redraw edits only the ticks an event touches. Check it against drawing
/// the whole book again, over random swaps and liquidity and fee changes.
#[test]
fn redrawing_touched_ticks_matches_drawing_the_whole_book() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |bound: i64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound as u64) as i64
    };
    let mut best_levels_emptied = 0;
    for case in 0..12 {
        let fees = [
            Fees::Univ4 { lp_fee: 500 },
            Fees::Univ3 { fee: 3000 },
            Fees::Slipstream { default_fee: 2168 },
        ][case % 3];
        let market = ClmmMarket {
            fees,
            inverted: case % 2 == 1,
            ..mon_usdc()
        };
        // Half the cases have no liquidity but the positions added below, so
        // removing one can empty the best level.
        let base = if case < 6 { L } else { 0 };
        let mut book = PoolBook::new(market.clone(), pool_at(TICK, base)).unwrap();
        let mut positions: Vec<(i32, i32, i128)> = Vec::new();
        for step in 0..150 {
            let before = PoolBook::new(market.clone(), book.pool().clone()).unwrap();
            let tick = book.pool().tick;
            let change = match random(10) {
                0..=5 => {
                    let reach = [1, 3, 40, 700, 2500][random(5) as usize];
                    let to = (tick as i64 + random(2 * reach + 1) - reach) as i32;
                    // Swapping moves the active liquidity by the nets it crosses.
                    let mut liquidity = book.pool().liquidity as i128;
                    for (at, net) in &book.pool().net {
                        if (tick + 1..=to).contains(at) {
                            liquidity += net;
                        } else if (to + 1..=tick).contains(at) {
                            liquidity -= net;
                        }
                    }
                    let (low, high) = (sqrt_price_x96_at_tick(to), sqrt_price_x96_at_tick(to + 1));
                    // Include both edges: a price there empties one level.
                    let part = random(5) as u32;
                    PoolChange::Swap {
                        fee_pips: None,
                        amount0: 1_000,
                        amount1: -1_000,
                        sqrt_price_x96: &low + (high - &low) * part / 4u32,
                        liquidity: liquidity as u128,
                        tick: to,
                    }
                }
                6..=8 if !positions.is_empty() && random(2) == 0 => {
                    let at = random(positions.len() as i64) as usize;
                    let (lower, upper, held) = positions[at];
                    let removed = if random(3) == 0 { held / 2 } else { held };
                    if removed == held {
                        positions.swap_remove(at);
                    } else {
                        positions[at].2 -= removed;
                    }
                    PoolChange::Liquidity { lower, upper, delta: -removed }
                }
                6..=8 => {
                    let lower = tick + random(1400) as i32 - 700;
                    let upper = lower + 1 + random(300) as i32;
                    let delta = (1 + random(1_000)) as i128 * 1_000_000_000_000_000;
                    positions.push((lower, upper, delta));
                    PoolChange::Liquidity { lower, upper, delta }
                }
                _ => PoolChange::ProtocolFee([0, 1 | (2 << 12), 1000][random(3) as usize]),
            };
            let updates = book.apply(&change, &ctx(step + 1, 0)).unwrap();
            let after = PoolBook::new(market.clone(), book.pool().clone()).unwrap();
            assert_eq!(book.bids, after.bids, "case {case} step {step} {change:?}");
            assert_eq!(book.asks, after.asks, "case {case} step {step} {change:?}");
            let attrs = BlockchainAttrs {
                block_number: step + 1,
                transaction_index: Some(0),
                log_index: 0,
                transaction_hash: Some(format!("0x{:064x}", step + 1)),
            };
            let at = (step + 1) * 1_000;
            let mut expected = diff(Side::Buy, &before.bids, &after.bids, at, &attrs);
            expected.extend(diff(Side::Sell, &before.asks, &after.asks, at, &attrs));
            assert_eq!(level_changes(&updates), expected, "case {case} step {step} {change:?}");
            if matches!(change, PoolChange::Liquidity { delta, .. } if delta < 0) {
                let best_bid = before.bids.keys().next_back();
                let best_ask = before.asks.keys().next();
                if best_bid.is_some_and(|key| !after.bids.contains_key(key))
                    || best_ask.is_some_and(|key| !after.asks.contains_key(key))
                {
                    best_levels_emptied += 1;
                }
            }
        }
    }
    assert!(best_levels_emptied > 0, "no removal emptied a best level");
}

fn simulator_over(book: &PoolBook) -> OrderBookExchangeSimulator {
    let snapshot = book.book_snapshot(1);
    let fees = monte_venues::fees::default_fee_bps(snapshot.instrument.as_str()).unwrap();
    let mut sim = OrderBookExchangeSimulator::new(
        snapshot.instrument.clone(),
        OrderBookExchangeSimulatorConfig::new(0, 0).with_fees(fees),
    );
    sim.on_book_snapshot(&snapshot);
    sim
}

fn submit(
    sim: &mut OrderBookExchangeSimulator,
    timestamp: u64,
    side: Side,
    price: f64,
    quantity: f64,
    maker: bool,
) {
    sim.submit(SubmitOrderRequest {
        timestamp,
        internal_order_id: InternalOrderId::from(format!("order-{timestamp}")),
        actor_id: ActorId::from("Quoter:q1"),
        instrument: mon_usdc().instrument.into(),
        side,
        order_type: if maker {
            OrderType::Limit
        } else {
            OrderType::Ioc
        },
        time_in_force: if maker {
            TimeInForce::Gtc
        } else {
            TimeInForce::Ioc
        },
        price,
        quantity,
        post_only: maker,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(timestamp);
}

/// Quantity and notional filled since the last poll.
fn filled(sim: &mut OrderBookExchangeSimulator) -> (f64, f64) {
    sim.poll_order_events()
        .iter()
        .fold((0.0, 0.0), |(total, notional), event| match event {
            OrderEvent::Filled {
                price, quantity, ..
            } => (total + quantity, notional + price * quantity),
            _ => (total, notional),
        })
}

/// A limit a hair inside `tick`'s lower boundary, seen from `side`:
/// an order there fills once the pool trades past that boundary.
fn limit_at(side: Side, tick: i32, inverted: bool) -> f64 {
    let price = sqrt_price(&sqrt_price_x96_at_tick(tick)).powi(2) * 1e12;
    let price = if inverted { 1.0 / price } else { price };
    match side {
        Side::Buy => price * (1.0 + 1e-9),
        Side::Sell => price * (1.0 - 1e-9),
    }
}

/// A pool at `tick` that names `currency0` the base, or `currency1`.
fn pool_book(tick: i32, inverted: bool) -> PoolBook {
    let mut market = mon_usdc();
    market.inverted = inverted;
    PoolBook::new(market, pool_at(tick, L)).unwrap()
}

/// A swap from `from` to `to`, with the amounts the pool would move.
fn whole_swap(from: i32, to: i32) -> PoolChange {
    let (low, high) = (price_in(from.min(to)), price_in(from.max(to)));
    let base = amount0(L as f64, sqrt_price(&low), sqrt_price(&high));
    let quote = L as f64 * (sqrt_price(&high) - sqrt_price(&low));
    if to > from {
        swap_to(to, base as i128, -(quote / 0.9995) as i128)
    } else {
        swap_to(to, -(base / 0.9995) as i128, quote as i128)
    }
}

/// However large, a resting order fills for what the swap traded beyond its
/// limit, not for the whole swap, nor for both.
#[test]
fn a_resting_order_fills_once_for_what_traded_past_it() {
    for inverted in [false, true] {
        for up in [true, false] {
            let label = format!("inverted {inverted}, up {up}");
            let (from, to) = if up {
                (TICK - 2, TICK + 6)
            } else {
                (TICK + 1, TICK - 7)
            };
            let side = if up ^ inverted { Side::Sell } else { Side::Buy };
            let mut book = pool_book(from, inverted);
            let mut sim = simulator_over(&book);
            submit(
                &mut sim,
                2,
                side,
                limit_at(side, TICK, inverted),
                1e9,
                true,
            );
            assert_eq!(filled(&mut sim), (0.0, 0.0), "{label}");
            for update in book.apply(&whole_swap(from, to), &ctx(1, 0)).unwrap() {
                sim.on_market_data_update(&update);
            }
            sim.advance_to(10_000);

            // What the curve holds between the limit and where the swap ended.
            let (edge, end) = (
                sqrt_price(&sqrt_price_x96_at_tick(TICK)),
                sqrt_price(&price_in(to)),
            );
            let past = if inverted {
                L as f64 * (end - edge).abs() / 1e6
            } else {
                amount0(L as f64, edge.min(end), edge.max(end)) / 1e18
            };
            let (quantity, _) = filled(&mut sim);
            // Bids count the 5 bps fee a seller pays in base.
            let expected = if side == Side::Sell {
                past / 0.9995
            } else {
                past
            };
            assert!(
                (quantity / expected - 1.0).abs() < 1e-6,
                "{label}: filled {quantity}, {expected} traded past the limit"
            );
        }
    }
}

/// Amounts round to a raw unit, so a swap of about 30 raw USDC prints 3% off
/// the pool. It must neither fill an order the pool did not reach nor hide
/// the levels in between from the next IOC.
#[test]
fn a_dust_swaps_rounded_print_moves_nothing_else() {
    let mut book = pool_book(TICK - 5, false);
    let limit = limit_at(Side::Sell, TICK, false);
    let mut sim = simulator_over(&book);
    submit(&mut sim, 2, Side::Sell, limit, 100.0, true);
    let bought = 3_000_000_000_000_000_i128;
    let paid = (bought as f64 * sqrt_price(&price_in(TICK - 5)).powi(2)).ceil() as i128 + 1;
    let updates = book
        .apply(&swap_to(TICK - 5, bought, -paid), &ctx(1, 0))
        .unwrap();
    assert!(updates[0].as_trade_update().unwrap().price > limit);
    for update in &updates {
        sim.on_market_data_update(update);
    }
    sim.advance_to(10_000);
    assert_eq!(filled(&mut sim), (0.0, 0.0));

    // An IOC pays the same whether the simulator saw the dust pass or starts
    // from the book after it.
    let mut saw_it = simulator_over(&book);
    for update in &updates {
        saw_it.on_market_data_update(update);
    }
    let buy = |sim: &mut OrderBookExchangeSimulator| {
        submit(sim, 20_000, Side::Buy, limit * 1.05, 1_000.0, false);
        filled(sim)
    };
    let (got, expected) = (buy(&mut saw_it), buy(&mut simulator_over(&book)));
    assert!((expected.0 - 1_000.0).abs() < 1e-9, "{expected:?}");
    assert_eq!(got, expected);
}
