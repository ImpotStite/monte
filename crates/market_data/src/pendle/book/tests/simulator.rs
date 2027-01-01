//! Exercise the exchange simulator with the actual PT and YT curve drawings.
use super::*;
use monte_core::{ActorId, InternalOrderId, OrderType, TimeInForce};
use monte_execution::{ExecutionVenue, Gateway, OrderEvent, SubmitOrderRequest};
use monte_simulator::{OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig};

fn ioc(
    side: Side,
    sim: &mut OrderBookExchangeSimulator,
    book: &BookSnapshot,
    id: &str,
    price: f64,
    quantity: f64,
) -> f64 {
    sim.submit(SubmitOrderRequest {
        timestamp: book.timestamp,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Aggressor:a1"),
        instrument: book.instrument.clone(),
        side,
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        price,
        quantity,
        post_only: false,
        reference_price: None,
    })
    .unwrap();
    sim.advance_to(book.timestamp);
    sim.poll_order_events()
        .into_iter()
        .filter_map(|event| match event {
            OrderEvent::Filled { quantity, .. } => Some(quantity),
            _ => None,
        })
        .sum()
}

fn exhaust_best_ask(snapshot: &BookSnapshot) -> OrderBookExchangeSimulator {
    let mut sim = OrderBookExchangeSimulator::new(
        snapshot.instrument.clone(),
        OrderBookExchangeSimulatorConfig::new(0, 0),
    );
    sim.on_book_snapshot(snapshot);
    let ask = &snapshot.asks[0];
    let qty = ask.quantity();
    assert!((ioc(Side::Buy, &mut sim, snapshot, "first", ask.price, qty) - qty).abs() < 1e-8);
    sim
}

const WAD: i128 = 1_000_000_000_000_000_000;

fn balanced_pool() -> PendlePoolState {
    PendlePoolState {
        total_pt: 1_000_000 * WAD,
        total_sy: 1_000_000 * WAD,
        total_lp: 1_000_000 * WAD,
        scalar_root: 80 * WAD,
        py_index: WAD as u128,
        ln_fee_rate_root: 1_000_000_000_000_000,
        last_ln_implied_rate: (libm::log1p(0.120045) * 1e18) as u128,
        ..monad_susde_state()
    }
}

#[test]
fn small_swap_replaces_consumed_asks_even_without_a_trade_print() {
    let state = balanced_pool();
    let t = (state.expiry - 30 * 86400) * 1_000_000_000;
    let ctx = EventContext {
        timestamp_ns: t + 1,
        block_number: 1,
        transaction_index: 0,
        log_index: 0,
        transaction_hash: "0xdead".to_owned(),
    };
    for is_yt_trade in [false, true] {
        let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
        let before = book.book_snapshot(t);
        let mut sim = exhaust_best_ask(&before);
        let swap = PendleEvent::Swap {
            caller: "0x8888".to_owned(),
            receiver: "0x8888".to_owned(),
            net_pt_out: -2150 * WAD,
            net_sy_out: 2130 * WAD,
            net_sy_fee: 175_000_000_000_000_000,
            net_sy_to_reserve: 140_000_000_000_000_000,
            last_ln_implied_rate: Some((libm::log1p(0.12010437) * 1e18) as u128),
            is_yt_trade,
            yt_amount: None,
        };
        let updates = book.apply(&swap, &ctx).unwrap();
        assert_eq!(
            updates.iter().any(|u| u.as_trade_update().is_some()),
            !is_yt_trade
        );
        for update in &updates {
            sim.on_market_data_update(update);
        }
        let after = book.book_snapshot(ctx.timestamp_ns);
        let limit = after.asks[1].price;
        assert!(limit < before.asks[0].price);
        let expected = after.asks[0].quantity() + after.asks[1].quantity();
        let filled = ioc(Side::Buy, &mut sim, &after, "second", limit, expected);
        assert!((filled - expected).abs() < 1e-8, "{filled} vs {expected}");
    }
}

#[test]
fn quiet_minute_merging_yt_asks_preserves_consumed_quantity() {
    let state = PendlePoolState {
        ln_fee_rate_root: 0,
        last_ln_implied_rate: 400_000_000_000_000,
        ..monad_susde_state()
    };
    let t = (state.expiry - 120) * 1_000_000_000;
    let mut book = PendlePoolBook::new(yt_market(), state.clone(), t);
    let before = book.book_snapshot(t);
    let mut sim = exhaust_best_ask(&before);
    let next = t + 60_000_000_000;
    sim.on_market_data_update(&book.refresh(state, next, 1).unwrap());
    let after = book.book_snapshot(next);
    let ask = &after.asks[0];
    let consumed = before.asks[0].quantity();
    assert!(ask.quantity() > 2.9 * consumed);
    let filled = ioc(
        Side::Buy,
        &mut sim,
        &after,
        "second",
        ask.price,
        ask.quantity(),
    );
    let expected = ask.quantity() - consumed;
    assert!((filled - expected).abs() < 1e-8, "{filled} vs {expected}");
}

#[test]
fn quiet_minute_keeps_newly_minted_depth_at_each_ask() {
    let state = balanced_pool();
    let t = (state.expiry - 30 * 86400) * 1_000_000_000;
    let mint_time = t + 1_000_000_000;
    for quiet in [false, true] {
        // Exhaust two asks, then grow each level by 5%.
        let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
        let before = book.book_snapshot(t);
        let mut sim = OrderBookExchangeSimulator::new(
            before.instrument.clone(),
            OrderBookExchangeSimulatorConfig::new(0, 0),
        );
        sim.on_book_snapshot(&before);
        let total = before.asks[0].quantity() + before.asks[1].quantity();
        let filled = ioc(
            Side::Buy,
            &mut sim,
            &before,
            "first",
            before.asks[1].price,
            total,
        );
        assert!((filled - total).abs() < 1e-8);
        let mut now = mint_time;
        for update in mint_five_percent(&mut book, now) {
            sim.on_market_data_update(&update);
        }
        if quiet {
            now = t + 60_000_000_000;
            sim.on_market_data_update(&book.refresh(book.pool().clone(), now, 2).unwrap());
        }
        let after = book.book_snapshot(now);
        assert!(after.asks[0].price < 0.990811 && after.asks[1].price > 0.990811);
        let qty = ioc(Side::Buy, &mut sim, &after, "second", 0.990811, 5_000.0);
        let expected = after.asks[0].quantity() - before.asks[0].quantity();
        assert!(expected > 81.0);
        assert!(
            (qty - expected).abs() < 1e-8,
            "quiet={quiet}: {qty} vs {expected}"
        );

        // The second IOC must also stay consumed on the next redraw.
        let next = t + 120_000_000_000;
        sim.on_market_data_update(&book.refresh(book.pool().clone(), next, 3).unwrap());
        let final_book = book.book_snapshot(next);
        let [best, second, ..] = final_book.asks.as_slice() else {
            panic!("expected at least two asks");
        };
        let left = best.quantity() + second.quantity() - total - qty;
        let filled = ioc(
            Side::Buy,
            &mut sim,
            &final_book,
            "third",
            second.price,
            5_000.0,
        );
        assert!((filled - left).abs() < 1e-8, "{filled} vs {left}");
    }
}

#[test]
fn fee_change_cannot_replenish_a_temporarily_hidden_ask() {
    let mut state = monad_susde_state();
    state.last_ln_implied_rate = state.ln_fee_rate_root + 3_000_000_000_000;
    let t = TS_NS / 60_000_000_000 * 60_000_000_000;
    let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
    let before = book.book_snapshot(t);
    assert_eq!(before.asks.len(), 1);
    let mut sim = exhaust_best_ask(&before);
    let mut interim = state.clone();
    interim.ln_fee_rate_root *= 2;
    sim.on_market_data_update(&book.refresh(interim, t + 60_000_000_000, 1).unwrap());
    assert!(book.asks().is_empty());
    let now = t + 120_000_000_000;
    sim.on_market_data_update(&book.refresh(state, now, 2).unwrap());
    let after = book.book_snapshot(now);
    let ask = &after.asks[0];
    assert!(ask.quantity() > 374.0 && ask.quantity() <= before.asks[0].quantity());
    assert_eq!(
        ioc(
            Side::Buy,
            &mut sim,
            &after,
            "second",
            ask.price,
            ask.quantity()
        ),
        0.0
    );
}

fn mint_five_percent(book: &mut PendlePoolBook, timestamp_ns: u64) -> Vec<MarketDataUpdate> {
    let state = book.pool();
    let mint = PendleEvent::Mint {
        receiver: "0x8888".to_owned(),
        net_lp_minted: (state.total_lp / 20) as u128,
        net_sy_used: (state.total_sy / 20) as u128,
        net_pt_used: (state.total_pt / 20) as u128,
        last_ln_implied_rate: Some(state.last_ln_implied_rate),
    };
    let ctx = EventContext {
        timestamp_ns,
        block_number: 2,
        transaction_index: 0,
        log_index: 0,
        transaction_hash: "0xdead".to_owned(),
    };
    book.apply(&mint, &ctx).unwrap()
}

#[test]
fn mint_merging_yt_asks_preserves_consumption() {
    let state = PendlePoolState {
        ln_fee_rate_root: 0,
        last_ln_implied_rate: 400_000_000_000_000,
        ..monad_susde_state()
    };
    let t = (state.expiry - 120) * 1_000_000_000;
    let mut book = PendlePoolBook::new(yt_market(), state, t);
    let before = book.book_snapshot(t);
    let mut sim = exhaust_best_ask(&before);
    // The Mint redraws at 61s to expiry, just before the next minute tick.
    let now = t + 59_000_000_000;
    for update in mint_five_percent(&mut book, now) {
        sim.on_market_data_update(&update);
    }
    let after = book.book_snapshot(now);
    let ask = &after.asks[0];
    let consumed = before.asks[0].quantity();
    assert!(ask.quantity() > 3.0 * consumed);
    let filled = ioc(
        Side::Buy,
        &mut sim,
        &after,
        "second",
        ask.price,
        ask.quantity(),
    );
    let expected = ask.quantity() - consumed;
    assert!((filled - expected).abs() < 1e-8, "{filled} vs {expected}");
}

#[test]
fn mint_keeps_consumption_hidden_by_a_temporary_fee_increase() {
    let mut state = monad_susde_state();
    state.last_ln_implied_rate = state.ln_fee_rate_root + 3_000_000_000_000;
    let t = TS_NS / 60_000_000_000 * 60_000_000_000;
    let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
    let before = book.book_snapshot(t);
    let mut sim = exhaust_best_ask(&before);
    let mut interim = state.clone();
    interim.ln_fee_rate_root *= 2;
    sim.on_market_data_update(&book.refresh(interim, t + 60_000_000_000, 1).unwrap());
    assert!(book.asks().is_empty());
    for update in mint_five_percent(&mut book, t + 90_000_000_000) {
        sim.on_market_data_update(&update);
    }
    assert!(book.asks().is_empty());
    let mut restored = book.pool().clone();
    restored.ln_fee_rate_root = state.ln_fee_rate_root;
    let now = t + 120_000_000_000;
    sim.on_market_data_update(&book.refresh(restored, now, 3).unwrap());
    let after = book.book_snapshot(now);
    let ask = &after.asks[0];
    let expected = ask.quantity() - before.asks[0].quantity();
    assert!(expected > 18.0 && expected < 19.0);
    let filled = ioc(
        Side::Buy,
        &mut sim,
        &after,
        "second",
        ask.price,
        ask.quantity(),
    );
    assert!((filled - expected).abs() < 1e-8, "{filled} vs {expected}");
}

#[test]
fn mint_preserves_bid_consumption_despite_receive_time_lag() {
    let state = balanced_pool();
    let t = (state.expiry - 120) * 1_000_000_000;
    for (lag, legacy) in [(0, false), (1_000_000_000, false), (1_000_000_000, true)] {
        let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
        let before = book.book_snapshot(t);
        let mut sim = OrderBookExchangeSimulator::new(
            before.instrument.clone(),
            OrderBookExchangeSimulatorConfig::new(0, 0),
        );
        sim.on_book_snapshot(&before);
        let bid = &before.bids[0];
        let first = ioc(
            Side::Sell,
            &mut sim,
            &before,
            "first",
            bid.price,
            bid.quantity(),
        );
        assert!((first - bid.quantity()).abs() < 1e-8);
        let now = t + 10_000_000_000;
        for mut update in mint_five_percent(&mut book, now) {
            if legacy {
                let mut diff = update.as_multi_level_book_update().unwrap().clone();
                diff.pendle_redraw = None;
                update = MarketDataUpdate::multi_level_book_update(before.instrument.clone(), diff);
            }
            // Replay and live simulation can both restamp the same update.
            update.set_timestamp(now + lag / 2);
            update.set_timestamp(now + lag);
            assert_eq!(update.header.curve_timestamp_ns, (lag > 0).then_some(now));
            sim.on_market_data_update(&update);
        }
        let after = book.book_snapshot(now + lag);
        let bid = &after.bids[0];
        let filled = ioc(
            Side::Sell,
            &mut sim,
            &after,
            "second",
            bid.price,
            bid.quantity(),
        );
        let expected = bid.quantity() - first;
        assert!(
            (filled - expected).abs() < 1e-8,
            "lag {lag}, legacy {legacy}: {filled} vs {expected}"
        );
    }
}

#[test]
fn proportional_burn_and_snapshot_repair_keep_partial_consumption() {
    let state = balanced_pool();
    let t = (state.expiry - 30 * 86400) * 1_000_000_000;
    for snapshot in [false, true] {
        let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
        let before = book.book_snapshot(t);
        let mut sim = OrderBookExchangeSimulator::new(
            before.instrument.clone(),
            OrderBookExchangeSimulatorConfig::new(0, 0),
        );
        sim.on_book_snapshot(&before);
        let first = ioc(
            Side::Buy,
            &mut sim,
            &before,
            "first",
            before.asks[0].price,
            500.0,
        );
        assert_eq!(first, 500.0);
        let now = t + 60_000_000_000;
        if snapshot {
            let mut half = state.clone();
            half.total_pt /= 2;
            half.total_sy /= 2;
            half.total_lp /= 2;
            sim.on_market_data_update(&book.refresh(half, now, 2).unwrap());
        } else {
            burn_fraction(&mut book, &mut sim, now, 2);
        }
        let after = book.book_snapshot(now);
        let ask = &after.asks[0];
        let expected = ask.quantity() - first;
        assert!(expected > 300.0);
        let filled = ioc(
            Side::Buy,
            &mut sim,
            &after,
            "second",
            ask.price,
            ask.quantity(),
        );
        assert!((filled - expected).abs() < 1e-8, "{filled} vs {expected}");
    }
}

fn burn_fraction(
    book: &mut PendlePoolBook,
    sim: &mut OrderBookExchangeSimulator,
    now: u64,
    divisor: i128,
) {
    let state = book.pool();
    let burn = PendleEvent::Burn {
        receiver_sy: "0x8888".to_owned(),
        receiver_pt: "0x8888".to_owned(),
        net_lp_burned: (state.total_lp / divisor) as u128,
        net_sy_out: (state.total_sy / divisor) as u128,
        net_pt_out: (state.total_pt / divisor) as u128,
        last_ln_implied_rate: Some(state.last_ln_implied_rate),
    };
    let ctx = EventContext {
        timestamp_ns: now,
        block_number: 3,
        transaction_index: 0,
        log_index: 0,
        transaction_hash: "0xdead".to_owned(),
    };
    for update in book.apply(&burn, &ctx).unwrap() {
        sim.on_market_data_update(&update);
    }
}

#[test]
fn burn_after_yt_merge_is_independent_of_when_the_prefix_was_taken() {
    let state = PendlePoolState {
        ln_fee_rate_root: 0,
        last_ln_implied_rate: 400_000_000_000_000,
        ..monad_susde_state()
    };
    let t = (state.expiry - 120) * 1_000_000_000;
    for early in [false, true] {
        let mut book = PendlePoolBook::new(yt_market(), state.clone(), t);
        let before = book.book_snapshot(t);
        let mut sim = exhaust_best_ask(&before);
        let first = before.asks[0].quantity();
        // Take the same additional quantity on either side of the quiet merge.
        let extra = 1_000.0;
        if early {
            let price = before.asks[1].price;
            assert_eq!(
                ioc(Side::Buy, &mut sim, &before, "extra", price, extra),
                extra
            );
        }
        let now = t + 60_000_000_000;
        sim.on_market_data_update(&book.refresh(state.clone(), now, 1).unwrap());
        let merged = book.book_snapshot(now);
        assert!(merged.asks[0].quantity() > first + extra);
        if !early {
            let price = merged.asks[0].price;
            assert_eq!(
                ioc(Side::Buy, &mut sim, &merged, "extra", price, extra),
                extra
            );
        }
        let burn_time = now + 1_000_000_000;
        burn_fraction(&mut book, &mut sim, burn_time, 4);
        let after = book.book_snapshot(burn_time);
        let ask = &after.asks[0];
        let expected = ask.quantity() - first - extra;
        assert!(expected > 0.0);
        let filled = ioc(
            Side::Buy,
            &mut sim,
            &after,
            "third",
            ask.price,
            ask.quantity(),
        );
        assert!(
            (filled - expected).abs() < 1e-8,
            "early={early}: {filled} vs {expected}"
        );
    }
}

#[test]
fn burn_caps_consumption_at_the_first_ask_even_while_fees_hide_it() {
    let mut state = balanced_pool();
    state.last_ln_implied_rate = (libm::log1p(0.001545) * 1e18) as u128;
    let t = (state.expiry - 30 * 86400) * 1_000_000_000;
    for (hide, capped) in [(false, false), (true, false), (true, true)] {
        if capped {
            state.total_pt = 960_000 * WAD;
            state.total_sy = 40_000 * WAD;
        }
        let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
        let before = book.book_snapshot(t);
        let mut sim = exhaust_best_ask(&before);
        let mut interim = state.clone();
        if hide {
            interim.ln_fee_rate_root *= 2;
        }
        let mid = t + 60_000_000_000;
        sim.on_market_data_update(&book.refresh(interim, mid, 1).unwrap());
        assert_eq!(book.asks().is_empty(), hide);
        assert_eq!(book.bids().is_empty(), capped);
        burn_fraction(&mut book, &mut sim, mid + 30_000_000_000, 2);
        let now = t + 120_000_000_000;
        let mut restored = book.pool().clone();
        restored.ln_fee_rate_root = state.ln_fee_rate_root;
        sim.on_market_data_update(&book.refresh(restored, now, 4).unwrap());
        let after = book.book_snapshot(now);
        let second = &after.asks[1];
        let filled = ioc(
            Side::Buy,
            &mut sim,
            &after,
            "second",
            second.price,
            10_000.0,
        );
        // Time decay moves the slice boundary by a few millionths of a PT.
        let expected = second.quantity();
        assert!(
            (filled - expected).abs() < 1e-4,
            "hide={hide}: {filled} vs {expected}"
        );
    }
}

#[test]
fn burn_preserves_total_taken_across_gaps_in_a_merged_yt_ask() {
    let state = PendlePoolState {
        ln_fee_rate_root: 0,
        last_ln_implied_rate: 400_000_000_000_000,
        ..monad_susde_state()
    };
    let t = (state.expiry - 120) * 1_000_000_000;
    for extra in [0.0, 100.0, 1_000.0, 3_000.0] {
        let mut book = PendlePoolBook::new(yt_market(), state.clone(), t);
        let before = book.book_snapshot(t);
        let mut sim = exhaust_best_ask(&before);
        let first = before.asks[0].quantity();
        if extra > 0.0 {
            assert_eq!(
                ioc(
                    Side::Buy,
                    &mut sim,
                    &before,
                    "extra",
                    before.asks[1].price,
                    extra
                ),
                extra
            );
        }
        let now = t + 59_000_000_000;
        for update in mint_five_percent(&mut book, now) {
            sim.on_market_data_update(&update);
        }
        // The Mint adds fresh depth between the fills while the YT asks merge.
        let merged = book.book_snapshot(now);
        assert!(merged.asks[0].quantity() > first + before.asks[1].quantity());
        let burn_time = now + 2_000_000_000;
        sim.on_market_data_update(
            &book
                .refresh(book.pool().clone(), now + 1_000_000_000, 3)
                .unwrap(),
        );
        burn_fraction(&mut book, &mut sim, burn_time, 4);
        let after = book.book_snapshot(burn_time);
        let ask = &after.asks[0];
        let filled = ioc(
            Side::Buy,
            &mut sim,
            &after,
            "third",
            ask.price,
            ask.quantity(),
        );
        let expected = ask.quantity() - first - extra;
        assert!(expected > 0.0);
        assert!(
            (filled - expected).abs() < 1e-8,
            "extra={extra}: {filled} vs {expected}"
        );
    }
}

#[test]
fn burn_respects_the_last_visible_grid_boundary_after_an_index_change() {
    let mut state = balanced_pool();
    state.last_ln_implied_rate = 1_545_000_000_000_000;
    let t = (state.expiry - 30 * 86400) * 1_000_000_000;
    let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
    let before = book.book_snapshot(t);
    let mut sim = exhaust_best_ask(&before);
    let extra = before.asks[1].quantity() * 0.2;
    assert_eq!(
        ioc(
            Side::Buy,
            &mut sim,
            &before,
            "more",
            before.asks[1].price,
            extra
        ),
        extra
    );
    let mut interim = state.clone();
    interim.ln_fee_rate_root = 1_475_000_000_000_000;
    interim.py_index += 100_000_000_000_000;
    let mid = t + 60_000_000_000;
    sim.on_market_data_update(&book.refresh(interim, mid, 1).unwrap());
    let partial = book.book_snapshot(mid);
    assert_eq!(partial.asks.len(), 1);
    let first = partial.asks[0].quantity();
    let old = before.asks[0].quantity();
    assert!(first > old);
    burn_fraction(&mut book, &mut sim, mid + 30_000_000_000, 2);
    let now = t + 120_000_000_000;
    let mut restored = book.pool().clone();
    restored.ln_fee_rate_root = state.ln_fee_rate_root;
    sim.on_market_data_update(&book.refresh(restored, now, 4).unwrap());
    let after = book.book_snapshot(now);
    let filled = ioc(
        Side::Buy,
        &mut sim,
        &after,
        "second",
        after.asks[1].price,
        10000.,
    );
    let expected =
        after.asks[0].quantity() + after.asks[1].quantity() - first * 0.5 - (old + extra - first);
    assert!((filled - expected).abs() < 1e-4, "{filled} vs {expected}");
}

#[test]
fn snapshot_burn_allows_one_raw_unit_of_reserve_rounding() {
    let mut state = balanced_pool();
    state.last_ln_implied_rate = 1_545_000_000_000_000;
    state.total_pt = 10_000_000_000;
    state.total_sy = 10_000_000_001;
    state.total_lp = 10_000_000_000;
    let t = (state.expiry - 30 * 86400) * 1_000_000_000;
    let mut market = pt_market();
    market.pt_decimals = 6;
    let mut book = PendlePoolBook::new(market, state.clone(), t);
    let before = book.book_snapshot(t);
    let mut sim = exhaust_best_ask(&before);
    let mut interim = state.clone();
    interim.ln_fee_rate_root *= 2;
    let mid = t + 60_000_000_000;
    sim.on_market_data_update(&book.refresh(interim.clone(), mid, 1).unwrap());
    assert!(book.asks().is_empty());
    interim.total_pt /= 2;
    interim.total_sy -= interim.total_sy / 2;
    interim.total_lp /= 2;
    sim.on_market_data_update(
        &book
            .refresh(interim.clone(), mid + 60_000_000_000, 2)
            .unwrap(),
    );
    let now = mid + 120_000_000_000;
    interim.ln_fee_rate_root = state.ln_fee_rate_root;
    sim.on_market_data_update(&book.refresh(interim, now, 3).unwrap());
    let after = book.book_snapshot(now);
    let filled = ioc(
        Side::Buy,
        &mut sim,
        &after,
        "second",
        after.asks[0].price,
        10000.,
    );
    assert!(
        filled < 1e-4,
        "{filled} vs zero, best={}",
        after.asks[0].quantity()
    );
}

/// A swap moves the curve by its size. It does not refill what we took.
#[test]
fn dust_swaps_do_not_replenish_the_pool() {
    let s = monad_susde_state();
    let mut book = PendlePoolBook::new(pt_market(), s.clone(), TS_NS);
    let b0 = book.book_snapshot(TS_NS);
    let mut sim = OrderBookExchangeSimulator::new(
        b0.instrument.clone(),
        OrderBookExchangeSimulatorConfig::new(0, 0),
    );
    sim.on_book_snapshot(&b0);
    let n = 20;
    let q: f64 = b0.asks[..n].iter().map(|l| l.quantity()).sum();
    let lim = b0.asks[n - 1].price;
    let mut tot = ioc(Side::Buy, &mut sim, &b0, "a", lim, q);
    let once = tot;
    for k in 1..=10u64 {
        let now = TS_NS + k * 1_000_000_000;
        let comp = crate::pendle::math::pre_compute(book.pool(), 18, now / 1_000_000_000).unwrap();
        let sy = calc_pt_trade(&comp, -1.0).unwrap().net_sy_to_account;
        let new_ln = {
            let c = &comp;
            let p = (c.total_pt + 1.0) / (c.total_pt + c.total_asset - sy * c.py_index + 1.0);
            let e = libm::log(p / (1.0 - p)) / c.rate_scalar + c.rate_anchor;
            libm::log(e) * 31_536_000.0 / c.time_to_expiry
        };
        let ev = PendleEvent::Swap {
            caller: "0x8".into(),
            receiver: "0x8".into(),
            net_pt_out: -WAD,
            net_sy_out: (sy * 1e18) as i128,
            net_sy_fee: 0,
            net_sy_to_reserve: 0,
            last_ln_implied_rate: Some((new_ln * 1e18) as u128),
            is_yt_trade: false,
            yt_amount: None,
        };
        let ctx = EventContext {
            timestamp_ns: now,
            block_number: k,
            transaction_index: 0,
            log_index: 0,
            transaction_hash: "0x1".into(),
        };
        for u in book.apply(&ev, &ctx).unwrap() {
            sim.on_market_data_update(&u);
        }
        let b = book.book_snapshot(now);
        tot += ioc(Side::Buy, &mut sim, &b, &format!("b{k}"), lim, q);
    }
    assert!(tot < 1.05 * once, "bought {tot} from levels holding {q}");
}

/// The contract charges each swap at the pool the previous one left. The
/// remaining levels alone would charge a repeat buyer much more.
#[test]
fn repeated_swaps_cost_what_the_contract_charges() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    let mut rng = StdRng::seed_from_u64(11);
    let mut checked = 0;
    let mut worst: f64 = 0.0;
    for _ in 0..50 {
        let base = balanced_pool();
        let state = PendlePoolState {
            total_pt: rng.random_range(200_000..2_000_000) * WAD,
            scalar_root: rng.random_range(20..120) * WAD,
            last_ln_implied_rate: rng.random_range(60_000_000_000_000_000..250_000_000_000_000_000),
            ..base
        };
        let t = (state.expiry - rng.random_range(10..300) * 86_400) * 1_000_000_000;
        for market in [pt_market(), yt_market()] {
            let is_yt = market.token_kind == PendleTokenKind::Yt;
            let book = PendlePoolBook::new(market, state.clone(), t);
            let snapshot = book.book_snapshot(t);
            for side in [Side::Buy, Side::Sell] {
                let (levels, limit) = match side {
                    Side::Buy => (&snapshot.asks, 0.999_999),
                    Side::Sell => (&snapshot.bids, 0.000_001),
                };
                let depth: f64 = levels.iter().map(|l| l.quantity()).sum();
                let mut sim = OrderBookExchangeSimulator::new(
                    snapshot.instrument.clone(),
                    OrderBookExchangeSimulatorConfig::new(0, 0),
                );
                sim.on_book_snapshot(&snapshot);
                let mut pool = state.clone();
                let best = levels[0].price;
                for swap in 0..4 {
                    let quantity = depth * rng.random_range(0.02..0.1);
                    let sells_pt = (side == Side::Sell) != is_yt;
                    let net_pt = if sells_pt { -quantity } else { quantity };
                    let Some((pt_price, next)) = contract_swap(&pool, t, net_pt) else {
                        break;
                    };
                    let exact = if is_yt { 1.0 - pt_price } else { pt_price };
                    let before = sim.fill_log().len();
                    let filled = ioc(
                        side,
                        &mut sim,
                        &snapshot,
                        &format!("{swap}"),
                        limit,
                        quantity,
                    );
                    assert!((filled - quantity).abs() < 1e-6);
                    let paid: f64 = sim.fill_log()[before..]
                        .iter()
                        .map(|fill| fill.price * fill.quantity)
                        .sum();
                    // Compare with how far the price moved since the start.
                    let moved = (exact - best).abs().max(1e-5);
                    let error = (paid / quantity - exact).abs() / moved;
                    if swap > 0 {
                        worst = worst.max(error);
                    } else {
                        assert!(error < 0.02, "{error}");
                    }
                    checked += 1;
                    pool = next;
                }
            }
        }
    }
    assert!(checked > 500, "{checked}");
    // Pendle's reserves also move a little with each swap, which the drawn
    // levels cannot show. The levels alone would miss by 125%.
    assert!(worst < 0.15, "{worst}");
}

/// The contract's quote for `net_pt` to the account, and the pool it leaves
/// (`MarketMathCore._setNewMarketStateTrade`, without a reserve fee).
fn contract_swap(
    pool: &PendlePoolState,
    timestamp_ns: u64,
    net_pt: f64,
) -> Option<(f64, PendlePoolState)> {
    let comp = crate::pendle::math::pre_compute(pool, 18, timestamp_ns / 1_000_000_000)?;
    let quote = calc_pt_trade(&comp, net_pt)?;
    let total_pt = comp.total_pt - net_pt;
    let total_asset = comp.total_asset - quote.net_asset_to_account;
    let rate = libm::log(total_pt / total_asset) / comp.rate_scalar + comp.rate_anchor;
    let ln_rate = libm::log(rate) * 31_536_000.0 / comp.time_to_expiry;
    let mut next = pool.clone();
    next.apply_swap(
        (net_pt * 1e18) as i128,
        (quote.net_sy_to_account * 1e18) as i128,
        0,
        Some((ln_rate * 1e18) as u128),
    )
    .unwrap();
    Some((quote.net_asset_to_account.abs() / net_pt.abs(), next))
}

/// On chain, tokens sold back refill the pool: the sale gets the price our
/// purchase left, and the next purchase starts from where the sale ended.
#[test]
fn buying_and_selling_back_cost_what_the_contract_charges() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    let mut rng = StdRng::seed_from_u64(17);
    let mut errors = Vec::new();
    for case in 0..50 {
        let state = PendlePoolState {
            total_pt: rng.random_range(200_000..2_000_000) * WAD,
            scalar_root: rng.random_range(20..120) * WAD,
            last_ln_implied_rate: rng.random_range(60_000_000_000_000_000..250_000_000_000_000_000),
            ..balanced_pool()
        };
        let t = (state.expiry - rng.random_range(10..300) * 86_400) * 1_000_000_000;
        for market in [pt_market(), yt_market()] {
            let is_yt = market.token_kind == PendleTokenKind::Yt;
            let mut book = PendlePoolBook::new(market, state.clone(), t);
            let mut snapshot = book.book_snapshot(t);
            let depth = |levels: &[FeedBookLevel]| levels.iter().map(|l| l.quantity()).sum::<f64>();
            let unit = depth(&snapshot.asks).min(depth(&snapshot.bids)) * 0.05;
            let mut sim = OrderBookExchangeSimulator::new(
                snapshot.instrument.clone(),
                OrderBookExchangeSimulatorConfig::new(0, 0),
            );
            sim.on_book_snapshot(&snapshot);
            let mut pool = state.clone();
            let mut position: f64 = 0.0;
            let mut now = t;
            for swap in 0..12 {
                // Minutes pass between some swaps. The redraw keeps our place.
                if case % 3 == 0 {
                    now += 60_000_000_000;
                    if let Some(update) = book.refresh(state.clone(), now, swap) {
                        sim.on_market_data_update(&update);
                    }
                    snapshot = book.book_snapshot(now);
                }
                // Equal round trips first, then any mix that crosses zero.
                let change = if case % 2 == 0 {
                    unit * f64::from(if (swap + case / 2) % 2 == 0 { 1 } else { -1 })
                } else {
                    unit * rng.random_range(-3.0..3.0) - position
                };
                position += change;
                let side = if change > 0.0 { Side::Buy } else { Side::Sell };
                let quantity = change.abs();
                let net_pt = if is_yt { -change } else { change };
                let Some((pt_price, next)) = contract_swap(&pool, now, net_pt) else {
                    break;
                };
                pool = next;
                let exact = if is_yt { 1.0 - pt_price } else { pt_price };
                let limit = if side == Side::Buy { 0.999_999 } else { 1e-6 };
                let before = sim.fill_log().len();
                let filled = ioc(
                    side,
                    &mut sim,
                    &snapshot,
                    &format!("{swap}"),
                    limit,
                    quantity,
                );
                assert!((filled - quantity).abs() < 1e-6, "{filled} of {quantity}");
                let paid: f64 = sim.fill_log()[before..]
                    .iter()
                    .map(|fill| fill.price * fill.quantity)
                    .sum();
                // Compare with the price range that positions here can cover.
                let quote = |units: f64| {
                    let net_pt = if is_yt { -units } else { units };
                    contract_swap(&state, now, net_pt).unwrap().0
                };
                let (to, from) = (quote(3.0 * unit), quote(unit * 1e-6));
                errors.push((paid / quantity - exact).abs() / (to - from).abs());
            }
        }
    }
    errors.sort_by(f64::total_cmp);
    let (median, worst) = (errors[errors.len() / 2], errors[errors.len() - 1]);
    assert!(errors.len() > 1000);
    assert!(median < 0.01 && worst < 0.15, "{median} {worst}");
}

/// A sale past what we had bought continues on the drawn bids, and no part of
/// it may print below its limit.
#[test]
fn selling_back_respects_the_limit() {
    let state = balanced_pool();
    let t = (state.expiry - 30 * 86400) * 1_000_000_000;
    for market in [pt_market(), yt_market()] {
        let snapshot = PendlePoolBook::new(market, state.clone(), t).book_snapshot(t);
        let bought: f64 = snapshot.asks[..10].iter().map(|l| l.quantity()).sum();
        let best_bid = snapshot.bids[0].price;
        // The pool as drawn bids less than this until the purchase lifts it.
        for (limit, expected) in [
            (best_bid * 1.000_01, 0.0..bought),
            (snapshot.bids[5].price, bought..3.0 * bought),
            (snapshot.asks[0].price * 1.01, 0.0..1e-12),
        ] {
            let mut sim = OrderBookExchangeSimulator::new(
                snapshot.instrument.clone(),
                OrderBookExchangeSimulatorConfig::new(0, 0),
            );
            sim.on_book_snapshot(&snapshot);
            ioc(Side::Buy, &mut sim, &snapshot, "buy", 0.999_999, bought);
            let before = sim.fill_log().len();
            let sold = ioc(Side::Sell, &mut sim, &snapshot, "sell", limit, 3.0 * bought);
            assert!(expected.contains(&sold), "{sold} of {bought} at {limit}");
            if expected.end > 1.0 {
                assert!(sold > 0.0);
            }
            assert!(
                sim.fill_log()[before..]
                    .iter()
                    .all(|f| f.price >= limit - 1e-9)
            );
        }
    }
}

#[test]
fn recorder_snapshot_keeps_hidden_consumption() {
    let mut state = monad_susde_state();
    state.last_ln_implied_rate = state.ln_fee_rate_root + 3_000_000_000_000;
    let t = TS_NS / 60_000_000_000 * 60_000_000_000;
    for snap in [false, true] {
        let mut book = PendlePoolBook::new(pt_market(), state.clone(), t);
        let b0 = book.book_snapshot(t);
        let mut sim = OrderBookExchangeSimulator::new(
            b0.instrument.clone(),
            OrderBookExchangeSimulatorConfig::new(0, 0),
        );
        sim.on_book_snapshot(&b0);
        let q = b0.asks[0].quantity();
        let first = ioc(Side::Buy, &mut sim, &b0, "a", b0.asks[0].price, q);
        let mut hi = state.clone();
        hi.ln_fee_rate_root *= 2;
        sim.on_market_data_update(&book.refresh(hi, t + 60_000_000_000, 1).unwrap());
        if snap {
            let mut s = book.book_snapshot(t + 60_000_000_001);
            s.timestamp = t + 60_000_000_001;
            sim.on_market_data_update(&MarketDataUpdate::recorder_book_snapshot(s));
        }
        let now = t + 120_000_000_000;
        sim.on_market_data_update(&book.refresh(state.clone(), now, 2).unwrap());
        let b1 = book.book_snapshot(now);
        let again = ioc(
            Side::Buy,
            &mut sim,
            &b1,
            "b",
            b1.asks[0].price,
            b1.asks[0].quantity(),
        );
        assert!(
            again < 1e-6,
            "snapshot={snap}: took {first}, refilled {again}"
        );
    }
}

mod differential;
mod differential_sell;
