//! Single-price reference for delayed sells. Each public change either
//! cancels an exact join behind us or empties the level. This avoids
//! assuming a statistical cancellation model when checking FIFO.
use super::*;

#[derive(Clone, Copy, Debug)]
enum Event {
    Join(usize, u32),
    RoundTrip(u32),
    Empty,
}

// Reconstruct the queue from scratch after each print. Assign reported
// volume to the oldest reductions, executing at their original positions
// in the history. Any unreported remainder stays a cancellation.
fn replay(initial: u32, history: &[Event], mut reported: u32, matching: Matching) -> [u32; 3] {
    let mut public_ahead = initial;
    let mut remaining = [0; 3];
    let mut fills = [0; 3];
    let mut skip = matches!(matching, Matching::ExpireFirstGroup);
    for &event in history {
        let size = match event {
            Event::Join(id, qty) => {
                remaining[id] = qty;
                continue;
            }
            Event::RoundTrip(qty) => qty,
            Event::Empty if matches!(matching, Matching::TimedDeletion) => 0,
            Event::Empty => initial,
        };
        let mut traded = if skip { 0 } else { size.min(reported) };
        reported -= traded;
        let consumed = traded.min(public_ahead);
        public_ahead -= consumed;
        traded -= consumed;
        for id in 0..3 {
            let fill = traded.min(remaining[id]);
            remaining[id] -= fill;
            fills[id] += fill;
            traded -= fill;
        }
        if matches!(event, Event::Empty) {
            public_ahead = 0;
            skip = false;
        }
    }
    assert_eq!(reported, 0);
    fills
}

const IDS: [&str; 3] = ["first", "second", "late"];

#[derive(Debug, Clone, Copy)]
enum Matching {
    ReceiveTime,
    ExpireFirstGroup,
    VenueTime,
    TimedDeletion,
}

fn compare(
    seed: u64,
    instrument: &str,
    initial: u32,
    history: &[Event],
    prints: &[u32],
    matching: Matching,
) {
    let mut sim = level_simulator(instrument);
    let mut level = initial;
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 100., level.into()), (Side::Sell, 105., 3.)],
    );
    let mut t = 2 * MS;
    let mut venue_times = Vec::new();
    let expired = matches!(matching, Matching::ExpireFirstGroup);
    for &event in history {
        match event {
            Event::Join(id, qty) => {
                sim.submit_order(t, GenericOrder::new(IDS[id], Side::Buy, 100., qty.into()))
                    .unwrap();
                sim.advance_to(t);
                continue;
            }
            Event::RoundTrip(qty) => {
                level_changes(&mut sim, t, &[(Side::Buy, 100., (level + qty).into())]);
                t += 1000;
            }
            Event::Empty => level = 0,
        }
        if matches!(matching, Matching::VenueTime)
            || (matches!(matching, Matching::TimedDeletion) && matches!(event, Event::Empty))
        {
            let mut update = MarketDataUpdate::multi_level_book_update(
                sim.instrument().clone(),
                MultiLevelBookUpdate::new(
                    t,
                    vec![BookUpdate::new(t, Side::Buy, 100., 0., level.into())],
                ),
            );
            update.header.venue_timestamp_ns = Some(t);
            venue_times.push(t);
            sim.on_market_data_update(&update);
        } else {
            level_changes(&mut sim, t, &[(Side::Buy, 100., level.into())]);
        }
        if matches!(event, Event::Empty) {
            t += 3 * MS;
        }
        t += 1000;
    }
    assert!(filled_quantities(&sim.poll_events()).is_empty());
    if expired {
        // Only the group before the 3 ms gap is outside the book lead.
        t += if instrument == COINBASE {
            99 * MS
        } else {
            52 * MS
        };
    }
    let mut reported = 0;
    let mut actual = [0.; 3];
    for (i, &qty) in prints.iter().enumerate() {
        if matches!(matching, Matching::VenueTime) {
            let mut update = MarketDataUpdate::trade_update(
                sim.instrument().clone(),
                TradeUpdate::new(t, Side::Sell, 100., qty.into()),
            );
            update.header.venue_timestamp_ns = Some(venue_times[i]);
            sim.on_market_data_update(&update);
        } else {
            level_trade(&mut sim, t, Side::Sell, 100., qty.into());
        }
        sim.advance_to(t);
        let mut volume = 0.;
        for (id, size) in filled_quantities(&sim.poll_events()) {
            actual[IDS.iter().position(|name| *name == id).unwrap()] += size;
            volume += size;
        }
        assert!(volume <= f64::from(qty));
        reported += qty;
        assert_eq!(
            actual,
            replay(initial, history, reported, matching).map(f64::from),
            "{instrument} {matching:?} seed={seed} initial={initial} history={history:?} prints={prints:?} reported={reported}"
        );
        t += 1000;
    }
}

#[test]
fn delayed_trades_match_chronological_replay() {
    for seed in 1..=512_u64 {
        let mut state = seed;
        let mut draw = |max| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            1 + (state >> 32) as u32 % max
        };
        let initial = draw(100);
        let mut history = vec![Event::Join(0, draw(50)), Event::Join(1, draw(50))];
        let mut total = initial;
        for _ in 0..draw(6) {
            let qty = draw(30);
            history.push(Event::RoundTrip(qty));
            total += qty;
        }
        history.push(Event::Empty);
        let first_group = total;
        // The third order enters at an empty level. It can only
        // participate in the later reductions, even in a single print.
        history.push(Event::Join(2, draw(50)));
        for _ in 0..draw(6) {
            let qty = draw(30);
            history.push(Event::RoundTrip(qty));
            total += qty;
        }
        let mut parts = vec![];
        let mut left = total;
        while left > 0 {
            let qty = draw(left.min(50));
            parts.push(qty);
            left -= qty;
        }
        let by_drop: Vec<_> = history
            .iter()
            .filter_map(|event| match event {
                Event::Join(..) => None,
                Event::RoundTrip(qty) => Some(*qty),
                Event::Empty => Some(initial),
            })
            .collect();
        compare(
            seed,
            "KRAKEN.BTCUSDP",
            initial,
            &history,
            &by_drop,
            Matching::VenueTime,
        );
        // An untimed print skips the separate timestamped deletion, but
        // the deletion still advances every order resting at that time.
        compare(
            seed,
            "KRAKEN.BTCUSDP",
            initial,
            &history,
            &[total - initial],
            Matching::TimedDeletion,
        );
        for instrument in [COINBASE, "KRAKEN.BTCUSDP"] {
            compare(
                seed,
                instrument,
                initial,
                &history,
                &[total],
                Matching::ReceiveTime,
            );
            compare(
                seed,
                instrument,
                initial,
                &history,
                &parts,
                Matching::ReceiveTime,
            );
            compare(
                seed,
                instrument,
                initial,
                &history,
                &[total - first_group],
                Matching::ExpireFirstGroup,
            );
        }
    }
}

#[test]
fn delayed_trade_through_cannot_erase_an_earlier_bids_pending_fill() {
    for (instrument, venue_time, timed, after) in [
        (COINBASE, None, false, false),
        ("KRAKEN.BTCUSDP", Some(3 * MS), false, false),
        ("KRAKEN.BTCUSDP", Some(3 * MS), true, false),
        ("KRAKEN.BTCUSDP", Some(3 * MS), true, true),
    ] {
        let mut sim = level_simulator(instrument);
        level_changes(
            &mut sim,
            MS,
            &[(Side::Buy, 99., 1.), (Side::Sell, 105., 3.)],
        );
        sim.submit_order(2 * MS, GenericOrder::new("first", Side::Buy, 100., 10.))
            .unwrap();
        let mut drop = MarketDataUpdate::multi_level_book_update(
            sim.instrument().clone(),
            MultiLevelBookUpdate::new(
                3 * MS,
                vec![BookUpdate::new(3 * MS, Side::Buy, 99., 1., 0.)],
            ),
        );
        drop.header.venue_timestamp_ns = venue_time;
        sim.on_market_data_update(&drop);
        sim.submit_order(4 * MS, GenericOrder::new("late", Side::Buy, 100., 10.))
            .unwrap();
        // A new batch at 100 may even share the through-trade's venue
        // timestamp. Its order cutoff includes both bids.
        let round_trip = |sim: &mut OrderBookExchangeSimulator, ms| {
            if timed {
                kraken_bid_level(sim, ms, 3, 5.);
                kraken_bid_level(sim, ms + 1, 3, 0.);
            } else {
                level_changes(sim, ms * MS, &[(Side::Buy, 100., 5.)]);
                level_changes(sim, (ms + 1) * MS, &[(Side::Buy, 100., 0.)]);
            }
        };
        if !after {
            round_trip(&mut sim, 5);
        }
        let mut through = MarketDataUpdate::trade_update(
            sim.instrument().clone(),
            TradeUpdate::new(7 * MS, Side::Sell, 99., 1.),
        );
        through.header.venue_timestamp_ns = venue_time;
        sim.on_market_data_update(&through);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("first".into(), 1.)]
        );
        if after {
            round_trip(&mut sim, 8);
        }
        if timed {
            kraken_sell(&mut sim, 10, 3, 5.);
        } else {
            level_trade(&mut sim, 10 * MS, Side::Sell, 100., 5.);
        }
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("first".into(), 5.)]
        );
    }
}

#[test]
fn through_trade_preserves_depth_for_earlier_untimed_reductions() {
    for sizes in [&[8.][..], &[3., 5.]] {
        let mut sim = level_simulator("KRAKEN.BTCUSDP");
        level_changes(
            &mut sim,
            MS,
            &[
                (Side::Buy, 99., 1.),
                (Side::Buy, 100., 5.),
                (Side::Sell, 105., 3.),
            ],
        );
        sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 10.))
            .unwrap();
        for (i, &size) in sizes.iter().enumerate() {
            let t = (3 + i as Timestamp * 2) * MS;
            level_changes(&mut sim, t, &[(Side::Buy, 100., 5. + size)]);
            level_changes(&mut sim, t + MS, &[(Side::Buy, 100., 5.)]);
        }
        let mut through = MarketDataUpdate::trade_update(
            sim.instrument().clone(),
            TradeUpdate::new(7 * MS, Side::Sell, 99., 1.),
        );
        through.header.venue_timestamp_ns = Some(7 * MS);
        sim.on_market_data_update(&through);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 1.)]
        );
        level_trade(&mut sim, 8 * MS, Side::Sell, 100., 8.);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 3.)]
        );
    }
}

#[test]
fn a_single_message_can_report_multiple_reductions_at_the_same_price() {
    let mut sim = bid_behind_five(COINBASE);
    sim.submit_order(2 * MS, GenericOrder::new("ask", Side::Sell, 101., 1.))
        .unwrap();
    sim.advance_to(2 * MS);
    assert_eq!(ahead(&sim, "ask"), Some(1.));
    level_changes(
        &mut sim,
        3 * MS,
        &[
            (Side::Buy, 100., 8.),
            (Side::Buy, 100., 5.),
            (Side::Buy, 100., 0.),
        ],
    );
    level_trade(&mut sim, 4 * MS, Side::Sell, 100., 3.);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
    level_trade(&mut sim, 5 * MS, Side::Sell, 100., 4.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 2.)]
    );
    assert_eq!(ahead(&sim, "ask"), Some(1.));
}

#[test]
fn an_older_through_trade_cannot_reopen_a_superseded_reduction() {
    let mut sim = level_simulator("KRAKEN.BTCUSDP");
    level_changes(
        &mut sim,
        MS,
        &[
            (Side::Buy, 99., 2.),
            (Side::Buy, 100., 5.),
            (Side::Sell, 105., 3.),
        ],
    );
    sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 20.))
        .unwrap();
    kraken_bid_level(&mut sim, 4, 4, 0.);
    for (received, at) in [(7, 6), (8, 3)] {
        let mut through = MarketDataUpdate::trade_update(
            sim.instrument().clone(),
            TradeUpdate::new(received * MS, Side::Sell, 99., 1.),
        );
        through.header.venue_timestamp_ns = Some(at * MS);
        sim.on_market_data_update(&through);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 1.)]
        );
    }
    kraken_sell(&mut sim, 9, 4, 5.);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
}

fn kraken_sell_through_bid(s: &mut OrderBookExchangeSimulator, t: Timestamp, v: Timestamp) {
    let mut m = MarketDataUpdate::trade_update(
        s.instrument().clone(),
        TradeUpdate::new(t * MS, Side::Sell, 99., 1.),
    );
    m.header.venue_timestamp_ns = Some(v * MS);
    s.on_market_data_update(&m);
}

#[test]
fn unrelated_ask_does_not_change_which_bids_a_through_supersedes() {
    for extra in [false, true] {
        let mut s = level_simulator("KRAKEN.BTCUSDP");
        level_changes(
            &mut s,
            MS,
            &[
                (Side::Buy, 99., 2.),
                (Side::Buy, 100., 5.),
                (Side::Sell, 105., 3.),
            ],
        );
        s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 20.))
            .unwrap();
        let mut m = MarketDataUpdate::multi_level_book_update(
            s.instrument().clone(),
            MultiLevelBookUpdate::new(
                7 * MS,
                vec![BookUpdate::new(7 * MS, Side::Buy, 99., 2., 1.)],
            ),
        );
        m.header.venue_timestamp_ns = Some(6 * MS);
        s.on_market_data_update(&m);
        if extra {
            s.submit_order(8 * MS, GenericOrder::new("ask", Side::Sell, 104., 1.))
                .unwrap();
        }
        kraken_bid_level(&mut s, 9, 6, 0.);
        kraken_sell_through_bid(&mut s, 10, 6);
        assert_eq!(
            filled_quantities(&s.poll_events()),
            vec![("bid".into(), 1.)]
        );
        kraken_sell(&mut s, 11, 6, 5.);
        assert_eq!(filled_quantities(&s.poll_events()), vec![], "extra={extra}");
    }
}

#[test]
fn late_through_supersedes_intervening_reductions() {
    let mut s = level_simulator("KRAKEN.BTCUSDP");
    level_changes(&mut s, MS, &[(Side::Buy, 99., 2.), (Side::Sell, 105., 3.)]);
    s.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 20.))
        .unwrap();
    kraken_sell_through_bid(&mut s, 7, 6);
    kraken_bid_level(&mut s, 8, 4, 5.);
    kraken_bid_level(&mut s, 9, 4, 0.);
    kraken_sell_through_bid(&mut s, 10, 5);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 1.), ("bid".into(), 1.)]
    );
    kraken_sell(&mut s, 11, 4, 5.);
    assert_eq!(filled_quantities(&s.poll_events()), vec![]);
}

#[test]
fn venue_order_advances_depth_even_when_deltas_arrive_reversed() {
    let mut s = kraken_bid_with_five_ahead();
    kraken_bid_level(&mut s, 6, 5, 5.);
    kraken_bid_level(&mut s, 7, 4, 10.);
    kraken_bid_level(&mut s, 8, 4, 5.);
    kraken_sell(&mut s, 26, 4, 5.);
    kraken_sell(&mut s, 27, 5, 3.);
    assert_eq!(
        filled_quantities(&s.poll_events()),
        vec![("bid".into(), 3.)]
    );
}

fn bid_behind_fifty(instrument: &str, model: LevelQueueModel) -> OrderBookExchangeSimulator {
    let mut sim = OrderBookExchangeSimulator::new(
        instrument,
        OrderBookExchangeSimulatorConfig::new(0, 0).with_level_queue_model(model),
    );
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 100., 50.), (Side::Sell, 101., 5.)],
    );
    sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 3.))
        .unwrap();
    sim.advance_to(2 * MS);
    level_changes(&mut sim, 3 * MS, &[(Side::Buy, 100., 100.)]);
    assert_eq!(ahead(&sim, "bid"), Some(50.));
    sim.poll_events();
    sim
}

#[test]
fn power_still_restores_a_proportional_share_of_the_drop() {
    let mut sim = bid_behind_fifty(COINBASE, LevelQueueModel::default());
    level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 20.)]);
    // The drop removed 30 ahead. A print explaining a quarter of it
    // restores 7.5 before taking 20 from the front.
    level_trade(&mut sim, 10 * MS, Side::Sell, 100., 20.);
    assert_eq!(ahead(&sim, "bid"), Some(7.5));
}

#[test]
fn risk_averse_partial_print_respects_depth_even_if_the_whole_group_would_fill() {
    let mut sim = bid_behind_fifty(COINBASE, LevelQueueModel::RiskAverse);
    // The first drop alone could consume all 50 ahead. Only 20 trade,
    // so the later drop to 10 still limits the remaining 30 ahead.
    level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 50.)]);
    level_changes(&mut sim, 5 * MS, &[(Side::Buy, 100., 10.)]);
    level_trade(&mut sim, 10 * MS, Side::Sell, 100., 20.);
    assert_eq!(ahead(&sim, "bid"), Some(10.));
    level_trade(&mut sim, 11 * MS, Side::Sell, 100., 31.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 1.)]
    );
}

#[test]
fn risk_averse_partial_prints_leave_the_unexplained_cancel_behind() {
    for prints in [&[40.][..], &[10., 15., 15.]] {
        let mut sim = bid_behind_fifty(COINBASE, LevelQueueModel::RiskAverse);
        level_changes(&mut sim, 4 * MS, &[(Side::Buy, 100., 20.)]);
        let mut public = 50.0_f64;
        for &qty in prints {
            level_trade(&mut sim, 10 * MS, Side::Sell, 100., qty);
            public -= qty;
            assert_eq!(ahead(&sim, "bid"), Some(public.min(20.)));
        }
        // After expiry this print consumes fresh depth, leaving five ahead.
        level_trade(&mut sim, 200 * MS, Side::Sell, 100., 5.);
        assert!(filled_quantities(&sim.poll_events()).is_empty());
        assert_eq!(ahead(&sim, "bid"), Some(5.));
    }
}

#[test]
fn risk_averse_later_drop_absorbs_the_earlier_trade_before_fifo_fills() {
    let mut sim = bid_behind_fifty(COINBASE, LevelQueueModel::RiskAverse);
    sim.submit_order(4 * MS, GenericOrder::new("later", Side::Buy, 100., 3.))
        .unwrap();
    sim.advance_to(4 * MS);
    level_changes(&mut sim, 5 * MS, &[(Side::Buy, 100., 80.)]);
    level_changes(&mut sim, 6 * MS, &[(Side::Buy, 100., 20.)]);
    level_trade(&mut sim, 10 * MS, Side::Sell, 100., 20.);
    for id in ["bid", "later"] {
        assert_eq!(ahead(&sim, id), Some(20.));
    }
    level_trade(&mut sim, 200 * MS, Side::Sell, 100., 24.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 3.), ("later".into(), 1.)]
    );
}

#[test]
fn risk_averse_kraken_batches_reconcile_in_either_report_order() {
    for reports in [[(4, 20.), (5, 15.)], [(5, 15.), (4, 20.)]] {
        let mut sim = bid_behind_fifty("KRAKEN.BTCUSDP", LevelQueueModel::RiskAverse);
        kraken_bid_level(&mut sim, 4, 4, 80.);
        kraken_bid_level(&mut sim, 5, 5, 20.);
        for (at, qty) in reports {
            kraken_sell(&mut sim, 26, at, qty);
        }
        // Replay at venue time: 50 - 20 - 15, then clamp to 20.
        assert_eq!(ahead(&sim, "bid"), Some(15.));
        assert!(filled_quantities(&sim.poll_events()).is_empty());
    }
}

#[test]
fn risk_averse_partial_reports_match_chronological_replay() {
    for seed in 1..=512 {
        let mut rng = shuffled_trades::Rng(seed);
        let mut sim = bid_behind_fifty("KRAKEN.BTCUSDP", LevelQueueModel::RiskAverse);
        let mut history = Vec::new();
        let mut reports = Vec::new();
        let mut level = 100_u32;
        for at in 4..14 {
            let next = 1 + rng.below(100);
            kraken_bid_level(&mut sim, at, at, next.into());
            if next < level {
                let qty = 1 + rng.below(level - next);
                if qty > 1 {
                    reports.push((at, qty / 2));
                }
                reports.push((at, qty - qty / 2));
            }
            history.push((next, 0_u32));
            level = next;
        }
        rng.shuffle(&mut reports);
        let mut filled = 0.;
        for (at, qty) in reports {
            kraken_sell(&mut sim, 26, at, qty.into());
            filled += filled_quantities(&sim.poll_events())
                .iter()
                .map(|(_, q)| q)
                .sum::<f64>();
            history[(at - 4) as usize].1 += qty;
            // Rebuild from the original queue after each report. Trades
            // consume the front before each remaining cancellation.
            let mut public = 50_u32;
            let mut reached = 0;
            for &(displayed, traded) in &history {
                reached += traded.saturating_sub(public);
                public = public.saturating_sub(traded).min(displayed);
            }
            assert_eq!(
                filled,
                f64::from(reached.min(3)),
                "seed {seed}: {history:?}"
            );
            if reached < 3 {
                assert_eq!(
                    ahead(&sim, "bid"),
                    Some(public.into()),
                    "seed {seed}: {history:?}"
                );
            }
        }
    }
}
