//! Distinguish the clock used to match reductions from local arrival time.
use super::*;

const HL: &str = "HYPERLIQUID.BTCUSDCP";
const ATLAS: &str = "ATLAS.BTCUSDTP";
const UPBIT: &str = "UPBIT.BTCUSDT";

fn book(sim: &mut OrderBookExchangeSimulator, ms: u64, clock: Option<u64>, size: f64, image: bool) {
    let t = ms * MS;
    let mut update = if image {
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            t,
            sim.instrument().clone(),
            vec![
                FeedBookLevel::aggregate(100., size),
                FeedBookLevel::aggregate(99., 1.),
            ],
            vec![FeedBookLevel::aggregate(102., 1.)],
        ))
    } else {
        MarketDataUpdate::multi_level_book_update(
            sim.instrument().clone(),
            MultiLevelBookUpdate::new(t, vec![BookUpdate::new(t, Side::Buy, 100., 0., size)]),
        )
    };
    update.header.venue_timestamp_ns = clock;
    update.header.source_sequence = clock;
    sim.on_market_data_update(&update);
}

fn sell(sim: &mut OrderBookExchangeSimulator, ms: u64, clock: Option<u64>, size: f64) {
    let mut update = MarketDataUpdate::trade_update(
        sim.instrument().clone(),
        TradeUpdate::new(ms * MS, Side::Sell, 100., size),
    );
    update.header.source_sequence = clock;
    // ATLAS trade time need not fall within the book's timestamp interval.
    update.header.venue_timestamp_ns = if sim.instrument().as_str() == ATLAS {
        Some(1)
    } else {
        clock
    };
    sim.on_market_data_update(&update);
}

#[test]
fn book_first_print_matches_only_its_own_block_or_interval() {
    for (venue, image, eligible, ineligible) in [
        (HL, false, 20, 19),
        (ATLAS, false, 11, 10),
        (UPBIT, true, 11, 10),
        (ATLAS, false, 20, 21),
        (UPBIT, true, 20, 21),
    ] {
        for (at, expected) in [(eligible, 3.), (ineligible, 1.)] {
            let mut sim = level_simulator(venue);
            book(&mut sim, 1, Some(10), 5., image);
            sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
                .unwrap();
            book(&mut sim, 3, Some(20), 3., image);
            sell(&mut sim, 4, Some(at), 2.);
            assert_eq!(ahead(&sim, "bid"), Some(expected), "{venue} {at}");
        }
    }
}

#[test]
fn older_block_cannot_consume_another_blocks_drop_or_fill_a_late_joiner() {
    let mut sim = level_simulator(HL);
    book(&mut sim, 1, Some(10), 5., true);
    book(&mut sim, 2, Some(20), 0., false);
    sim.submit_order(3 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    book(&mut sim, 4, Some(30), 1., false);
    book(&mut sim, 5, Some(40), 0., false);
    sell(&mut sim, 6, Some(40), 1.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("bid".into(), 1.)]
    );
    sell(&mut sim, 7, Some(20), 5.);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
}

#[test]
fn receive_time_fallback_preserves_untimed_changes_and_slow_hyperliquid_images() {
    for (venue, image, drop, trade) in [
        (HL, true, Some(20), Some(30)),
        (HL, false, None, Some(30)),
        (HL, false, Some(20), None),
        (ATLAS, false, None, Some(30)),
        (UPBIT, true, None, Some(30)),
        (COINBASE, false, Some(20), Some(30)),
    ] {
        let mut sim = level_simulator(venue);
        book(&mut sim, 1, Some(10), 5., image);
        sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
            .unwrap();
        book(&mut sim, 3, drop, 3., image);
        sell(&mut sim, 4, trade, 2.);
        assert_eq!(ahead(&sim, "bid"), Some(3.), "{venue}");
    }
}

#[test]
fn exchange_metadata_does_not_extend_the_receive_window() {
    for (venue, image, lead) in [(HL, false, 5), (ATLAS, false, 15), (UPBIT, true, 60)] {
        for (delay, expected) in [(lead, 3.), (lead + 1, 1.)] {
            let mut sim = level_simulator(venue);
            book(&mut sim, 1, Some(10), 5., image);
            sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
                .unwrap();
            book(&mut sim, 3, Some(20), 3., image);
            sell(&mut sim, 3 + delay, Some(20), 2.);
            assert_eq!(ahead(&sim, "bid"), Some(expected), "{venue}");
        }
    }
}

#[test]
fn unlabelled_print_can_span_several_blocks_before_an_order_joined() {
    let mut sim = level_simulator(HL);
    book(&mut sim, 1, Some(10), 5., true);
    book(&mut sim, 2, Some(20), 3., false);
    book(&mut sim, 3, Some(30), 1., false);
    sim.submit_order(4 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    sell(&mut sim, 5, None, 4.);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
    assert_eq!(ahead(&sim, "bid"), Some(1.));
}

#[test]
fn labelled_print_cannot_spill_into_the_following_interval() {
    for (venue, image) in [(ATLAS, false), (UPBIT, true)] {
        let mut sim = level_simulator(venue);
        book(&mut sim, 1, Some(10), 5., image);
        book(&mut sim, 2, Some(20), 3., image);
        book(&mut sim, 3, Some(30), 1., image);
        sim.submit_order(4 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
            .unwrap();
        sell(&mut sim, 5, Some(20), 4.);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 1.)]
        );
        sell(&mut sim, 6, Some(25), 2.);
        assert!(filled_quantities(&sim.poll_events()).is_empty());
    }
}

#[test]
fn atlas_uses_the_last_observation_of_the_traded_level() {
    let mut sim = level_simulator(ATLAS);
    book(&mut sim, 1, Some(10), 5., true);
    sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 2.))
        .unwrap();
    let mut ask = MarketDataUpdate::multi_level_book_update(
        sim.instrument().clone(),
        MultiLevelBookUpdate::new(
            3 * MS,
            vec![BookUpdate::new(3 * MS, Side::Sell, 102., 1., 2.)],
        ),
    );
    ask.header.source_sequence = Some(19);
    sim.on_market_data_update(&ask);
    book(&mut sim, 4, Some(20), 3., false);
    sell(&mut sim, 5, Some(15), 2.);
    assert_eq!(ahead(&sim, "bid"), Some(3.));
}

#[test]
fn a_trade_before_its_update_advances_the_ask_only_once() {
    for (venue, image) in [(HL, false), (ATLAS, false), (UPBIT, true)] {
        let mut sim = level_simulator(venue);
        let ask = |ms: u64, quantity: f64| {
            let t = ms * MS;
            let mut update = if image || ms == 1 {
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    t,
                    venue,
                    vec![FeedBookLevel::aggregate(99., 1.)],
                    vec![FeedBookLevel::aggregate(100., quantity)],
                ))
            } else {
                MarketDataUpdate::multi_level_book_update(
                    venue,
                    MultiLevelBookUpdate::new(
                        t,
                        vec![BookUpdate::new(t, Side::Sell, 100., 5., quantity)],
                    ),
                )
            };
            update.header.source_sequence = Some(ms);
            update.header.venue_timestamp_ns = Some(ms);
            update
        };
        sim.on_market_data_update(&ask(1, 5.));
        sim.submit_order(2 * MS, GenericOrder::new("ask", Side::Sell, 100., 2.))
            .unwrap();
        let mut buy =
            MarketDataUpdate::trade_update(venue, TradeUpdate::new(3 * MS, Side::Buy, 100., 2.));
        buy.header.venue_timestamp_ns = Some(4);
        buy.header.source_sequence = Some(4);
        sim.on_market_data_update(&buy);
        assert_eq!(ahead(&sim, "ask"), Some(3.));
        sim.on_market_data_update(&ask(4, 3.));
        assert_eq!(ahead(&sim, "ask"), Some(3.), "{venue}");
        assert!(filled_quantities(&sim.poll_events()).is_empty());
    }
}

// All joins leave again before the next order enters. Track each bid's
// initial public queue in integer lots, independently of book grouping.
fn shuffled_clock(seed: u64, venue: &str) {
    let mut rng = super::shuffled_trades::Rng(seed);
    let initial = 1 + rng.below(30);
    let image = venue == UPBIT;
    let mut sim = level_simulator(venue);
    book(&mut sim, 1, Some(1), initial.into(), image);
    let mut reports = Vec::new();
    let mut remaining = [1 + rng.below(12), 1 + rng.below(12), 1 + rng.below(12)];
    let ids = ["first", "second", "third"];
    let mut depth = [initial; 3];
    let mut at = 10;
    for (index, id) in ids.iter().enumerate() {
        sim.submit_order(
            2 * MS,
            GenericOrder::new(*id, Side::Buy, 100., remaining[index].into()),
        )
        .unwrap();
        sim.advance_to(2 * MS);
        for _ in 0..1 + rng.below(4) {
            at += 10;
            let joined = 1 + rng.below(16);
            book(&mut sim, 2, Some(at - 5), (initial + joined).into(), image);
            book(&mut sim, 2, Some(at), initial.into(), image);
            let mut volume = rng.below(joined + 1);
            while volume > 0 {
                let size = 1 + rng.below(volume);
                let label = if venue == HL {
                    at
                } else {
                    at - rng.below(5) as u64
                };
                reports.push((label, index + 1, size));
                volume -= size;
            }
        }
    }
    // This sell was not shown by any reduction. It may arrive before
    // the delayed reports and spend some of the same public depth.
    reports.push((at + 10, 3, 1 + rng.below(20)));
    rng.shuffle(&mut reports);
    for (step, &(label, eligible, quantity)) in reports.iter().enumerate() {
        sell(&mut sim, 3, Some(label), quantity.into());
        let mut expected = vec![];
        let mut used = 0;
        for i in 0..eligible {
            let public = quantity.min(depth[i]);
            depth[i] -= public;
            let fill = remaining[i].min(quantity.saturating_sub(public + used));
            if fill > 0 {
                remaining[i] -= fill;
                used += fill;
                expected.push((ids[i].to_string(), f64::from(fill)));
            }
        }
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            expected,
            "{venue} {seed} {step} {reports:?}"
        );
        for i in 0..3 {
            if remaining[i] > 0 {
                assert_eq!(
                    ahead(&sim, ids[i]),
                    Some(depth[i].into()),
                    "{venue} {seed} {step} {}",
                    ids[i]
                );
            }
        }
    }
}

#[test]
fn shuffled_clocks_respect_join_times_and_depth() {
    for seed in 1..=512 {
        for venue in [ATLAS, UPBIT, HL] {
            shuffled_clock(seed, venue);
        }
    }
}

#[test]
#[ignore = "extended differential run"]
fn shuffled_clocks_extended() {
    for seed in 513..=10_000 {
        for venue in [ATLAS, UPBIT, HL] {
            shuffled_clock(seed, venue);
        }
    }
}

#[test]
fn mixed_labels_follow_each_cutoff_in_receipt_order() {
    for qty in [2, 4, 6] {
        let mut sim = level_simulator(ATLAS);
        book(&mut sim, 1, Some(10), 10., true);
        book(&mut sim, 2, None, 8., false);
        sim.submit_order(3 * MS, GenericOrder::new("better", Side::Buy, 101., 6.))
            .unwrap();
        book(&mut sim, 4, Some(20), 6., false);
        sim.submit_order(5 * MS, GenericOrder::new("best", Side::Buy, 101.5, 6.))
            .unwrap();
        book(&mut sim, 6, None, 4., false);
        sell(&mut sim, 7, None, qty as f64);
        let mut expected = vec![];
        if qty >= 4 {
            expected.push(("better".into(), 2.));
        }
        if qty == 6 {
            expected.push(("best".into(), 2.));
        }
        assert_eq!(filled_quantities(&sim.poll_events()), expected);
    }
}

#[test]
fn atlas_uses_one_lower_bound_for_a_repeated_price_in_a_packet() {
    let mut sim = level_simulator(ATLAS);
    book(&mut sim, 1, Some(10), 5., true);
    let mut packet = MarketDataUpdate::multi_level_book_update(
        sim.instrument().clone(),
        MultiLevelBookUpdate::new(
            2 * MS,
            vec![
                BookUpdate::new(2 * MS, Side::Buy, 100., 5., 8.),
                BookUpdate::new(2 * MS, Side::Buy, 100., 8., 5.),
            ],
        ),
    );
    packet.header.source_sequence = Some(20);
    sim.on_market_data_update(&packet);
    sim.submit_order(3 * MS, GenericOrder::new("better", Side::Buy, 101., 2.))
        .unwrap();
    sell(&mut sim, 4, Some(15), 3.);
    assert!(filled_quantities(&sim.poll_events()).is_empty());
}

#[test]
fn an_unsequenced_rise_keeps_the_last_known_atlas_sequence() {
    let mut sim = level_simulator(ATLAS);
    book(&mut sim, 1, Some(10), 5., true);
    book(&mut sim, 2, Some(20), 6., false);
    book(&mut sim, 3, None, 8., false);
    book(&mut sim, 4, Some(30), 5., false);
    sim.submit_order(5 * MS, GenericOrder::new("better", Side::Buy, 101., 2.))
        .unwrap();
    sell(&mut sim, 6, Some(15), 3.);
    assert_eq!(
        filled_quantities(&sim.poll_events()),
        vec![("better".into(), 2.)]
    );
}

#[test]
fn atlas_remembers_the_sequence_across_an_unlabelled_readd() {
    for deletion in [Some(20), None] {
        let mut sim = level_simulator(ATLAS);
        book(&mut sim, 1, Some(10), 5., true);
        book(&mut sim, 2, Some(19), 6., false);
        book(&mut sim, 3, deletion, 0., false);
        sell(&mut sim, 4, deletion, 6.);
        book(&mut sim, 5, None, 8., false);
        book(&mut sim, 6, Some(30), 5., false);
        sim.submit_order(7 * MS, GenericOrder::new("better", Side::Buy, 101., 2.))
            .unwrap();
        sell(&mut sim, 8, Some(15), 3.);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("better".into(), 2.)]
        );
    }
}
