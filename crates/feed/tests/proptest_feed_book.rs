//! Differential property tests comparing `Feed` order book state against a
//! trivial `BTreeMap` reference model under randomized snapshots, single-level
//! updates, and multi-level batch updates (`apply_level_batch`).

use monte_core::Side;
use monte_feed::{BookUpdate, Feed, FeedBookLevel, MultiLevelBookUpdate};
use proptest::prelude::*;
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
enum Op {
    Snapshot {
        bids: Vec<(u16, u16)>,
        asks: Vec<(u16, u16)>,
    },
    Single {
        side: Side,
        price_ticks: u16,
        qty_tenths: u16,
    },
    Batch {
        updates: Vec<(Side, u16, u16)>,
    },
}

fn side_strategy() -> impl Strategy<Value = Side> {
    prop_oneof![Just(Side::Buy), Just(Side::Sell)]
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        1 => (
            prop::collection::vec((1u16..=40, 0u16..=50), 0..=8),
            prop::collection::vec((1u16..=40, 0u16..=50), 0..=8),
        ).prop_map(|(bids, asks)| Op::Snapshot { bids, asks }),
        4 => (side_strategy(), 1u16..=40, 0u16..=50).prop_map(|(side, price_ticks, qty_tenths)| {
            Op::Single {
                side,
                price_ticks,
                qty_tenths,
            }
        }),
        3 => prop::collection::vec((side_strategy(), 1u16..=40, 0u16..=50), 1..=10)
            .prop_map(|updates| Op::Batch { updates }),
    ]
}

fn ticks_to_price(ticks: u16) -> f64 {
    f64::from(ticks) * 0.5
}

fn tenths_to_qty(tenths: u16) -> f64 {
    f64::from(tenths) * 0.1
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn feed_level_book_matches_reference_btreemap(ops in prop::collection::vec(op_strategy(), 1..=60)) {
        // Use max_book_depth_bps = Some(0.0) so all levels are retained without depth pruning.
        let mut feed = Feed::new("TEST.BOOK").with_max_book_depth_bps(Some(0.0));
        let mut ref_bids: BTreeMap<u16, f64> = BTreeMap::new();
        let mut ref_asks: BTreeMap<u16, f64> = BTreeMap::new();

        for (step, op) in ops.into_iter().enumerate() {
            let ts = (step as u64 + 1) * 1_000_000;
            match op {
                Op::Snapshot { bids, asks } => {
                    ref_bids.clear();
                    ref_asks.clear();
                    for (p, q) in bids {
                        let qty = tenths_to_qty(q);
                        if qty > 0.0 {
                            ref_bids.insert(p, qty);
                        } else {
                            ref_bids.remove(&p);
                        }
                    }
                    for (p, q) in asks {
                        let qty = tenths_to_qty(q);
                        if qty > 0.0 {
                            ref_asks.insert(p, qty);
                        } else {
                            ref_asks.remove(&p);
                        }
                    }
                    let bid_levels: Vec<FeedBookLevel> = ref_bids
                        .iter()
                        .rev()
                        .map(|(&p, &q)| FeedBookLevel::aggregate(ticks_to_price(p), q))
                        .collect();
                    let ask_levels: Vec<FeedBookLevel> = ref_asks
                        .iter()
                        .map(|(&p, &q)| FeedBookLevel::aggregate(ticks_to_price(p), q))
                        .collect();
                    feed = Feed::from_levels("TEST.BOOK", bid_levels, ask_levels)
                        .with_max_book_depth_bps(Some(0.0));
                }
                Op::Single { side, price_ticks, qty_tenths } => {
                    let price = ticks_to_price(price_ticks);
                    let qty = tenths_to_qty(qty_tenths);
                    feed.apply_book_update(&BookUpdate::new(ts, side, price, 0.0, qty));
                    let side_map = match side {
                        Side::Buy => &mut ref_bids,
                        Side::Sell => &mut ref_asks,
                    };
                    if qty > 0.0 {
                        side_map.insert(price_ticks, qty);
                    } else {
                        side_map.remove(&price_ticks);
                    }
                }
                Op::Batch { updates } => {
                    let mut batch = Vec::with_capacity(updates.len());
                    for (side, price_ticks, qty_tenths) in updates {
                        let price = ticks_to_price(price_ticks);
                        let qty = tenths_to_qty(qty_tenths);
                        batch.push(BookUpdate::new(ts, side, price, 0.0, qty));
                        let side_map = match side {
                            Side::Buy => &mut ref_bids,
                            Side::Sell => &mut ref_asks,
                        };
                        if qty > 0.0 {
                            side_map.insert(price_ticks, qty);
                        } else {
                            side_map.remove(&price_ticks);
                        }
                    }
                    feed.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(ts, batch));
                }
            }

            // 1. Bids strictly descending, asks strictly ascending; every level positive & finite.
            let bids = feed.buy_book().levels();
            for (a, b) in bids.iter().zip(bids.iter().skip(1)) {
                prop_assert!(a.price > b.price, "bids not strictly descending: {:?}", bids);
            }
            for level in bids {
                prop_assert!(level.price.is_finite() && level.price > 0.0);
                prop_assert!(level.quantity().is_finite() && level.quantity() > 0.0);
            }
            let asks = feed.sell_book().levels();
            for (a, b) in asks.iter().zip(asks.iter().skip(1)) {
                prop_assert!(a.price < b.price, "asks not strictly ascending: {:?}", asks);
            }
            for level in asks {
                prop_assert!(level.price.is_finite() && level.price > 0.0);
                prop_assert!(level.quantity().is_finite() && level.quantity() > 0.0);
            }

            // 2. Crossed-book predicate agrees with top-of-book.
            let expected_crossed = match (bids.front(), asks.front()) {
                (Some(b), Some(a)) => b.price > a.price,
                _ => false,
            };
            prop_assert_eq!(feed.is_crossed(), expected_crossed);

            // 3. Differential check against reference BTreeMap.
            let expected_bids: Vec<(f64, f64)> = ref_bids
                .iter()
                .rev()
                .map(|(&p, &q)| (ticks_to_price(p), q))
                .collect();
            let actual_bids: Vec<(f64, f64)> = bids
                .iter()
                .map(|l| (l.price, l.quantity()))
                .collect();
            prop_assert_eq!(actual_bids, expected_bids);

            let expected_asks: Vec<(f64, f64)> = ref_asks
                .iter()
                .map(|(&p, &q)| (ticks_to_price(p), q))
                .collect();
            let actual_asks: Vec<(f64, f64)> = asks
                .iter()
                .map(|l| (l.price, l.quantity()))
                .collect();
            prop_assert_eq!(actual_asks, expected_asks);
        }
    }
}
