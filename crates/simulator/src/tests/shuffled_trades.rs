//! An integer queue oracle for an aggregate feed with independently
//! reordered book and trade channels. Generate only observable cancels:
//! a join behind us leaves again, or the whole level disappears.
use super::*;

const IDS: [[&str; 2]; 3] = [["a", "b"], ["c", "d"], ["e", "f"]];

pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn below(&mut self, n: u32) -> u32 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 32) as u32 % n
    }
    pub(super) fn shuffle<T>(&mut self, values: &mut [T]) {
        for i in (1..values.len()).rev() {
            values.swap(i, self.below(i as u32 + 1) as usize);
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Print {
    level: usize,
    at: Timestamp,
    size: u32,
    // A trade explaining a drop after a wipe cannot consume any
    // of the public queue present when our orders joined.
    after_wipe: bool,
}

#[derive(Debug)]
struct Queue {
    public: u32,
    remaining: [u32; 2],
    through: Option<Timestamp>,
    wiped: bool,
}

impl Queue {
    fn fill(&mut self, level: usize, mut volume: u32, fills: &mut Vec<(String, f64)>) -> u32 {
        let start = volume;
        for (&id, left) in IDS[level].iter().zip(&mut self.remaining) {
            let size = volume.min(*left);
            if size > 0 {
                fills.push((id.into(), size as f64));
                *left -= size;
                volume -= size;
            }
        }
        start - volume
    }
}

// Compute the contra order's walk directly. Public trades describe a
// market without our orders, so they advance public depth by their full
// size, but only the residual after better fills can reach our orders.
fn execute(queues: &mut [Queue], print: Print) -> Vec<(String, f64)> {
    let mut fills = Vec::new();
    let mut better = 0;
    for (level, q) in queues.iter_mut().take(print.level).enumerate() {
        q.public = 0;
        q.through = Some(q.through.unwrap_or(0).max(print.at));
        better += q.fill(level, print.size - better, &mut fills);
    }
    let q = &mut queues[print.level];
    if q.through.is_none_or(|at| print.at > at) {
        let consumed = if print.after_wipe {
            0
        } else {
            q.public.min(print.size)
        };
        q.public -= consumed;
        q.fill(
            print.level,
            print.size.saturating_sub(consumed + better),
            &mut fills,
        );
    }
    fills
}

fn run(seed: u64) {
    let mut rng = Rng(seed);
    let side = if rng.below(2) == 0 {
        Side::Buy
    } else {
        Side::Sell
    };
    let price = |i: usize| {
        if side == Side::Buy {
            103. - i as f64
        } else {
            101. + i as f64
        }
    };
    let mut sim = level_simulator("KRAKEN.BTCUSDP");
    let mut queues = std::array::from_fn::<_, 3, _>(|_| Queue {
        public: 1 + rng.below(15),
        remaining: [1 + rng.below(12), 1 + rng.below(15)],
        through: None,
        wiped: false,
    });
    let mut initial = vec![(Side::Buy, 99., 1.), (Side::Sell, 105., 1.)];
    for (i, q) in queues.iter().enumerate() {
        initial.push((side, price(i), q.public as f64));
    }
    level_changes(&mut sim, MS, &initial);
    for (i, q) in queues.iter().enumerate() {
        for (id, qty) in IDS[i].into_iter().zip(q.remaining) {
            sim.submit_order(2 * MS, GenericOrder::new(id, side, price(i), qty as f64))
                .unwrap();
        }
    }
    sim.advance_to(2 * MS);
    sim.poll_events();
    let mut t = 3 * MS;
    let mut stamps: Vec<_> = (1..=6 + rng.below(10)).collect();
    rng.shuffle(&mut stamps);
    let mut prints = vec![];
    for stamp in stamps {
        let level = rng.below(3) as usize;
        let q = &mut queues[level];
        let base = if q.wiped { 0 } else { q.public };
        let wipe = base > 0 && rng.below(5) == 0;
        let size = if wipe { base } else { 1 + rng.below(12) };
        let at = u64::from(stamp) * 1000;
        let mut change = |amount: u32| {
            t += 1000;
            let mut update = MarketDataUpdate::multi_level_book_update(
                sim.instrument().clone(),
                MultiLevelBookUpdate::new(
                    t,
                    vec![BookUpdate::new(t, side, price(level), 0., amount as f64)],
                ),
            );
            update.header.venue_timestamp_ns = Some(at);
            sim.on_market_data_update(&update);
        };
        if !wipe {
            change(base + size);
        }
        change(if wipe { 0 } else { base });
        // Unprinted volume remains canceled. Split some executions
        // into partial reports that may straddle other batches.
        let mut traded = rng.below(size + 1);
        while traded > 0 {
            let part = 1 + rng.below(traded);
            prints.push(Print {
                level,
                at,
                size: part,
                after_wipe: q.wiped,
            });
            traded -= part;
        }
        q.wiped |= wipe;
    }
    rng.shuffle(&mut prints);
    for (step, &print) in prints.iter().enumerate() {
        if rng.below(5) == 0 {
            let i = rng.below(3) as usize;
            let j = rng.below(2) as usize;
            if queues[i].remaining[j] > 0 {
                t += 1000;
                sim.cancel_order(t, GenericCancel::new(IDS[i][j], None))
                    .unwrap();
                sim.advance_to(t);
                queues[i].remaining[j] = 0;
            }
        }
        t += 1000;
        let mut trade = MarketDataUpdate::trade_update(
            sim.instrument().clone(),
            TradeUpdate::new(
                t,
                opposite_side(side),
                price(print.level),
                print.size as f64,
            ),
        );
        trade.header.venue_timestamp_ns = Some(print.at);
        sim.on_market_data_update(&trade);
        let expected = execute(&mut queues, print);
        let actual = filled_quantities(&sim.poll_events());
        assert_eq!(
            actual, expected,
            "seed {seed} step {step} {side:?} {prints:?}"
        );
        for (i, q) in queues.iter().enumerate() {
            for (&id, &left) in IDS[i].iter().zip(&q.remaining) {
                let live = sim.live_order(&id.into());
                assert_eq!(
                    live.map(|o| o.remaining_size).unwrap_or_default(),
                    left as f64,
                    "seed {seed} step {step} {id}"
                );
                if left > 0 {
                    assert_eq!(
                        ahead(&sim, id),
                        Some(if q.wiped { 0. } else { q.public as f64 }),
                        "seed {seed} step {step} {id}"
                    );
                }
            }
        }
    }
}

#[test]
fn shuffled_trades_match_integer_queues() {
    for seed in 1..=2048 {
        run(seed);
    }
}

#[test]
#[ignore = "extended differential run"]
fn shuffled_trades_extended() {
    for seed in 2049..=100_000 {
        run(seed);
    }
}

// Seed 1 can be reduced to two drops. Eight sell units reach a bid
// behind five units even when the last five are reported first.
#[test]
fn a_later_print_cannot_spend_the_same_five_units_twice() {
    for last_drop in [false, true] {
        let mut sim = kraken_bid_with_five_ahead();
        kraken_bid_level(&mut sim, 4, 4, 5.);
        if last_drop {
            kraken_bid_level(&mut sim, 5, 5, 0.);
        }
        kraken_sell(&mut sim, 6, 5, 5.);
        assert!(filled_quantities(&sim.poll_events()).is_empty());
        kraken_sell(&mut sim, 7, 4, 3.);
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 3.)],
            "last_drop={last_drop}"
        );
    }
}

#[test]
fn a_partial_cancellation_stays_ahead_when_the_sells_arrive_reversed() {
    for order in [
        [4, 5, 6],
        [4, 6, 5],
        [5, 4, 6],
        [5, 6, 4],
        [6, 4, 5],
        [6, 5, 4],
    ] {
        let mut sim = bid_behind_five("KRAKEN.BTCUSDP");
        for (t, q) in [(3, 6.), (4, 5.), (5, 3.), (6, 6.), (6, 3.)] {
            kraken_bid_level(&mut sim, t, t, q);
        }
        for (i, at) in order.into_iter().enumerate() {
            kraken_sell(&mut sim, 10 + i as u64, at, if at == 6 { 3. } else { 1. });
        }
        // The middle reduction removed two units ahead. One traded
        // and one canceled. Five traded against four remaining units.
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 1.)],
            "{order:?}"
        );
    }
}

// Recompute cumulative fills from the original book after each report.
// A size change that reverses a join cancels behind. For the other
// reductions all displayed units were ahead when the book was observed.
// After the first trade report we add only exact join reversals.
fn partial_cancels(seed: u64) {
    let mut rng = Rng(seed);
    let mut sim = level_simulator("KRAKEN.BTCUSDP");
    let initial = 5 + rng.below(21);
    level_changes(
        &mut sim,
        MS,
        &[(Side::Buy, 100., initial.into()), (Side::Sell, 105., 1.)],
    );
    sim.submit_order(2 * MS, GenericOrder::new("bid", Side::Buy, 100., 500.))
        .unwrap();
    let mut level = initial;
    let mut history = vec![];
    let mut reports = vec![];
    let mut total = 0.;
    for step in 0..18 {
        let t = 3 + step;
        if step < 6 || (step < 12 && rng.below(2) == 0) {
            let cancel_ahead = if step < 6 && level > 1 && rng.below(2) == 0 {
                1 + rng.below(level - 1)
            } else {
                0
            };
            let size = if cancel_ahead > 0 {
                level -= cancel_ahead;
                cancel_ahead
            } else {
                let size = 1 + rng.below(9);
                kraken_bid_level(&mut sim, t, t, (level + size).into());
                size
            };
            kraken_bid_level(&mut sim, t, t, level.into());
            let mut printed = rng.below(size + 1);
            while printed > 0 {
                let part = 1 + rng.below(printed);
                reports.push((history.len(), t, part));
                printed -= part;
            }
            history.push((cancel_ahead, 0u32));
        }
        if step < 6 {
            continue;
        }
        while !reports.is_empty() {
            let i = rng.below(reports.len() as u32) as usize;
            let (index, at, part) = reports.swap_remove(i);
            history[index].1 += part;
            kraken_sell(&mut sim, t, at, part.into());
            total += filled_quantities(&sim.poll_events())
                .iter()
                .map(|(_, q)| q)
                .sum::<f64>();
            let mut front = initial;
            let mut reached = 0;
            for &(cancel, reported) in &history {
                reached += reported.saturating_sub(front);
                front = front.saturating_sub(cancel.max(reported));
            }
            assert!(
                (total - reached as f64).abs() <= crate::util::QTY_EPSILON
                    && (ahead(&sim, "bid").unwrap() - front as f64).abs()
                        <= crate::util::QTY_EPSILON,
                "seed {seed} {index} {at} {part} {history:?} got {total} expected {reached}, depth {:?} expected {front}",
                ahead(&sim, "bid")
            );
            if step < 17 {
                break;
            }
        }
    }
}

#[test]
fn partial_cancels_match_chronological_totals() {
    for seed in 1..=1024 {
        partial_cancels(seed);
    }
}

#[test]
#[ignore = "extended differential run"]
fn partial_cancels_extended() {
    for seed in 1025..=20_000 {
        partial_cancels(seed);
    }
}

#[test]
fn a_fractional_cancellation_can_displace_a_trade_first_print() {
    for order in [[4, 5], [5, 4]] {
        let mut sim = kraken_bid_with_five_ahead();
        kraken_bid_level(&mut sim, 4, 4, 4.);
        assert_eq!(ahead(&sim, "bid"), Some(3.4375));
        for (i, at) in order.into_iter().enumerate() {
            kraken_sell(
                &mut sim,
                10 + i as u64,
                at,
                if at == 5 { 3.4375 } else { 1. },
            );
        }
        // Of the four-unit drop, 1.5625 was attributed to cancellations
        // ahead. One traded unit restores 1.5625 / 4 of that estimate.
        assert_eq!(
            filled_quantities(&sim.poll_events()),
            vec![("bid".into(), 0.609375)]
        );
    }
}
