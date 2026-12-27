//! Differential test of PT asks and their dual YT bids using real book redraws.
//! The oracle answers prefix queries from the last resize and a single count of
//! intervening fills. It never reads simulator state, diff metadata or ranges.
use super::*;
use rand::{Rng, SeedableRng, rngs::StdRng};

#[derive(Default)]
pub(super) struct Reference {
    // Latest end of each quoted level, in order from the best price.
    // A fee increase can leave just one interior quote or no quotes at all.
    grid: Vec<f64>,
    // (slice capacity, quantity taken) immediately after the previous resize.
    slices: Vec<(f64, f64)>,
    pub(super) fills: f64,
}

impl Reference {
    pub(super) fn observe(&mut self, levels: &[FeedBookLevel]) {
        let mut depth = 0.0;
        for (i, level) in levels.iter().enumerate() {
            depth += level.quantity();
            if i == self.grid.len() {
                self.grid.push(depth);
            } else {
                self.grid[i] = depth;
            }
        }
    }

    pub(super) fn consumed(&self, depth: f64) -> f64 {
        let mut remaining = depth;
        let mut total = self.fills;
        for &(capacity, taken) in &self.slices {
            total += remaining.min(taken);
            remaining = (remaining - capacity).max(0.0);
        }
        total.min(depth)
    }

    /// Another swap took `taken` from the front of the curve, or put it back
    /// there when negative.
    pub(super) fn advance(&mut self, taken: f64) {
        // Earlier fills took the first free units of each slice.
        for (capacity, used) in &mut self.slices {
            let fill = self.fills.min(*capacity - *used);
            *used += fill;
            self.fills -= fill;
        }
        if self.slices.is_empty() {
            self.slices.push((f64::INFINITY, self.fills));
        }
        self.fills = 0.0;
        if taken < 0.0 {
            self.slices.insert(0, (-taken, 0.0));
        }
        let mut taken = taken.max(0.0);
        for (capacity, used) in &mut self.slices {
            let gone = taken.min(*capacity);
            *capacity -= gone;
            *used = (*used - gone).max(0.0);
            taken -= gone;
        }
        self.grid.clear();
    }

    pub(super) fn resize(&mut self, scale: f64) {
        let mut slices = Vec::new();
        let mut start = 0.0;
        for &end in &self.grid {
            let capacity = (end - start) * scale;
            let taken = self.consumed(end) - self.consumed(start);
            slices.push((capacity, taken.min(capacity)));
            start = end;
        }
        // Quiet drift can move the last observed boundary inside a past fill.
        // No known slice capacity limits the remaining hidden quantity.
        let hidden = self.consumed(f64::INFINITY) - self.consumed(start);
        slices.push((f64::INFINITY, hidden));
        self.slices = slices;
        self.fills = 0.0;
        for end in &mut self.grid {
            *end *= scale;
        }
    }
}

#[test]
fn randomized_curve_sequences_match_prefix_accounting() {
    for seed in 0..4096 {
        let mut rng = StdRng::seed_from_u64(seed);
        let yt = seed % 2 == 1;
        let mut state = balanced_pool();
        state.total_pt = 960_000 * WAD;
        state.total_sy = 40_000 * WAD;
        state.last_ln_implied_rate = 1_545_000_000_000_000;
        let mut now = (state.expiry - 30 * 86400) * 1_000_000_000;
        let mut book = PendlePoolBook::new(if yt { yt_market() } else { pt_market() }, state, now);
        let snapshot = book.book_snapshot(now);
        let mut sim = OrderBookExchangeSimulator::new(
            snapshot.instrument.clone(),
            OrderBookExchangeSimulatorConfig::new(0, 0),
        );
        sim.on_book_snapshot(&snapshot);
        let mut oracle = Reference::default();
        for step in 0..24 {
            let image = book.book_snapshot(now);
            let levels = if yt { &image.bids } else { &image.asks };
            oracle.observe(levels);
            let action = match step {
                0 | 23 => 0,
                22 => 4, // expose and sweep the remaining depth at the end
                _ => rng.random_range(0..13),
            };
            if action < 4 && !levels.is_empty() {
                let n = if step == 23 {
                    levels.len()
                } else {
                    rng.random_range(1..=levels.len())
                };
                let depth: f64 = levels[..n].iter().map(|l| l.quantity()).sum();
                let qty = if step == 23 {
                    depth
                } else {
                    depth * rng.random_range(0.1..1.5)
                };
                let expected = qty.min(depth - oracle.consumed(depth));
                let actual = ioc(
                    if yt { Side::Sell } else { Side::Buy },
                    &mut sim,
                    &image,
                    &format!("order-{step}"),
                    levels[n - 1].price,
                    qty,
                );
                assert!(
                    (actual - expected).abs() < 1e-7,
                    "seed={seed} step={step} levels={n} filled={actual} expected={expected}"
                );
                oracle.fills += expected;
                continue;
            }
            now += 60_000_000_000;
            let mut next = book.pool().clone();
            match action {
                4 => next.ln_fee_rate_root = 1_000_000_000_000_000,
                5 => next.ln_fee_rate_root = 1_475_000_000_000_000,
                6 => next.ln_fee_rate_root = 2_000_000_000_000_000,
                7 => next.py_index += 100_000_000_000_000,
                8 | 9 => {
                    let (num, den) = if action == 8 { (3, 2) } else { (1, 2) };
                    oracle.resize(num as f64 / den as f64);
                    next.total_pt = next.total_pt * num / den;
                    next.total_sy = next.total_sy * num / den;
                    next.total_lp = next.total_lp * num / den;
                }
                10 if !levels.is_empty() => {
                    // A swap inferred from opposite reserve moves shifts the curve.
                    next.total_pt -= WAD;
                    next.total_sy += WAD;
                    next.last_ln_implied_rate -= 1_000_000_000_000;
                    oracle.advance(1.0);
                }
                11 => next.ln_fee_rate_root = 1_530_000_000_000_000,
                _ => {} // time decay alone
            }
            if let Some(update) = book.refresh(next, now, step) {
                sim.on_market_data_update(&update);
            }
        }
    }
}
