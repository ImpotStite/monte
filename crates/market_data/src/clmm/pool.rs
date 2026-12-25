//! One pool's state, as the pool manager holds it: its price, its tick, the
//! liquidity active at that tick, its protocol fee, and how much liquidity
//! starts or ends at each initialized tick.
use super::math::sqrt_price_x96_at_tick;
use anyhow::{Result, bail, ensure};
use num_bigint::{BigInt, BigUint};
use num_traits::ToPrimitive;
use std::collections::BTreeMap;
use std::ops::Bound;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PoolState {
    pub sqrt_price_x96: BigUint,
    /// The tick whose range the price is in. A swap down that ends exactly
    /// on a tick boundary leaves the pool one tick below it, with the price
    /// at the top of its range.
    pub tick: i32,
    /// The liquidity active over `tick`'s range.
    pub liquidity: u128,
    /// The protocol's cut, zero-for-one in the low 12 bits and one-for-zero
    /// in the next 12.
    pub protocol_fee: u32,
    /// Swap fee in pips of a Slipstream pool (`None` for fixed-fee v3/v4):
    /// what its last swap paid, or `fee()` where that was read since.
    pub dynamic_fee_pips: Option<u32>,
    /// Unstaked LP fee skim in pips for Slipstream pools (`None` for v3/v4).
    pub unstaked_fee_pips: Option<u32>,
    /// `liquidityNet` by tick: what crossing the tick upwards adds to the
    /// active liquidity. Only nonzero entries are kept.
    pub net: BTreeMap<i32, i128>,
}

impl PoolState {
    /// A pool with no price and no liquidity: what a market has before
    /// anything is recovered for it. It draws an empty book.
    pub(crate) fn empty() -> Self {
        Self {
            sqrt_price_x96: BigUint::default(),
            tick: 0,
            liquidity: 0,
            protocol_fee: 0,
            dynamic_fee_pips: None,
            unstaked_fee_pips: None,
            net: BTreeMap::new(),
        }
    }

    /// Whether this is [`Self::empty`]'s pool, with no price.
    pub(crate) fn is_empty(&self) -> bool {
        self.sqrt_price_x96 == BigUint::default()
    }

    /// The state a `Swap` event leaves the pool in. A swap changes no
    /// position, so the net liquidity by tick is unchanged.
    pub(crate) fn swap(&mut self, sqrt_price_x96: BigUint, liquidity: u128, tick: i32) {
        self.sqrt_price_x96 = sqrt_price_x96;
        self.liquidity = liquidity;
        self.tick = tick;
    }

    /// The fee in pips a swap paid that put in `input` and moved the pool
    /// from this state to `end_price` in `end_tick`.
    ///
    /// The curve's own input over each stretch of constant liquidity follows
    /// from the prices, so the rest of `input` is the fee. The pool rounds
    /// each step to a raw unit, which leaves a range of possible fees: under
    /// one pip for all but dust. The answer is the fee in that range closest
    /// to `known`, so dust keeps `known`, as does a swap this state cannot
    /// explain.
    pub(crate) fn charged_fee_pips(
        &self,
        input: u128,
        end_price: &BigUint,
        end_liquidity: u128,
        end_tick: i32,
        known: u32,
    ) -> u32 {
        self.fee_range(input, end_price, end_liquidity, end_tick)
            .map_or(known, |(low, high)| known.max(low).min(high))
    }

    /// The lowest and highest whole-pip fee that explains a swap.
    fn fee_range(
        &self,
        input: u128,
        end_price: &BigUint,
        end_liquidity: u128,
        end_tick: i32,
    ) -> Option<(u32, u32)> {
        let zero = BigUint::default();
        if input == 0 || self.is_empty() || *end_price == zero || *end_price == self.sqrt_price_x96 {
            return None;
        }
        let rising = *end_price > self.sqrt_price_x96;
        // The ticks crossed, in the order the swap meets them.
        let crossed: Vec<(i32, i128)> = if rising {
            self.net
                .range((Bound::Excluded(self.tick), Bound::Included(end_tick.max(self.tick))))
                .map(|(tick, net)| (*tick, *net))
                .collect()
        } else {
            self.net
                .range((Bound::Excluded(end_tick.min(self.tick)), Bound::Included(self.tick)))
                .rev()
                .map(|(tick, net)| (*tick, net.checked_neg().unwrap_or(i128::MAX)))
                .collect()
        };
        let mut price = self.sqrt_price_x96.clone();
        let mut liquidity = self.liquidity;
        let mut net_input = zero;
        for (tick, delta) in &crossed {
            let edge = sqrt_price_x96_at_tick(*tick);
            net_input += curve_input(liquidity, &price, &edge);
            liquidity = apply_delta(liquidity, *delta)?;
            price = edge;
        }
        if liquidity != end_liquidity {
            return None;
        }
        net_input += curve_input(liquidity, &price, end_price);
        // Besides initialized ticks, a swap stops at the end of each 256-tick
        // bitmap word, at worst (tick spacing 1) every 256 ticks, and once
        // more where it ends. Each step rounds up its input and its fee.
        let words = (i64::from(end_tick) - i64::from(self.tick)).unsigned_abs() / 256 + 1;
        let rounding = BigInt::from(2 * (crossed.len() as u64 + words + 1));
        // What one unit of `sqrtPriceX96` is worth: an exact-input swap can
        // leave that much of its input unused by the curve.
        let liquidity = BigUint::from(liquidity);
        let price_unit = BigInt::from(if rising {
            div_up(liquidity, &(BigUint::from(1u8) << 96))
        } else {
            div_up(liquidity << 96, &(end_price * end_price))
        });
        let pips = BigInt::from(monte_venues::univ4::PIPS_DENOMINATOR);
        let gross = BigInt::from(input);
        let fee = &gross - BigInt::from(net_input);
        let low = div_floor((&fee - price_unit - &rounding) * &pips + &gross - 1, &gross);
        let high = div_floor((fee + rounding) * &pips, &gross);
        let (low, high) = (low.max(BigInt::default()), high.min(BigInt::from(MAX_FEE_PIPS)));
        if low > high {
            return None;
        }
        Some((low.to_u32()?, high.to_u32()?))
    }

    /// Add `delta` liquidity over `lower..upper`, as `ModifyLiquidity` does:
    /// it starts at `lower`, ends at `upper`, and is active now if the pool's
    /// tick is in the range.
    pub(crate) fn modify(&mut self, lower: i32, upper: i32, delta: i128) -> Result<()> {
        ensure!(lower < upper, "liquidity range {lower}..{upper} is empty");
        add_net(&mut self.net, lower, delta)?;
        add_net(
            &mut self.net,
            upper,
            delta.checked_neg().unwrap_or(i128::MAX),
        )?;
        if (lower..upper).contains(&self.tick) {
            self.liquidity = apply_delta(self.liquidity, delta).ok_or_else(|| {
                anyhow::anyhow!(
                    "liquidity {} cannot take {delta} at tick {}",
                    self.liquidity,
                    self.tick
                )
            })?;
        }
        Ok(())
    }

    /// The liquidity active over each tick's range in `from..to`, which must
    /// contain the pool's tick.
    pub(crate) fn liquidity_by_tick(&self, from: i32, to: i32) -> Result<Vec<u128>> {
        ensure!(
            (from..to).contains(&self.tick),
            "ticks {from}..{to} do not contain the pool's tick {}",
            self.tick
        );
        let mut by_tick = vec![0u128; usize::try_from(to - from)?];
        let at = |tick: i32| usize::try_from(tick - from).expect("tick is in range");
        by_tick[at(self.tick)] = self.liquidity;
        // Up: crossing tick `t` upwards adds its net.
        let mut liquidity = self.liquidity;
        let mut nets = self.net.range(self.tick + 1..to).peekable();
        for tick in self.tick + 1..to {
            if let Some((_, net)) = nets.next_if(|(at, _)| **at == tick) {
                liquidity = self.checked(apply_delta(liquidity, *net), tick)?;
            }
            by_tick[at(tick)] = liquidity;
        }
        // Down: leaving tick `t + 1` downwards takes its net away.
        let mut liquidity = self.liquidity;
        let mut nets = self
            .net
            .range((Bound::Excluded(from), Bound::Included(self.tick)))
            .rev()
            .peekable();
        for tick in (from..self.tick).rev() {
            if let Some((_, net)) = nets.next_if(|(at, _)| **at == tick + 1) {
                let removed = net.checked_neg().unwrap_or(i128::MAX);
                liquidity = self.checked(apply_delta(liquidity, removed), tick)?;
            }
            by_tick[at(tick)] = liquidity;
        }
        Ok(by_tick)
    }

    /// Whether `self` and `other` agree on the pool header and on every
    /// initialized tick within `other.tick ± half_width`.
    pub(crate) fn matches_window(&self, other: &Self, half_width: i32) -> bool {
        if self.sqrt_price_x96 != other.sqrt_price_x96
            || self.tick != other.tick
            || self.liquidity != other.liquidity
            || self.protocol_fee != other.protocol_fee
        {
            return false;
        }
        let lo = other.tick.saturating_sub(half_width);
        let hi = other.tick.saturating_add(half_width);
        self.net.range(lo..=hi).eq(other.net.range(lo..=hi))
    }

    fn checked(&self, liquidity: Option<u128>, tick: i32) -> Result<u128> {
        match liquidity {
            Some(liquidity) => Ok(liquidity),
            None => bail!(
                "liquidity over tick {tick} is out of range from {} at tick {}: the pool's \
                 positions are inconsistent",
                self.liquidity,
                self.tick
            ),
        }
    }
}

/// The most a Slipstream pool may charge, 10%, in every version of its factory.
const MAX_FEE_PIPS: u32 = 100_000;

/// The raw input the curve takes moving between two square-root prices:
/// token1 when the price rises, token0 when it falls, rounded up.
fn curve_input(liquidity: u128, from: &BigUint, to: &BigUint) -> BigUint {
    let liquidity = BigUint::from(liquidity);
    if to >= from {
        div_up(liquidity * (to - from), &(BigUint::from(1u8) << 96))
    } else {
        div_up(div_up((liquidity << 96) * (from - to), from), to)
    }
}

fn div_up(value: BigUint, by: &BigUint) -> BigUint {
    (value + by - 1u8) / by
}

fn div_floor(value: BigInt, by: &BigInt) -> BigInt {
    let rest = ((&value % by) + by) % by;
    (value - rest) / by
}

fn add_net(net: &mut BTreeMap<i32, i128>, tick: i32, delta: i128) -> Result<()> {
    let entry = net.entry(tick).or_insert(0);
    *entry = entry
        .checked_add(delta)
        .ok_or_else(|| anyhow::anyhow!("liquidityNet at tick {tick} overflows"))?;
    if *entry == 0 {
        net.remove(&tick);
    }
    Ok(())
}

fn apply_delta(liquidity: u128, delta: i128) -> Option<u128> {
    match delta >= 0 {
        true => liquidity.checked_add(delta.unsigned_abs()),
        false => liquidity.checked_sub(delta.unsigned_abs()),
    }
}

#[cfg(test)]
mod tests {
    use super::super::math::{MAX_TICK, MIN_TICK};
    use super::*;

    fn pool(tick: i32, liquidity: u128) -> PoolState {
        PoolState {
            sqrt_price_x96: BigUint::from(1u8) << 96,
            tick,
            liquidity,
            protocol_fee: 0,
            dynamic_fee_pips: None,
            unstaked_fee_pips: None,
            net: BTreeMap::new(),
        }
    }

    #[test]
    fn liquidity_in_range_is_active_and_out_of_range_is_not() {
        let mut state = pool(0, 0);
        state.modify(-10, 10, 100).unwrap();
        state.modify(10, 20, 7).unwrap();
        assert_eq!(state.liquidity, 100);
        assert_eq!(state.net, BTreeMap::from([(-10, 100), (10, -93), (20, -7)]));
        let by_tick = state.liquidity_by_tick(-12, 22).unwrap();
        let at = |tick: i32| by_tick[(tick + 12) as usize];
        assert_eq!((at(-12), at(-11), at(-10), at(-1)), (0, 0, 100, 100));
        assert_eq!((at(9), at(10), at(19), at(20), at(21)), (100, 7, 7, 0, 0));
    }

    #[test]
    fn removing_a_position_clears_its_ticks() {
        let mut state = pool(5, 0);
        state.modify(0, 10, 50).unwrap();
        state.modify(0, 10, -50).unwrap();
        assert_eq!(state.liquidity, 0);
        assert!(state.net.is_empty());
    }

    /// The range is the tick's own: `upper` is exclusive.
    #[test]
    fn a_range_ending_at_the_pools_tick_is_not_active() {
        let mut state = pool(10, 0);
        state.modify(0, 10, 50).unwrap();
        assert_eq!(state.liquidity, 0);
        state.modify(10, 20, 5).unwrap();
        assert_eq!(state.liquidity, 5);
    }

    #[test]
    fn removing_more_than_is_active_is_refused() {
        let mut state = pool(0, 10);
        assert!(state.modify(-10, 10, -11).is_err());
    }

    #[test]
    fn a_swap_moves_the_pool_without_changing_positions() {
        let mut state = pool(0, 0);
        state.modify(-10, 10, 100).unwrap();
        // Above the range, nothing is active.
        state.swap(BigUint::from(5u8), 0, 12);
        assert_eq!((state.tick, state.liquidity), (12, 0));
        assert_eq!(state.net.len(), 2);
        let by_tick = state.liquidity_by_tick(0, 13).unwrap();
        assert_eq!((by_tick[0], by_tick[9], by_tick[10]), (100, 100, 0));
    }

    #[test]
    fn liquidity_by_tick_at_min_tick_does_not_panic() {
        let mut state = pool(MIN_TICK, 0);
        state.modify(MIN_TICK, MIN_TICK + 10, 100).unwrap();
        let by_tick = state.liquidity_by_tick(MIN_TICK, MIN_TICK + 12).unwrap();
        assert_eq!(by_tick.len(), 12);
        assert_eq!(
            (by_tick[0], by_tick[9], by_tick[10], by_tick[11]),
            (100, 100, 0, 0)
        );
    }

    #[test]
    fn liquidity_by_tick_at_upper_and_single_tick_bounds() {
        let mut state = pool(MAX_TICK - 1, 0);
        state.modify(MAX_TICK - 10, MAX_TICK, 100).unwrap();
        let by_tick = state.liquidity_by_tick(MAX_TICK - 12, MAX_TICK).unwrap();
        assert_eq!(by_tick.len(), 12);
        assert_eq!(
            (by_tick[0], by_tick[1], by_tick[2], by_tick[11]),
            (0, 0, 100, 100)
        );
        // Single-tick window hits both `from == self.tick` and `self.tick + 1 == to`.
        assert_eq!(
            state.liquidity_by_tick(MAX_TICK - 1, MAX_TICK).unwrap(),
            vec![100]
        );
    }

    #[test]
    fn matches_window_checks_headers_and_exact_tick_boundaries() {
        let mut local = pool(0, 0);
        local.modify(-500, 500, 50).unwrap();
        local.modify(-501, 501, 25).unwrap();

        let mut chain = pool(0, 25);
        chain.modify(-500, 500, 50).unwrap();
        assert!(local.matches_window(&chain, 500));

        // Exact boundary ticks (±half_width) ARE compared.
        let mut diff_boundary = chain.clone();
        diff_boundary.net.insert(500, -49);
        assert!(!local.matches_window(&diff_boundary, 500));

        let mut diff_neg_boundary = chain.clone();
        diff_neg_boundary.net.insert(-500, 51);
        assert!(!local.matches_window(&diff_neg_boundary, 500));

        // Header mismatches are detected.
        let mut diff_price = chain.clone();
        diff_price.sqrt_price_x96 += 1u8;
        assert!(!local.matches_window(&diff_price, 500));

        let mut diff_tick = chain.clone();
        diff_tick.tick = 1;
        assert!(!local.matches_window(&diff_tick, 500));

        let mut diff_liq = chain.clone();
        diff_liq.liquidity += 1;
        assert!(!local.matches_window(&diff_liq, 500));

        let mut diff_fee = chain.clone();
        diff_fee.protocol_fee = 1;
        assert!(!local.matches_window(&diff_fee, 500));
    }

    /// `SwapMath.computeSwapStep` and `CLPool.swap`'s loop, in integers: the
    /// swap's input, its output, and the price, tick and liquidity it ends at.
    fn contract_swap(
        state: &PoolState,
        spacing: i32,
        falling: bool,
        exact_input: bool,
        amount: u128,
        fee: u32,
    ) -> (u128, PoolState) {
        let q96 = BigUint::from(1u8) << 96;
        let million = BigUint::from(1_000_000u32);
        let keep = BigUint::from(1_000_000 - fee);
        let mut end = state.clone();
        let mut remaining = BigUint::from(amount);
        let mut input = BigUint::default();
        while remaining != BigUint::default() {
            let word = spacing * 256;
            let next = if falling {
                let bound = end.tick.div_euclid(word) * word;
                let net = end.net.range(bound..=end.tick).next_back();
                net.map_or(bound, |(tick, _)| *tick)
            } else {
                let bound = ((end.tick + spacing).div_euclid(word) + 1) * word - spacing;
                let net = end.net.range(end.tick + 1..=bound).next();
                net.map_or(bound, |(tick, _)| *tick)
            };
            let target = sqrt_price_x96_at_tick(next);
            let price = end.sqrt_price_x96.clone();
            let liquidity = BigUint::from(end.liquidity);
            let output_to = |to: &BigUint| {
                if falling {
                    &liquidity * (&price - to) / &q96
                } else {
                    (&liquidity << 96) * (to - &price) / to / &price
                }
            };
            let to_target = curve_input(end.liquidity, &price, &target);
            let reached;
            let landed = if exact_input {
                let less_fee = &remaining * &keep / &million;
                reached = less_fee >= to_target;
                if reached {
                    target.clone()
                } else if falling {
                    let scaled = &liquidity << 96;
                    div_up(&scaled * &price, &(&scaled + &less_fee * &price))
                } else {
                    &price + (&less_fee << 96) / &liquidity
                }
            } else {
                let out = output_to(&target);
                reached = remaining >= out;
                if reached {
                    target.clone()
                } else if falling {
                    &price - div_up(&remaining << 96, &liquidity)
                } else {
                    let scaled = &liquidity << 96;
                    div_up(&scaled * &price, &(&scaled - &remaining * &price))
                }
            };
            let step_in = curve_input(end.liquidity, &price, &landed);
            let step_fee = if exact_input && !reached {
                &remaining - &step_in
            } else {
                div_up(&step_in * BigUint::from(fee), &keep)
            };
            input += &step_in + &step_fee;
            if exact_input {
                remaining -= step_in + step_fee;
            } else {
                remaining -= output_to(&landed).min(remaining.clone());
            }
            end.sqrt_price_x96 = landed;
            if reached {
                let net = end.net.get(&next).copied().unwrap_or(0);
                let delta = if falling { -net } else { net };
                end.liquidity = apply_delta(end.liquidity, delta).unwrap();
                end.tick = if falling { next - 1 } else { next };
            } else {
                // The tick only has to put the price in the right range.
                end.tick = (-4_000..4_000)
                    .rev()
                    .find(|tick| sqrt_price_x96_at_tick(*tick) <= end.sqrt_price_x96)
                    .unwrap();
            }
        }
        (input.to_u128().unwrap(), end)
    }

    /// Swaps run through the contract's own arithmetic, in both directions,
    /// for an exact input and an exact output, within a tick, across positions
    /// and bitmap words, and from a tick's very edge, give back the fee they
    /// were charged to the pip. Sizes run from 1e9 raw units to about 1e25, a
    /// large trade of an 18-decimal token.
    #[test]
    fn a_swaps_fee_is_recovered_from_its_amounts() {
        let mut seed = 0x5eed_u64;
        let mut random = move |below: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963);
            (seed >> 33) % below
        };
        let mut crossed = 0;
        for case in 0..2_000 {
            let mut state = pool(0, 0);
            let on_edge = random(4) == 0;
            state.tick = if on_edge { random(60) as i32 * 10 - 300 } else { random(600) as i32 - 300 };
            state.sqrt_price_x96 = sqrt_price_x96_at_tick(state.tick)
                + if on_edge { 0 } else { random(1 << 30) };
            let scale = 10_u128.pow(random(9) as u32);
            state.modify(-3_800, 3_800, 10_i128.pow(18) * scale as i128).unwrap();
            for _ in 0..random(8) {
                let lower = random(60) as i32 * 10 - 300;
                let upper = lower + 10 + random(30) as i32 * 10;
                state.modify(lower, upper, (i128::from(random(1 << 40)) << 22) * scale as i128).unwrap();
            }
            let fee = [0, 8, 100, 529, 3_000, 29_999, 99_993][random(7) as usize] + random(7) as u32;
            let amount = 10_u128.pow(9 + random(8) as u32) * u128::from(1 + random(9)) * scale;
            let spacing = [1, 10][random(2) as usize];
            let (falling, exact_input) = (random(2) == 0, random(2) == 0);
            let (input, end) = contract_swap(&state, spacing, falling, exact_input, amount, fee);
            crossed += usize::from((state.tick - end.tick).abs() > 10);
            let found = state.charged_fee_pips(input, &end.sqrt_price_x96, end.liquidity, end.tick, 77_777);
            assert_eq!(found, fee, "case {case}: {falling} {exact_input} {amount}");
        }
        assert!(crossed > 250, "{crossed} swaps left their tick range");
    }

    /// Rounding hides the fee of a swap of a few raw units, and a swap that
    /// does not start from this state says nothing about its fee.
    #[test]
    fn dust_and_unexplained_swaps_keep_the_known_fee() {
        let mut state = pool(0, 0);
        state.modify(-3_800, 3_800, 10_i128.pow(18)).unwrap();
        for falling in [true, false] {
            let (input, end) = contract_swap(&state, 10, falling, true, 50, 500);
            assert_eq!(state.charged_fee_pips(input, &end.sqrt_price_x96, end.liquidity, end.tick, 640), 640);
        }
        // Input far short of what the price move takes.
        let far = sqrt_price_x96_at_tick(200);
        assert_eq!(state.charged_fee_pips(1_000, &far, 10_u128.pow(18), 200, 640), 640);
        assert_eq!(state.charged_fee_pips(0, &far, 10_u128.pow(18), 200, 640), 640);
        // Input far beyond it, as when the state missed swaps, and a pool that
        // ends with other liquidity than this state would.
        assert_eq!(state.charged_fee_pips(10_u128.pow(18), &far, 10_u128.pow(18), 200, 640), 640);
        let (input, end) = contract_swap(&state, 10, false, true, 10_u128.pow(16), 500);
        let found = |liquidity| {
            state.charged_fee_pips(input, &end.sqrt_price_x96, liquidity, end.tick, 640)
        };
        assert_eq!((found(end.liquidity), found(end.liquidity / 100 * 99)), (500, 640));
        assert_eq!(PoolState::empty().charged_fee_pips(1_000, &far, 10_u128.pow(18), 200, 640), 640);
    }
}
