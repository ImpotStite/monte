//! Concentrated-liquidity tick and liquidity math shared by Uniswap v3 and v4
//! order entry (and compatible with `crates/market_data/src/clmm/math.rs`).

use crate::univ4::{MAX_TICK, MIN_TICK};
use monte_core::Side;
use num_bigint::BigUint;
use num_traits::{One, ToPrimitive, Zero};

/// Net raw input after rounding the fee up. Dividing first avoids overflow.
pub(super) fn net_swap_input(input: u128, pips: u32) -> Option<u128> {
    let denominator = u128::from(crate::univ4::PIPS_DENOMINATOR);
    let keep = denominator.checked_sub(u128::from(pips))?;
    Some((input / denominator) * keep + (input % denominator) * keep / denominator)
}

/// Swap logs give aggregate amounts, so round once even if several steps paid fees.
pub fn pre_fee_swap_price(side: Side, gross_price: f64, input: u128, pips: u32) -> Option<f64> {
    let net = net_swap_input(input, pips)?;
    if net == 0 {
        return None;
    }
    let fraction = net as f64 / input as f64;
    Some(match side {
        Side::Buy => gross_price * fraction,
        Side::Sell => gross_price / fraction,
    })
}

/// `price`, or `limit` if rounding alone made the swap look worse than its
/// limit. The pool rounds a swap's output down and its input up, each by up to
/// one raw unit, which moves the price of a dust fill by many basis points
/// although the pool itself stopped at the limit.
pub(super) fn undo_dust_rounding(
    side: Side,
    price: f64,
    limit: f64,
    net_input: u128,
    output: u128,
) -> f64 {
    let (net, out) = (net_input as f64, output as f64);
    let rounding = (net - 1.0) / net * (out / (out + 1.0));
    let within = match side {
        Side::Buy => price > limit && price * rounding <= limit,
        Side::Sell => price < limit && price >= limit * rounding,
    };
    if within { limit } else { price }
}

/// `2^96`, the scale of a `sqrtPriceX96`.
pub const Q96: f64 = 79_228_162_514_264_337_593_543_950_336.0;

/// Minimum `sqrtPriceX96` allowed for a swap (`TickMath.MIN_SQRT_PRICE + 1`).
pub const MIN_SQRT_PRICE_LIMIT_X96: u128 = 4_295_128_740;

/// Multipliers `TickMath.getSqrtPriceAtTick` applies for each set bit of the
/// tick's magnitude, after the first.
const BIT_RATIOS: [u128; 19] = [
    0xfff97272373d413259a46990580e213a,
    0xfff2e50f5f656932ef12357cf3c7fdcc,
    0xffe5caca7e10e4e61c3624eaa0941cd0,
    0xffcb9843d60f6159c9db58835c926644,
    0xff973b41fa98c081472e6896dfb254c0,
    0xff2ea16466c96a3843ec78b326b52861,
    0xfe5dee046a99a2a811c461f1969c3053,
    0xfcbe86c7900a88aedcffc83b479aa3a4,
    0xf987a7253ac413176f2b074cf7815e54,
    0xf3392b0822b70005940c7a398e4b70f3,
    0xe7159475a2c29b7443b29c7fa6e889d9,
    0xd097f3bdfd2022b8845ad8f792aa5825,
    0xa9f746462d870fdf8a65dc1f90e061e5,
    0x70d869a156d2a1b890bb3df62baf32f7,
    0x31be135f97d08fd981231505542fcfa6,
    0x9aa508b5b7a84e1c677de54f3e99bc9,
    0x5d6af8dedb81196699c329225ee604,
    0x2216e584f5fa1ea926041bedfe98,
    0x48a170391f7dc42444e8fa2,
];

/// Exact `TickMath.getSqrtPriceAtTick(tick)`.
pub fn sqrt_price_x96_at_tick(tick: i32) -> BigUint {
    assert!(
        (MIN_TICK..=MAX_TICK).contains(&tick),
        "tick {tick} is out of range"
    );
    let magnitude = tick.unsigned_abs();
    let mut price = match magnitude & 1 {
        0 => BigUint::one() << 128,
        _ => BigUint::from(0xfffcb933bd6fad37aa2d162d1a594001_u128),
    };
    for (bit, ratio) in BIT_RATIOS.iter().enumerate() {
        if magnitude & (2 << bit) != 0 {
            price = (price * BigUint::from(*ratio)) >> 128;
        }
    }
    if tick > 0 {
        let max = (BigUint::one() << 256) - BigUint::one();
        price = max / price;
    }
    let rounded: BigUint = (price + BigUint::from(u32::MAX)) >> 32_u32;
    debug_assert!(!rounded.is_zero());
    rounded
}

/// Convert a `sqrtPriceX96` to a real square-root raw price.
pub fn sqrt_price(sqrt_price_x96: &BigUint) -> f64 {
    sqrt_price_x96.to_f64().expect("BigUint fits in f64") / Q96
}

/// Decimal scale factor from human price (`quote / base`) to raw pool price
/// (`raw_token1 / raw_token0`): `10^(quote_decimals - base_decimals)`.
pub fn raw_price_scale(base_decimals: u32, quote_decimals: u32) -> f64 {
    let diff = i64::from(quote_decimals) - i64::from(base_decimals);
    match i32::try_from(diff) {
        Ok(exp) => 10_f64.powi(exp),
        Err(_) if diff > 0 => f64::INFINITY,
        Err(_) => 0.0,
    }
}

/// `currency1` per `currency0` in human units at a square-root raw price.
/// `price_scale` is `10^(token0_decimals - token1_decimals)`, which
/// `raw_price_scale(token1_decimals, token0_decimals)` gives.
///
/// The drawn book and the simulator's resting orders both price tick edges
/// here, because crossing checks compare them exactly. An inverted pool's
/// price is `1.0 /` this one.
#[inline]
pub fn token0_price(sqrt_price: f64, price_scale: f64) -> f64 {
    sqrt_price * sqrt_price * price_scale
}

/// Convert a human price (`quote / base`) to the pool's raw price
/// (`raw_token1 / raw_token0`).
///
/// `token0_decimals` and `token1_decimals` are always in pool key order.
/// When `inverted` is true (`token0` is named quote, `token1` is named base),
/// `raw_price = 10^(token1_decimals - token0_decimals) / human_price`.
fn human_to_raw_price(
    human_price: f64,
    token0_decimals: u32,
    token1_decimals: u32,
    inverted: bool,
) -> Result<f64, String> {
    if !human_price.is_finite() || human_price <= 0.0 {
        return Err(format!("invalid price {human_price}"));
    }
    let scale = raw_price_scale(token0_decimals, token1_decimals);
    let raw_price = if inverted {
        scale / human_price
    } else {
        human_price * scale
    };
    if !raw_price.is_finite() || raw_price <= 0.0 {
        return Err(format!("price {human_price} overflows raw scale"));
    }
    Ok(raw_price)
}

/// Convert a human price (`quote / base`) to a `sqrtPriceX96` (as 32-byte
/// big-endian ABI word), clamped to valid `TickMath` bounds for a swap.
pub fn price_to_sqrt_price_x96_word(
    human_price: f64,
    token0_decimals: u32,
    token1_decimals: u32,
    inverted: bool,
) -> Result<[u8; 32], String> {
    let raw_price = human_to_raw_price(human_price, token0_decimals, token1_decimals, inverted)?;
    let sqrt_x96_f64 = raw_price.sqrt() * Q96;
    if !sqrt_x96_f64.is_finite() || sqrt_x96_f64 <= 0.0 {
        return Err(format!("price {human_price} out of sqrtPriceX96 range"));
    }
    let max_sqrt = sqrt_price_x96_at_tick(MAX_TICK) - BigUint::one();
    let min_sqrt = BigUint::from(MIN_SQRT_PRICE_LIMIT_X96);
    let value = biguint_from_f64(sqrt_x96_f64)
        .ok_or_else(|| format!("price {human_price} cannot convert to integer sqrtPriceX96"))?;
    let clamped = if value < min_sqrt {
        min_sqrt
    } else if value > max_sqrt {
        max_sqrt
    } else {
        value
    };
    biguint_to_word(&clamped)
}

/// A price this close to a tick, in ticks, is on it: one part in `10^9` of the
/// price. The logarithm rounds by under `1e-6` ticks, and `sqrtPriceX96` is an
/// integer, which rounds an edge by up to `5e-6` ticks near `MIN_TICK`.
const TICK_TOLERANCE: f64 = 1e-5;

/// The fractional tick of a human price. A price on a tick's edge gives that
/// tick exactly, so `floor` and `ceil` both keep it.
fn price_to_tick_f64(
    human_price: f64,
    token0_decimals: u32,
    token1_decimals: u32,
    inverted: bool,
) -> Result<f64, String> {
    let raw_price = human_to_raw_price(human_price, token0_decimals, token1_decimals, inverted)?;
    let tick_f = raw_price.ln() / 1.0001_f64.ln();
    if !tick_f.is_finite() {
        return Err(format!("price {human_price} out of tick range"));
    }
    let nearest = tick_f.round();
    if (tick_f - nearest).abs() <= TICK_TOLERANCE {
        return Ok(nearest);
    }
    Ok(tick_f)
}

/// Convert a human price (`quote / base`) to its floor pool tick.
pub fn price_to_tick(
    human_price: f64,
    token0_decimals: u32,
    token1_decimals: u32,
    inverted: bool,
) -> Result<i32, String> {
    let tick =
        price_to_tick_f64(human_price, token0_decimals, token1_decimals, inverted)?.floor() as i32;
    if !(MIN_TICK..=MAX_TICK).contains(&tick) {
        return Err(format!(
            "tick {tick} out of bounds [{MIN_TICK}, {MAX_TICK}]"
        ));
    }
    Ok(tick)
}

/// Snap a limit order's target human price to a conservative `[tick_lower, tick_upper]`
/// aligned to `tick_spacing` with width `range_tick_spacings * tick_spacing`.
///
/// - Straight `Side::Buy` or inverted `Side::Sell` (resting `currency1` below
///   current tick): `tick_upper` snaps down to `<= floor(tick_f)`, and
///   `tick_lower = tick_upper - width`.
/// - Straight `Side::Sell` or inverted `Side::Buy` (resting `currency0` above
///   current tick): `tick_lower` snaps up to `>= ceil(tick_f)`, and
///   `tick_upper = tick_lower + width`.
pub fn snap_limit_range(
    side: Side,
    human_price: f64,
    tick_spacing: i32,
    range_tick_spacings: u32,
    token0_decimals: u32,
    token1_decimals: u32,
    inverted: bool,
) -> Result<(i32, i32), String> {
    if tick_spacing <= 0 || range_tick_spacings == 0 {
        return Err(format!(
            "invalid tick_spacing={tick_spacing} or range_tick_spacings={range_tick_spacings}"
        ));
    }
    let width = tick_spacing
        .checked_mul(
            i32::try_from(range_tick_spacings).map_err(|_| "range_tick_spacings overflow")?,
        )
        .ok_or("tick range width overflow")?;
    let tick_f = price_to_tick_f64(human_price, token0_decimals, token1_decimals, inverted)?;
    let rests_below_tick = (side == Side::Buy) ^ inverted;
    let (lower, upper) = if rests_below_tick {
        let tick = tick_f.floor() as i32;
        let upper = tick.div_euclid(tick_spacing) * tick_spacing;
        let lower = upper.checked_sub(width).ok_or("tick range underflow")?;
        (lower, upper)
    } else {
        let tick = tick_f.ceil() as i32;
        let rem = tick.rem_euclid(tick_spacing);
        let lower = if rem == 0 {
            tick
        } else {
            tick.checked_add(tick_spacing - rem)
                .ok_or("tick range overflow")?
        };
        let upper = lower.checked_add(width).ok_or("tick range overflow")?;
        (lower, upper)
    };
    if lower < MIN_TICK || upper > MAX_TICK || lower >= upper {
        return Err(format!(
            "snapped tick range [{lower}, {upper}] out of bounds [{MIN_TICK}, {MAX_TICK}]"
        ));
    }
    Ok((lower, upper))
}

/// Liquidity `L` (`uint128`) required for a single-sided position over
/// `[tick_lower, tick_upper]` representing `base_quantity` of the named base
/// (`currency0` when straight, `currency1` when inverted).
///
/// A full sweep across `[tick_lower, tick_upper]` exchanges
/// `delta_x = L * (1/sqrt_l - 1/sqrt_u)` of `token0` for
/// `delta_y = L * (sqrt_u - sqrt_l)` of `token1`:
/// - Straight (`inverted == false`): `L = raw_amount0 * sqrt_l * sqrt_u / (sqrt_u - sqrt_l)`.
/// - Inverted (`inverted == true`):  `L = raw_amount1 / (sqrt_u - sqrt_l)`.
pub fn liquidity_for_base_quantity(
    base_quantity: f64,
    tick_lower: i32,
    tick_upper: i32,
    named_base_decimals: u32,
    inverted: bool,
) -> Result<u128, String> {
    if !base_quantity.is_finite() || base_quantity <= 0.0 {
        return Err(format!("invalid base quantity {base_quantity}"));
    }
    if tick_lower < MIN_TICK || tick_upper > MAX_TICK || tick_lower >= tick_upper {
        return Err(format!("invalid tick range [{tick_lower}, {tick_upper}]"));
    }
    let sqrt_l = sqrt_price(&sqrt_price_x96_at_tick(tick_lower));
    let sqrt_u = sqrt_price(&sqrt_price_x96_at_tick(tick_upper));
    let denom = sqrt_u - sqrt_l;
    if denom <= 0.0 {
        return Err("degenerate tick range".to_owned());
    }
    let raw_base = base_quantity * raw_price_scale(0, named_base_decimals);
    let liquidity_f = if inverted {
        raw_base / denom
    } else {
        raw_base * (sqrt_l * sqrt_u) / denom
    };
    if !liquidity_f.is_finite() || liquidity_f < 1.0 || liquidity_f > u128::MAX as f64 {
        return Err(format!(
            "computed liquidity {liquidity_f} out of uint128 range"
        ));
    }
    Ok(liquidity_f.floor() as u128)
}

/// Convert a human token quantity to raw integer units (`u128`).
pub fn human_to_raw(quantity: f64, decimals: u32) -> Result<u128, String> {
    if !quantity.is_finite() || quantity <= 0.0 {
        return Err(format!("invalid quantity {quantity}"));
    }
    let raw = (quantity * raw_price_scale(0, decimals)).round();
    if !raw.is_finite() || raw < 1.0 || raw > u128::MAX as f64 {
        return Err(format!("raw quantity {raw} out of u128 range"));
    }
    Ok(raw as u128)
}

/// Convert raw integer token units (`u128`) to human quantity (`f64`).
pub fn raw_to_human(raw: u128, decimals: u32) -> f64 {
    raw as f64 / raw_price_scale(0, decimals)
}

fn biguint_from_f64(value: f64) -> Option<BigUint> {
    if !value.is_finite() || value < 0.0 {
        return None;
    }
    if value < 1.0 {
        return Some(BigUint::zero());
    }
    // IEEE-754 f64 exact decomposition: value = mantissa * 2^exp
    let bits = value.to_bits();
    let exp_bits = ((bits >> 52) & 0x7ff) as i32;
    let mantissa = (bits & ((1u64 << 52) - 1)) | (1u64 << 52);
    let shift = exp_bits - 1023 - 52;
    let base = BigUint::from(mantissa);
    if shift >= 0 {
        Some(base << (shift as usize))
    } else {
        Some(base >> ((-shift) as usize))
    }
}

fn biguint_to_word(value: &BigUint) -> Result<[u8; 32], String> {
    let bytes = value.to_bytes_be();
    if bytes.len() > 32 {
        return Err("BigUint exceeds 32 bytes".to_owned());
    }
    let mut word = [0u8; 32];
    word[32 - bytes.len()..].copy_from_slice(&bytes);
    Ok(word)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snap_limit_range_respects_side_and_width() {
        // MON/USDC (18 / 6 decimals) around 0.025 USDC/MON
        let price = 0.025;
        let tick = price_to_tick(price, 18, 6, false).unwrap();
        let (buy_l, buy_u) = snap_limit_range(Side::Buy, price, 10, 1, 18, 6, false).unwrap();
        assert_eq!(buy_u % 10, 0);
        assert_eq!(buy_u - buy_l, 10);
        assert!(buy_u <= tick);

        let (sell_l, sell_u) = snap_limit_range(Side::Sell, price, 10, 3, 18, 6, false).unwrap();
        assert_eq!(sell_l % 10, 0);
        assert_eq!(sell_u - sell_l, 30);
        assert!(sell_l >= tick);

        // Specifically verify tick_f in (k * ts, k * ts + 1) snaps UP for Sell.
        let tick_spacing = 10;
        let k_tick = -323_210; // exact multiple of 10
        let raw_above = 1.0001_f64.powf(k_tick as f64 + 0.7);
        let human_above = raw_above / raw_price_scale(18, 6);
        let (sl, su) =
            snap_limit_range(Side::Sell, human_above, tick_spacing, 1, 18, 6, false).unwrap();
        assert_eq!(sl, k_tick + 10);
        assert_eq!(su, k_tick + 20);
    }

    #[test]
    fn a_price_on_a_tick_edge_snaps_to_that_edge() {
        for (d0, d1, inverted, center) in [
            (18, 6, false, -323_220),
            (6, 8, true, -69_060),
            (6, 18, true, 243_000),
            (18, 18, false, 0),
            (18, 18, false, MAX_TICK / 60 * 60 - 12_000),
            (18, 18, true, MIN_TICK / 60 * 60 + 12_000),
        ] {
            let price = |sqrt: f64| {
                let price = token0_price(sqrt, raw_price_scale(d1, d0));
                if inverted { 1.0 / price } else { price }
            };
            for tick in (center - 6_000..=center + 6_000).step_by(60) {
                let edge = price(sqrt_price(&sqrt_price_x96_at_tick(tick)));
                for side in [Side::Buy, Side::Sell] {
                    let (lower, upper) =
                        snap_limit_range(side, edge, 60, 1, d0, d1, inverted).unwrap();
                    let near = if (side == Side::Buy) ^ inverted {
                        upper
                    } else {
                        lower
                    };
                    assert_eq!(near, tick, "{side:?} {d0}/{d1} inverted={inverted}");
                }
                assert_eq!(price_to_tick(edge, d0, d1, inverted).unwrap(), tick);
            }
        }
    }

    #[test]
    fn liquidity_round_trips_base_quantity() {
        let (l, u) = snap_limit_range(Side::Sell, 0.025, 10, 1, 18, 6, false).unwrap();
        let liq = liquidity_for_base_quantity(100.0, l, u, 18, false).unwrap();
        assert!(liq > 0);
        let sqrt_l = sqrt_price(&sqrt_price_x96_at_tick(l));
        let sqrt_u = sqrt_price(&sqrt_price_x96_at_tick(u));
        let recovered_raw0 = liq as f64 * (sqrt_u - sqrt_l) / (sqrt_l * sqrt_u);
        let recovered_human0 = recovered_raw0 / 1e18;
        assert!(
            (recovered_human0 - 100.0).abs() < 1e-6,
            "{recovered_human0}"
        );
    }

    #[test]
    fn price_to_sqrt_price_x96_matches_tick_math() {
        let tick = -323_210;
        let expected = sqrt_price_x96_at_tick(tick);
        let raw_price = sqrt_price(&expected).powi(2);
        let human_price = raw_price / raw_price_scale(18, 6);
        let word = price_to_sqrt_price_x96_word(human_price, 18, 6, false).unwrap();
        let actual = BigUint::from_bytes_be(&word);
        let ratio = actual.to_f64().unwrap() / expected.to_f64().unwrap();
        assert!((ratio - 1.0).abs() < 1e-9, "{ratio}");
    }

    #[test]
    fn inverted_pool_math_matches_uniswap_curves() {
        // Inverted cbBTC/USDC: currency0 = USDC (6 dec), currency1 = cbBTC (8 dec)
        // Human price = 100,000 USDC / cbBTC -> raw_price = 10^(8-6) / 100,000 = 1e-3
        let price = 100_000.0;
        let tick = price_to_tick(price, 6, 8, true).unwrap();
        // 1.0001^tick ~= 1e-3 -> tick ~= -69_081
        assert!(
            (-69_090..=-69_070).contains(&tick),
            "unexpected tick {tick}"
        );

        // Inverted Buy rests ABOVE current tick (deposits currency0 = USDC):
        // lower snaps UP >= ceil(tick_f), so human price is <= target price.
        let (buy_l, buy_u) = snap_limit_range(Side::Buy, price, 10, 1, 6, 8, true).unwrap();
        assert_eq!(buy_l % 10, 0);
        assert_eq!(buy_u - buy_l, 10);
        assert!(buy_l >= tick);

        // Inverted Sell rests BELOW current tick (deposits currency1 = cbBTC):
        // upper snaps DOWN <= floor(tick_f), so human price is >= target price.
        let (sell_l, sell_u) = snap_limit_range(Side::Sell, price, 10, 2, 6, 8, true).unwrap();
        assert_eq!(sell_u % 10, 0);
        assert_eq!(sell_u - sell_l, 20);
        assert!(sell_u <= tick);

        // Liquidity for 0.5 cbBTC (8 decimals, inverted) round-trips delta_y = L * (sqrt_u - sqrt_l).
        let liq = liquidity_for_base_quantity(0.5, sell_l, sell_u, 8, true).unwrap();
        assert!(liq > 0);
        let sqrt_l = sqrt_price(&sqrt_price_x96_at_tick(sell_l));
        let sqrt_u = sqrt_price(&sqrt_price_x96_at_tick(sell_u));
        let recovered_raw1 = liq as f64 * (sqrt_u - sqrt_l);
        let recovered_human1 = recovered_raw1 / 1e8;
        assert!((recovered_human1 - 0.5).abs() < 1e-6, "{recovered_human1}");

        // Inverted sqrtPriceX96 round-trips against exact tick math.
        let expected = sqrt_price_x96_at_tick(buy_l);
        let raw_price = sqrt_price(&expected).powi(2);
        let human_price = raw_price_scale(6, 8) / raw_price;
        let word = price_to_sqrt_price_x96_word(human_price, 6, 8, true).unwrap();
        let actual = BigUint::from_bytes_be(&word);
        let ratio = actual.to_f64().unwrap() / expected.to_f64().unwrap();
        assert!((ratio - 1.0).abs() < 1e-9, "{ratio}");

        // Fractional tick straddling a tick_spacing multiple:
        // raw tick = -69_080 + 0.3 -> inverted Buy snaps lower UP to -69_070 (lower human price),
        // inverted Sell snaps upper DOWN to -69_080 (higher human price).
        let k_tick = -69_080;
        let raw_frac = 1.0001_f64.powf(k_tick as f64 + 0.3);
        let human_frac = raw_price_scale(6, 8) / raw_frac;
        let (bl, bu) = snap_limit_range(Side::Buy, human_frac, 10, 1, 6, 8, true).unwrap();
        assert_eq!((bl, bu), (k_tick + 10, k_tick + 20));
        let (sl, su) = snap_limit_range(Side::Sell, human_frac, 10, 1, 6, 8, true).unwrap();
        assert_eq!((sl, su), (k_tick - 10, k_tick));
    }

    #[test]
    fn out_of_range_ticks_return_err_and_extreme_decimals_do_not_overflow() {
        assert!(liquidity_for_base_quantity(1.0, MIN_TICK - 1, 0, 18, false).is_err());
        assert!(liquidity_for_base_quantity(1.0, 0, MAX_TICK + 1, 18, false).is_err());
        assert!(liquidity_for_base_quantity(10.0, 0, 1, u32::MAX, false).is_err());
        assert!(human_to_raw(10.0, u32::MAX).is_err());
        assert_eq!(raw_to_human(1, u32::MAX), 0.0);
        assert_eq!(raw_price_scale(u32::MAX, 0), 0.0);
        assert!(raw_price_scale(0, u32::MAX).is_infinite());
    }
}
