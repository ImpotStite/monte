//! Polymarket CLOB price, size, and 6-decimal maker/taker amount conversion.
//!
//! Matches `ROUNDING_CONFIG` and `get_order_amounts` in
//! `Polymarket/py-clob-client-v2` and `Polymarket/rs-clob-client-v2`:
//!
//! | `tick_size` | `price` decimals | `size` decimals | `amount` decimals |
//! | --- | ---: | ---: | ---: |
//! | `0.1` | 1 | 2 | 3 |
//! | `0.01` | 2 | 2 | 4 |
//! | `0.005` | 3 | 2 | 5 |
//! | `0.0025` | 4 | 2 | 6 |
//! | `0.001` | 3 | 2 | 5 |
//! | `0.0001` | 4 | 2 | 6 |
//!
//! Both USDC/pUSD collateral and CTF outcome tokens use 6 decimals (`10^6`
//! atoms per unit).

use crate::polymarket::signing::OrderSide;
use monte_core::Side;
use monte_execution::RejectReason;

/// Collateral (USDC/pUSD) and outcome-share token decimals on Polygon.
pub const TOKEN_DECIMALS: u32 = 6;
/// Raw atoms per 1.0 USDC or 1.0 outcome share (`10^6`).
pub const TOKEN_SCALE: u128 = 1_000_000;
/// Lot size in outcome shares: 0.01 shares (2 decimal places across all ticks).
pub const SHARE_LOT_UNITS: f64 = 100.0;
const SHARE_LOT_SCALE: u128 = 100;
const SHARE_LOT_ATOMS: u128 = TOKEN_SCALE / SHARE_LOT_SCALE; // 10_000 atoms = 0.01 shares

/// Rounding precision for one Polymarket tick size.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TickRounding {
    /// Tick size in integer `10^-price_decimals` units (e.g. `5` for `0.005`, `25` for `0.0025`, `1` for `0.01`).
    pub tick_step: u64,
    /// Decimal places of price (`1..=4`).
    pub price_decimals: u32,
    /// Decimal places of size (always `2`).
    pub size_decimals: u32,
    /// Maximum decimal places of the USDC collateral amount (`3..=6`).
    pub amount_decimals: u32,
    /// Exact float tick size.
    pub tick_size: f64,
}

impl TickRounding {
    /// Resolve Polymarket's rounding rules from a tick-size string (`"0.1"`,
    /// `"0.01"`, `"0.005"`, `"0.0025"`, `"0.001"`, `"0.0001"`).
    pub fn from_tick_str(raw: &str) -> Result<Self, String> {
        let parsed: f64 = raw
            .trim()
            .parse()
            .map_err(|e| format!("invalid Polymarket tick_size {raw:?}: {e}"))?;
        Self::from_tick_f64(parsed)
    }

    pub fn from_tick_f64(tick: f64) -> Result<Self, String> {
        if !tick.is_finite() || tick <= 0.0 {
            return Err(format!("invalid Polymarket tick_size {tick}"));
        }
        let candidates = [
            Self {
                tick_step: 1,
                price_decimals: 1,
                size_decimals: 2,
                amount_decimals: 3,
                tick_size: 0.1,
            },
            Self {
                tick_step: 1,
                price_decimals: 2,
                size_decimals: 2,
                amount_decimals: 4,
                tick_size: 0.01,
            },
            Self {
                tick_step: 5,
                price_decimals: 3,
                size_decimals: 2,
                amount_decimals: 5,
                tick_size: 0.005,
            },
            Self {
                tick_step: 25,
                price_decimals: 4,
                size_decimals: 2,
                amount_decimals: 6,
                tick_size: 0.0025,
            },
            Self {
                tick_step: 1,
                price_decimals: 3,
                size_decimals: 2,
                amount_decimals: 5,
                tick_size: 0.001,
            },
            Self {
                tick_step: 1,
                price_decimals: 4,
                size_decimals: 2,
                amount_decimals: 6,
                tick_size: 0.0001,
            },
        ];
        for c in candidates {
            if (tick - c.tick_size).abs() <= 1e-12 {
                return Ok(c);
            }
        }
        Err(format!(
            "unsupported Polymarket tick_size {tick}; expected one of 0.1, 0.01, 0.005, 0.0025, 0.001, 0.0001"
        ))
    }
}

/// Validated, quantized Polymarket limit order amounts in 6-decimal raw atoms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuantizedOrderAmounts {
    pub side: OrderSide,
    pub maker_amount: u128,
    pub taker_amount: u128,
}

impl QuantizedOrderAmounts {
    /// Polymarket takes an IOC buy as USDC to spend, in whole cents, for shares
    /// with at most 4 decimals. The limit price stays the same.
    pub fn for_ioc(mut self, rounding: TickRounding) -> Result<Self, RejectReason> {
        let excess = self.maker_amount % (TOKEN_SCALE / 100);
        if self.side == OrderSide::Sell || excess == 0 {
            return Ok(self);
        }
        self.taker_amount -= (self.taker_amount * excess).div_ceil(self.maker_amount);
        self.taker_amount -=
            self.taker_amount % 10u128.pow(TOKEN_DECIMALS - rounding.amount_decimals.min(4));
        self.maker_amount -= excess;
        if self.maker_amount == 0 {
            return Err(RejectReason::InvalidSize(
                "IOC buy spends less than one cent".to_owned(),
            ));
        }
        Ok(self)
    }
}

/// Validate price, quantity, and minimum order size, then compute the exact
/// 6-decimal `makerAmount` and `takerAmount` for a Polymarket limit order.
pub fn quantize_limit_order(
    side: Side,
    price: f64,
    quantity: f64,
    rounding: TickRounding,
    min_order_size: f64,
) -> Result<QuantizedOrderAmounts, RejectReason> {
    if !price.is_finite() || price <= 0.0 || price >= 1.0 {
        return Err(RejectReason::InvalidPrice(format!(
            "price {price} outside Polymarket (0, 1) bounds"
        )));
    }
    let price_scale = 10u64.pow(rounding.price_decimals);
    let scaled_price_f = price * (price_scale as f64);
    let scaled_price = scaled_price_f.round() as u64;
    if (scaled_price_f - scaled_price as f64).abs() > 1e-6
        || scaled_price == 0
        || scaled_price >= price_scale
        || !scaled_price.is_multiple_of(rounding.tick_step)
    {
        return Err(RejectReason::InvalidPrice(format!(
            "price {price} is not aligned to tick_size {}",
            rounding.tick_size
        )));
    }

    if !quantity.is_finite() || quantity <= 0.0 {
        return Err(RejectReason::InvalidSize(format!(
            "quantity {quantity} must be positive"
        )));
    }
    // Enforce Polymarket's 0.01-share lot grid (reject off-grid sizes rather than
    // silently flooring, so tracked order quantity always matches submitted atoms).
    let lots_f = quantity * SHARE_LOT_UNITS;
    if !lots_f.is_finite() || lots_f > (u64::MAX as f64) {
        return Err(RejectReason::InvalidSize(format!(
            "quantity {quantity} overflows Polymarket 0.01-share lots"
        )));
    }
    let lots_rounded = lots_f.round();
    if (lots_f - lots_rounded).abs() > 1e-6 || lots_rounded < 1.0 {
        return Err(RejectReason::InvalidSize(format!(
            "quantity {quantity} is not aligned to Polymarket 0.01-share size step"
        )));
    }
    let lots = lots_rounded as u128;
    let quantized_qty = (lots as f64) / SHARE_LOT_UNITS;
    if min_order_size.is_finite() && min_order_size > 0.0 && quantized_qty + 1e-12 < min_order_size
    {
        return Err(RejectReason::InvalidSize(format!(
            "quantity {quantized_qty} is below Polymarket min_order_size {min_order_size}"
        )));
    }

    // Shares in 6-decimal atoms: `lots * 10_000`.
    let share_atoms = lots.checked_mul(SHARE_LOT_ATOMS).ok_or_else(|| {
        RejectReason::InvalidSize(format!("quantity {quantity} overflows share atoms"))
    })?;
    // Exact USDC amount in 6-decimal atoms:
    //   usdc_atoms = (lots / 100) * (scaled_price / 10^price_decimals) * 10^6
    //              = lots * scaled_price * 10^(4 - price_decimals)
    // Since price_decimals <= 4, `10^(4 - price_decimals)` is always an integer!
    let factor = 10u128.pow(4 - rounding.price_decimals);
    let usdc_atoms = lots
        .checked_mul(u128::from(scaled_price))
        .and_then(|v| v.checked_mul(factor))
        .ok_or_else(|| {
            RejectReason::InvalidSize(format!("quantity {quantity} overflows USDC atoms"))
        })?;
    if usdc_atoms == 0 {
        return Err(RejectReason::InvalidSize(
            "order collateral amount is zero".to_owned(),
        ));
    }

    // Enforce Polymarket's `amount_decimals` precision (at most `amount_decimals`
    // decimals on USDC, i.e., `usdc_atoms` must be a multiple of `10^(6 - amount_decimals)`).
    // Note: since `price_decimals + 2 == amount_decimals` for every Polymarket tick
    // size, `usdc_atoms` is automatically a multiple of `10^(6 - amount_decimals)`!
    let amount_step = 10u128.pow(TOKEN_DECIMALS - rounding.amount_decimals);
    debug_assert_eq!(usdc_atoms % amount_step, 0);

    let (order_side, maker_amount, taker_amount) = match side {
        Side::Buy => (OrderSide::Buy, usdc_atoms, share_atoms),
        Side::Sell => (OrderSide::Sell, share_atoms, usdc_atoms),
    };

    Ok(QuantizedOrderAmounts {
        side: order_side,
        maker_amount,
        taker_amount,
    })
}

/// Convert raw 6-decimal atoms string (from `/balance-allowance`) into decimal units.
pub fn parse_raw_atoms(raw: &str) -> Result<f64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(0.0);
    }
    if trimmed.contains('.') {
        trimmed
            .parse::<f64>()
            .map_err(|e| format!("invalid decimal balance {raw:?}: {e}"))
    } else {
        let atoms: u128 = trimmed
            .parse()
            .map_err(|e| format!("invalid integer balance {raw:?}: {e}"))?;
        Ok((atoms as f64) / (TOKEN_SCALE as f64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantizes_buy_and_sell_orders_across_tick_sizes() {
        let r01 = TickRounding::from_tick_str("0.01").unwrap();
        let buy = quantize_limit_order(Side::Buy, 0.52, 10.0, r01, 5.0).unwrap();
        assert_eq!(buy.side, OrderSide::Buy);
        assert_eq!(buy.maker_amount, 5_200_000); // 5.20 USDC
        assert_eq!(buy.taker_amount, 10_000_000); // 10.00 shares

        let sell = quantize_limit_order(Side::Sell, 0.52, 10.25, r01, 5.0).unwrap();
        assert_eq!(sell.side, OrderSide::Sell);
        assert_eq!(sell.maker_amount, 10_250_000); // 10.25 shares
        assert_eq!(sell.taker_amount, 5_330_000); // 5.33 USDC

        let r001 = TickRounding::from_tick_str("0.001").unwrap();
        let fine = quantize_limit_order(Side::Buy, 0.035, 10.0, r001, 5.0).unwrap();
        assert_eq!(fine.maker_amount, 350_000); // 0.350 USDC
        assert_eq!(fine.taker_amount, 10_000_000); // 10.00 shares

        let r0001 = TickRounding::from_tick_str("0.0001").unwrap();
        let ultra = quantize_limit_order(Side::Buy, 0.9999, 10.01, r0001, 5.0).unwrap();
        assert_eq!(ultra.maker_amount, 10_008_999); // 10.008999 USDC
        assert_eq!(ultra.taker_amount, 10_010_000); // 10.01 shares
    }

    #[test]
    fn classifies_local_price_and_size_rejections() {
        let r01 = TickRounding::from_tick_str("0.01").unwrap();
        assert!(matches!(
            quantize_limit_order(Side::Buy, 0.525, 10.0, r01, 5.0),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            quantize_limit_order(Side::Buy, 0.0, 10.0, r01, 5.0),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            quantize_limit_order(Side::Buy, 1.0, 10.0, r01, 5.0),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            quantize_limit_order(Side::Buy, 0.50, 4.99, r01, 5.0),
            Err(RejectReason::InvalidSize(_))
        ));
        assert!(matches!(
            quantize_limit_order(Side::Buy, 0.50, 0.0, r01, 5.0),
            Err(RejectReason::InvalidSize(_))
        ));
        assert!(matches!(
            quantize_limit_order(Side::Buy, 0.50, 10.005, r01, 5.0),
            Err(RejectReason::InvalidSize(_))
        ));
        assert!(matches!(
            quantize_limit_order(Side::Buy, 0.50, 1e30, r01, 5.0),
            Err(RejectReason::InvalidSize(_))
        ));
    }

    #[test]
    fn parses_raw_atom_balances() {
        assert_eq!(parse_raw_atoms("12500000").unwrap(), 12.5);
        assert_eq!(parse_raw_atoms("0").unwrap(), 0.0);
        assert_eq!(parse_raw_atoms("12.5").unwrap(), 12.5);
    }
}
