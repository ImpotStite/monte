//! Bybit price and quantity grids, checked before sending an order.
//!
//! Every price must be a positive multiple of `priceFilter.tickSize`, every
//! quantity a positive multiple of `qty_step` (`basePrecision` on spot,
//! `qtyStep` on linear) and at least `min_order_qty`, and the order notional
//! (`price * qty`) at least `min_notional` (`minOrderAmt` on spot,
//! `minNotionalValue` on linear). Nothing is rounded silently: an off-grid
//! order is refused locally with a specific [`RejectReason`].

use super::{Category, LeverageFilter, MarketDefinition};
use crate::units::DecimalStep;
use monte_execution::RejectReason;

/// The venue rules for one Bybit spot or linear perpetual market.
#[derive(Clone, Debug)]
pub(crate) struct OrderUnits {
    pub(crate) category: Category,
    pub(crate) symbol: String,
    pub(crate) base: String,
    pub(crate) quote: String,
    price_step: DecimalStep,
    pub(super) qty_step: DecimalStep,
    min_qty: f64,
    min_notional: f64,
}

impl OrderUnits {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self, String> {
        let price_step = DecimalStep::parse(&definition.tick_size, "Bybit", "tickSize")?;
        let qty_step = DecimalStep::parse(&definition.qty_step, "Bybit", "qtyStep")?;
        let min_qty = parse_optional_nonneg(definition.min_order_qty.as_deref(), "minOrderQty")?;
        let min_notional =
            parse_optional_nonneg(definition.min_notional.as_deref(), "minNotional")?;
        Ok(Self {
            category: definition.category,
            symbol: definition.symbol.clone(),
            base: definition.base.clone(),
            quote: definition.quote.clone(),
            price_step,
            qty_step,
            min_qty,
            min_notional,
        })
    }

    /// Configured `tick_size` must be a positive multiple of the venue's tick.
    pub(crate) fn check_tick_size(&self, tick_size: f64) -> Result<(), String> {
        self.price_step
            .format_positive(tick_size, "tick_size")
            .map(|_| ())
            .map_err(|error| {
                format!(
                    "configured tick_size {tick_size} does not match Bybit {} tickSize {}: {error}",
                    self.symbol,
                    self.price_step.value()
                )
            })
    }

    /// Format `(price, quantity)` for an order, enforcing tick, size step,
    /// minimum quantity, and minimum notional.
    pub(crate) fn format_order(
        &self,
        price: f64,
        quantity: f64,
    ) -> Result<(String, String, u64), RejectReason> {
        let price_str = self
            .price_step
            .format_positive(price, "price")
            .map_err(RejectReason::InvalidPrice)?;
        let (steps, qty_str) = self
            .qty_step
            .quantize_positive(quantity, "quantity")
            .map_err(RejectReason::InvalidSize)?;
        if self.min_qty > 0.0 && quantity + 1e-12 < self.min_qty {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} is below Bybit {} minOrderQty {}",
                self.symbol, self.min_qty
            )));
        }
        let notional = price * quantity;
        if self.min_notional > 0.0 && notional + 1e-9 < self.min_notional {
            return Err(RejectReason::BelowMinimumValue(format!(
                "order value {notional:.4} {} is below Bybit {} minimum {}",
                self.quote, self.symbol, self.min_notional
            )));
        }
        Ok((price_str, qty_str, steps))
    }

    /// Check that a linear perpetual's configured leverage fits Bybit's
    /// `leverageFilter`, and return its wire string (e.g. `"5"` or `"2.5"`).
    pub(crate) fn check_leverage(
        &self,
        leverage: f64,
        filter: Option<&LeverageFilter>,
    ) -> Result<String, String> {
        if !leverage.is_finite() || leverage <= 0.0 {
            return Err(format!("invalid leverage {leverage}"));
        }
        let Some(filter) = filter else {
            // If instruments-info omitted leverageFilter, still require >= 1.
            if leverage < 1.0 {
                return Err(format!("leverage {leverage} must be at least 1"));
            }
            return Ok(format_clean_f64(leverage));
        };
        let min = parse_positive_f64(&filter.min_leverage, "minLeverage")?;
        let max = parse_positive_f64(&filter.max_leverage, "maxLeverage")?;
        let step = DecimalStep::parse(&filter.leverage_step, "Bybit", "leverageStep")?;
        if leverage + 1e-9 < min || leverage - 1e-9 > max {
            return Err(format!(
                "leverage {leverage} is outside Bybit {} range [{min}, {max}]",
                self.symbol
            ));
        }
        step.format_positive(leverage, "leverage").map_err(|error| {
            format!(
                "leverage {leverage} does not fit Bybit {} leverageStep {}: {error}",
                self.symbol, filter.leverage_step
            )
        })
    }

    /// Batch size cap Bybit allows on `order.create-batch` / `order.cancel-batch`.
    pub(crate) fn max_batch_size(&self) -> usize {
        match self.category {
            Category::Spot => 10,
            Category::Linear => 20,
        }
    }
}

fn parse_optional_nonneg(text: Option<&str>, label: &str) -> Result<f64, String> {
    let Some(text) = text.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(0.0);
    };
    let value: f64 = text
        .parse()
        .map_err(|_| format!("invalid Bybit {label} {text:?}"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(format!("invalid Bybit {label} {text:?}"));
    }
    Ok(value)
}

fn parse_positive_f64(text: &str, label: &str) -> Result<f64, String> {
    let value: f64 = text
        .trim()
        .parse()
        .map_err(|_| format!("invalid Bybit {label} {text:?}"))?;
    if !value.is_finite() || value <= 0.0 {
        return Err(format!("invalid Bybit {label} {text:?}"));
    }
    Ok(value)
}

fn format_clean_f64(value: f64) -> String {
    let text = format!("{value:.6}");
    let trimmed = text.trim_end_matches('0').trim_end_matches('.');
    trimmed.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn btc_linear() -> OrderUnits {
        OrderUnits::from_definition(&MarketDefinition {
            schema_version: 2,
            instrument: "BYBIT.BTCUSDTP".to_owned(),
            category: Category::Linear,
            symbol: "BTCUSDT".to_owned(),
            base: "BTC".to_owned(),
            quote: "USDT".to_owned(),
            tick_size: "0.10".to_owned(),
            qty_step: "0.001".to_owned(),
            min_order_qty: Some("0.001".to_owned()),
            min_notional: Some("5".to_owned()),
        })
        .unwrap()
    }

    #[test]
    fn checks_tick_size_and_formats_valid_orders() {
        let units = btc_linear();
        assert!(units.check_tick_size(0.1).is_ok());
        assert!(units.check_tick_size(0.5).is_ok());
        assert!(units.check_tick_size(0.05).is_err());

        let (price, qty, _) = units.format_order(80_000.1, 0.002).unwrap();
        assert_eq!(price, "80000.1");
        assert_eq!(qty, "0.002");
    }

    #[test]
    fn refuses_off_grid_and_below_minimum_orders_with_specific_reasons() {
        let units = btc_linear();
        assert!(matches!(
            units.format_order(80_000.15, 0.002),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            units.format_order(80_000.1, 0.0015),
            Err(RejectReason::InvalidSize(_))
        ));
        assert!(matches!(
            units.format_order(1000.0, 0.001),
            Err(RejectReason::BelowMinimumValue(_))
        ));
    }

    #[test]
    fn validates_leverage_against_filter() {
        let units = btc_linear();
        let filter = LeverageFilter {
            min_leverage: "1".to_owned(),
            max_leverage: "100".to_owned(),
            leverage_step: "0.01".to_owned(),
        };
        assert_eq!(units.check_leverage(5.0, Some(&filter)).unwrap(), "5");
        assert_eq!(units.check_leverage(2.5, Some(&filter)).unwrap(), "2.5");
        assert!(units.check_leverage(0.5, Some(&filter)).is_err());
        assert!(units.check_leverage(101.0, Some(&filter)).is_err());
    }
}
