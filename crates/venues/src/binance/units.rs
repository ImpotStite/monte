//! Exact price, quantity, and notional rules for one Binance market, built
//! from its `exchangeInfo` filters (`PRICE_FILTER`, `LOT_SIZE`, `NOTIONAL` /
//! `MIN_NOTIONAL`), reusing [`crate::units`] for exact decimal scaling and
//! formatting.

use super::MarketDefinition;
use crate::units::DecimalStep;
use monte_execution::RejectReason;

/// How Binance (and Binance-dialect venues such as Based) quantize prices and
/// quantities on one symbol.
#[derive(Clone, Debug)]
pub(crate) struct OrderUnits {
    venue: &'static str,
    price_step: DecimalStep,
    qty_step: DecimalStep,
    /// Minimum quantity in steps (0 if unconstrained).
    min_qty_steps: u64,
    /// Minimum quote notional (0.0 if unconstrained).
    min_notional: f64,
}

impl OrderUnits {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self, String> {
        Self::from_filters(
            "Binance",
            &definition.symbol,
            &definition.tick_size,
            &definition.step_size,
            definition.min_qty.as_deref(),
            definition.min_notional.as_deref(),
        )
    }

    pub(crate) fn from_filters(
        venue: &'static str,
        symbol: &str,
        tick_size: &str,
        step_size: &str,
        min_qty: Option<&str>,
        min_notional: Option<&str>,
    ) -> Result<Self, String> {
        let price_step = DecimalStep::parse(tick_size, venue, "tick_size")
            .map_err(|e| format!("{venue} {symbol} invalid tick_size: {e}"))?;
        let qty_step = DecimalStep::parse(step_size, venue, "step_size")
            .map_err(|e| format!("{venue} {symbol} invalid step_size: {e}"))?;
        let min_qty_steps = match min_qty.map(str::trim).filter(|s| !s.is_empty()) {
            Some(text) => qty_step
                .parse_units_ceil(text)
                .map_err(|e| format!("{venue} {symbol} invalid min_qty {text:?}: {e}"))?,
            None => 0,
        };
        let min_notional = min_notional
            .map(|text| {
                text.parse::<f64>()
                    .map_err(|e| format!("{venue} {symbol} invalid min_notional {text:?}: {e}"))
            })
            .transpose()?
            .unwrap_or(0.0);
        Ok(Self {
            venue,
            price_step,
            qty_step,
            min_qty_steps,
            min_notional,
        })
    }

    /// Startup check: `configured_tick_size` must be a positive whole multiple
    /// of the venue's `PRICE_FILTER.tickSize`.
    pub(crate) fn check_tick_size(&self, configured_tick_size: f64) -> Result<(), String> {
        self.price_step
            .format_positive(configured_tick_size, "tick_size")
            .map(|_| ())
            .map_err(|reason| {
                format!(
                    "configured tick_size {configured_tick_size} does not fit {} tickSize {} \
                     ({reason})",
                    self.venue,
                    self.price_step.value()
                )
            })
    }

    /// Format a price on the venue's tick grid, or reject locally as
    /// `InvalidPrice`.
    pub(crate) fn format_price(&self, price: f64) -> Result<String, RejectReason> {
        self.price_step
            .format_positive(price, "price")
            .map_err(RejectReason::InvalidPrice)
    }

    /// Quantize and validate a quantity, returning `(steps, formatted_str)`, or
    /// reject locally as `InvalidSize`.
    pub(crate) fn format_quantity(&self, quantity: f64) -> Result<(u64, String), RejectReason> {
        let (steps, formatted) = self
            .qty_step
            .quantize_positive(quantity, "quantity")
            .map_err(RejectReason::InvalidSize)?;
        if steps < self.min_qty_steps {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} is below minimum {}",
                self.qty_to_f64(self.min_qty_steps)
            )));
        }
        Ok((steps, formatted))
    }

    /// Enforce `NOTIONAL` / `MIN_NOTIONAL`, rejecting locally as
    /// `BelowMinimumValue`.
    pub(crate) fn check_notional(&self, price: f64, quantity: f64) -> Result<(), RejectReason> {
        if self.min_notional > 0.0 && price * quantity + 1e-9 < self.min_notional {
            return Err(RejectReason::BelowMinimumValue(format!(
                "order value {} is below minimum {}",
                price * quantity,
                self.min_notional
            )));
        }
        Ok(())
    }

    /// Convert a decimal price string from the venue into integer ticks.
    pub(crate) fn price_from_str(&self, text: &str) -> Result<u64, String> {
        let value: f64 = text
            .parse()
            .map_err(|e| format!("invalid price {text:?}: {e}"))?;
        if !value.is_finite() || value < 0.0 {
            return Err(format!("invalid price {text:?}"));
        }
        Ok(self.price_to_ticks(value))
    }

    /// The nearest tick to a price.
    pub(crate) fn price_to_ticks(&self, price: f64) -> u64 {
        (price / self.price_step.value()).round() as u64
    }

    /// Convert a decimal quantity string from Binance into integer steps.
    pub(crate) fn qty_from_str(&self, text: &str) -> Result<u64, String> {
        let value: f64 = text
            .parse()
            .map_err(|e| format!("invalid quantity {text:?}: {e}"))?;
        if !value.is_finite() || value < 0.0 {
            return Err(format!("invalid quantity {text:?}"));
        }
        Ok((value / self.qty_step.value()).round() as u64)
    }

    /// Convert a signed decimal position string from Binance into signed steps.
    pub(crate) fn signed_qty_from_str(&self, text: &str) -> Result<i128, String> {
        let value: f64 = text
            .parse()
            .map_err(|e| format!("invalid position {text:?}: {e}"))?;
        if !value.is_finite() {
            return Err(format!("invalid position {text:?}"));
        }
        Ok((value / self.qty_step.value()).round() as i128)
    }

    pub(crate) fn step_size(&self) -> f64 {
        self.qty_step.value()
    }

    pub(crate) fn qty_to_f64(&self, steps: u64) -> f64 {
        steps as f64 * self.qty_step.value()
    }

    pub(crate) fn qty_to_string(&self, steps: u64) -> String {
        self.qty_step.format_units(steps)
    }

    #[cfg(test)]
    pub(crate) fn signed_qty_to_string(&self, steps: i128) -> String {
        self.qty_step.format_signed_units(steps)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binance::Category;

    fn def(
        tick: &str,
        step: &str,
        min_qty: Option<&str>,
        min_notional: Option<&str>,
    ) -> MarketDefinition {
        MarketDefinition {
            schema_version: 2,
            instrument: "BINANCE.BTCUSDT".into(),
            category: Category::Spot,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            tick_size: tick.into(),
            step_size: step.into(),
            min_qty: min_qty.map(str::to_owned),
            min_notional: min_notional.map(str::to_owned),
        }
    }

    #[test]
    fn formats_prices_and_quantities_on_grid() {
        let units = OrderUnits::from_definition(&def(
            "0.01000000",
            "0.00001000",
            Some("0.00001000"),
            Some("5.00000000"),
        ))
        .unwrap();
        assert!(units.check_tick_size(0.01).is_ok());
        assert!(units.check_tick_size(0.1).is_ok());
        assert!(units.check_tick_size(0.005).is_err());

        assert_eq!(units.format_price(80472.29).unwrap(), "80472.29");
        assert!(matches!(
            units.format_price(80472.295),
            Err(RejectReason::InvalidPrice(_))
        ));

        let (steps, text) = units.format_quantity(0.001).unwrap();
        assert_eq!(steps, 100);
        assert_eq!(text, "0.001");
        assert_eq!(units.qty_from_str("0.00100000").unwrap(), 100);

        assert!(units.check_notional(80000.0, 0.001).is_ok());
        assert!(matches!(
            units.check_notional(100.0, 0.01),
            Err(RejectReason::BelowMinimumValue(_))
        ));
    }

    #[test]
    fn enforces_min_qty_and_non_power_of_ten_steps() {
        let units = OrderUnits::from_definition(&def("0.05", "1", Some("10"), None)).unwrap();
        assert_eq!(units.format_price(100.15).unwrap(), "100.15");
        assert!(matches!(
            units.format_price(100.12),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            units.format_quantity(5.0),
            Err(RejectReason::InvalidSize(_))
        ));
        assert_eq!(units.format_quantity(10.0).unwrap(), (10, "10".to_owned()));
        assert_eq!(units.signed_qty_to_string(-10), "-10");
    }

    #[test]
    fn min_qty_exact_ceil_avoids_float_overshoot() {
        let units =
            OrderUnits::from_definition(&def("0.01", "0.00000001", Some("0.00001"), None)).unwrap();
        assert_eq!(
            units.format_quantity(0.00001).unwrap(),
            (1000, "0.00001".to_owned())
        );
    }
}
