//! Price and size rules for one Coinbase spot product, from the Advanced Trade
//! `GET /api/v3/brokerage/products/{product_id}` response.
//!
//! Every order is validated against these before anything is sent: a price off
//! `quote_increment`, a size off `base_increment` or outside
//! `[base_min_size, base_max_size]`, or a notional below `quote_min_size` fails
//! fast with a local `RejectReason`.

use monte_execution::RejectReason;
use serde::Deserialize;

/// Tolerance for checking whether a floating-point price or size lands on a
/// decimal increment grid.
const GRID_TOLERANCE: f64 = 1e-6;

/// One spot product from `GET /api/v3/brokerage/products/{product_id}`.
#[derive(Clone, Debug, Deserialize)]
pub struct BrokerageProduct {
    pub product_id: String,
    pub base_currency_id: String,
    pub quote_currency_id: String,
    #[serde(default)]
    pub product_type: Option<String>,
    pub quote_increment: String,
    pub base_increment: String,
    #[serde(default)]
    pub base_min_size: Option<String>,
    #[serde(default)]
    pub base_max_size: Option<String>,
    #[serde(default)]
    pub quote_min_size: Option<String>,
    #[serde(default)]
    pub quote_max_size: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub is_disabled: bool,
    #[serde(default)]
    pub trading_disabled: bool,
    #[serde(default)]
    pub cancel_only: bool,
    #[serde(default)]
    pub view_only: bool,
}

impl BrokerageProduct {
    /// Check that this product is an active, tradable spot market and derive
    /// its canonical `MarketDefinition`.
    pub fn into_spot_definition(self) -> Result<(super::MarketDefinition, MarketUnits), String> {
        if let Some(kind) = self.product_type.as_deref()
            && !kind.is_empty()
            && !kind.eq_ignore_ascii_case("SPOT")
        {
            return Err(format!(
                "Coinbase product {} has product_type {kind}; order entry trades only SPOT",
                self.product_id
            ));
        }
        if self.is_disabled || self.trading_disabled || self.cancel_only || self.view_only {
            return Err(format!(
                "Coinbase product {} is not tradable (disabled={}, trading_disabled={}, \
                 cancel_only={}, view_only={})",
                self.product_id,
                self.is_disabled,
                self.trading_disabled,
                self.cancel_only,
                self.view_only
            ));
        }
        if let Some(status) = self.status.as_deref()
            && !status.is_empty()
            && !status.eq_ignore_ascii_case("online")
        {
            return Err(format!(
                "Coinbase product {} status is {status:?}, not online",
                self.product_id
            ));
        }
        let symbol = format!(
            "{}{}",
            crate::market_rest::symbol_part("Coinbase", &self.base_currency_id)?,
            crate::market_rest::symbol_part("Coinbase", &self.quote_currency_id)?
        );
        let instrument = format!("{}.{symbol}", super::VENUE);
        let units = MarketUnits::from_product(&self)?;
        let definition = super::MarketDefinition {
            schema_version: super::DEFINITION_SCHEMA_VERSION,
            instrument,
            product_id: self.product_id,
            kind: "spot".to_owned(),
            base: self.base_currency_id,
            quote: self.quote_currency_id,
            quote_increment: self.quote_increment,
            base_increment: self.base_increment,
            base_min_size: non_empty(self.base_min_size),
            quote_min_size: non_empty(self.quote_min_size),
        };
        Ok((definition, units))
    }
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|s| !s.trim().is_empty())
}

/// Validated numeric grids and size limits for one Coinbase spot product.
#[derive(Clone, Debug)]
pub struct MarketUnits {
    pub product_id: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub quote_increment: f64,
    pub price_decimals: usize,
    pub base_increment: f64,
    pub size_decimals: usize,
    pub base_min_size: Option<f64>,
    pub base_max_size: Option<f64>,
    pub quote_min_size: Option<f64>,
    pub quote_max_size: Option<f64>,
}

impl MarketUnits {
    pub fn from_product(product: &BrokerageProduct) -> Result<Self, String> {
        let quote_increment = parse_positive(&product.quote_increment, "quote_increment")?;
        let base_increment = parse_positive(&product.base_increment, "base_increment")?;
        let price_decimals = decimal_places(&product.quote_increment);
        let size_decimals = decimal_places(&product.base_increment);
        let base_min_size =
            parse_optional_positive(product.base_min_size.as_deref(), "base_min_size")?;
        let base_max_size =
            parse_optional_positive(product.base_max_size.as_deref(), "base_max_size")?;
        let quote_min_size =
            parse_optional_positive(product.quote_min_size.as_deref(), "quote_min_size")?;
        let quote_max_size =
            parse_optional_positive(product.quote_max_size.as_deref(), "quote_max_size")?;
        Ok(Self {
            product_id: product.product_id.clone(),
            base_currency: product.base_currency_id.clone(),
            quote_currency: product.quote_currency_id.clone(),
            quote_increment,
            price_decimals,
            base_increment,
            size_decimals,
            base_min_size,
            base_max_size,
            quote_min_size,
            quote_max_size,
        })
    }

    /// Check that `tick_size` is a positive whole multiple of `quote_increment`.
    pub fn check_tick_size(&self, tick_size: f64) -> Result<(), String> {
        if !tick_size.is_finite() || tick_size <= 0.0 {
            return Err(format!("tick_size {tick_size} must be positive"));
        }
        let ratio = tick_size / self.quote_increment;
        let rounded = ratio.round();
        if rounded < 1.0 || (ratio - rounded).abs() > GRID_TOLERANCE {
            return Err(format!(
                "tick_size {tick_size} is not a whole multiple of Coinbase {} quote_increment {}",
                self.product_id, self.quote_increment
            ));
        }
        Ok(())
    }

    /// Validate `price` and `quantity` against the product's price grid, size
    /// grid, and min/max limits, returning `(limit_price, base_size)` strings
    /// formatted to the product's exact decimals.
    pub fn format_order(
        &self,
        price: f64,
        quantity: f64,
    ) -> Result<(String, String), RejectReason> {
        let price_text = self.format_price(price)?;
        let size_text = self.format_size(quantity)?;
        self.check_notional(price, quantity)?;
        Ok((price_text, size_text))
    }

    pub fn format_price(&self, price: f64) -> Result<String, RejectReason> {
        if !price.is_finite() || price <= 0.0 {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} must be positive"
            )));
        }
        let ticks = price / self.quote_increment;
        let rounded = ticks.round();
        if rounded < 1.0 || (ticks - rounded).abs() > GRID_TOLERANCE {
            return Err(RejectReason::InvalidPrice(format!(
                "price {price} is not a multiple of quote_increment {}",
                self.quote_increment
            )));
        }
        let snapped = rounded * self.quote_increment;
        Ok(format_fixed(snapped, self.price_decimals))
    }

    pub fn format_size(&self, quantity: f64) -> Result<String, RejectReason> {
        if !quantity.is_finite() || quantity <= 0.0 {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} must be positive"
            )));
        }
        let steps = quantity / self.base_increment;
        let rounded = steps.round();
        if rounded < 1.0 || (steps - rounded).abs() > GRID_TOLERANCE {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {quantity} is not a multiple of base_increment {}",
                self.base_increment
            )));
        }
        let snapped = rounded * self.base_increment;
        if let Some(min_size) = self.base_min_size
            && snapped + self.base_increment * GRID_TOLERANCE < min_size
        {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {snapped} is below Coinbase base_min_size {min_size}"
            )));
        }
        if let Some(max_size) = self.base_max_size
            && snapped - self.base_increment * GRID_TOLERANCE > max_size
        {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {snapped} exceeds Coinbase base_max_size {max_size}"
            )));
        }
        Ok(format_fixed(snapped, self.size_decimals))
    }

    pub fn check_notional(&self, price: f64, quantity: f64) -> Result<(), RejectReason> {
        let notional = price * quantity;
        if !notional.is_finite() || notional <= 0.0 {
            return Err(RejectReason::InvalidOrder(format!(
                "order notional {notional} is invalid"
            )));
        }
        if let Some(min_quote) = self.quote_min_size
            && notional + min_quote * 1e-9 < min_quote
        {
            return Err(RejectReason::BelowMinimumValue(format!(
                "order notional {notional:.6} is below Coinbase quote_min_size {min_quote}"
            )));
        }
        if let Some(max_quote) = self.quote_max_size
            && notional - max_quote * 1e-9 > max_quote
        {
            return Err(RejectReason::InvalidSize(format!(
                "order notional {notional:.6} exceeds Coinbase quote_max_size {max_quote}"
            )));
        }
        Ok(())
    }
}

fn parse_positive(text: &str, field: &str) -> Result<f64, String> {
    let value = text
        .trim()
        .parse::<f64>()
        .map_err(|_| format!("Coinbase {field} {text:?} is not a number"))?;
    if !value.is_finite() || value <= 0.0 {
        return Err(format!("Coinbase {field} {text:?} must be positive"));
    }
    Ok(value)
}

fn parse_optional_positive(text: Option<&str>, field: &str) -> Result<Option<f64>, String> {
    let Some(text) = text.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let value = text
        .parse::<f64>()
        .map_err(|_| format!("Coinbase {field} {text:?} is not a number"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(format!("Coinbase {field} {text:?} is invalid"));
    }
    Ok((value > 0.0).then_some(value))
}

/// Number of fractional digits in a decimal increment string such as `"0.000001"`
/// -> 6, `"1e-8"` -> 8, or `"1"` -> 0.
fn decimal_places(increment: &str) -> usize {
    let trimmed = increment.trim();
    let (mantissa, exp) = match trimmed.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<isize>().unwrap_or(0)),
        None => (trimmed, 0),
    };
    let frac_len = match mantissa.split_once('.') {
        Some((_, frac)) => frac.trim_end_matches('0').len() as isize,
        None => 0,
    };
    (frac_len - exp).max(0) as usize
}

/// Format `value` with at most `decimals` fractional digits, trimming trailing
/// fractional zeros (e.g. `10.50` -> `"10.5"`, `10.00` -> `"10"`).
fn format_fixed(value: f64, decimals: usize) -> String {
    let formatted = format!("{value:.decimals$}");
    if decimals == 0 {
        return formatted;
    }
    let trimmed = formatted.trim_end_matches('0').trim_end_matches('.');
    if trimmed == "-0" || trimmed.is_empty() {
        "0".to_owned()
    } else {
        trimmed.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mon_product() -> BrokerageProduct {
        BrokerageProduct {
            product_id: "MON-USD".to_owned(),
            base_currency_id: "MON".to_owned(),
            quote_currency_id: "USD".to_owned(),
            product_type: Some("SPOT".to_owned()),
            quote_increment: "0.000001".to_owned(),
            base_increment: "1".to_owned(),
            base_min_size: Some("10".to_owned()),
            base_max_size: Some("1000000".to_owned()),
            quote_min_size: Some("1".to_owned()),
            quote_max_size: Some("10000000".to_owned()),
            status: Some("online".to_owned()),
            is_disabled: false,
            trading_disabled: false,
            cancel_only: false,
            view_only: false,
        }
    }

    #[test]
    fn validates_tick_size_and_formats_valid_orders() {
        let (_, units) = mon_product().into_spot_definition().unwrap();
        assert!(units.check_tick_size(0.000001).is_ok());
        assert!(units.check_tick_size(0.00001).is_ok());
        assert!(units.check_tick_size(0.0000005).is_err());

        let (price, size) = units.format_order(0.025123, 100.0).unwrap();
        assert_eq!(price, "0.025123");
        assert_eq!(size, "100");
    }

    #[test]
    fn refuses_off_grid_and_below_minimum_orders_locally() {
        let (_, units) = mon_product().into_spot_definition().unwrap();
        assert!(matches!(
            units.format_order(0.0251234, 100.0),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            units.format_order(0.025, 100.5),
            Err(RejectReason::InvalidSize(_))
        ));
        assert!(matches!(
            units.format_order(0.025, 5.0),
            Err(RejectReason::InvalidSize(_))
        ));
        // 10 * 0.025 = 0.25 < quote_min_size 1.0
        assert!(matches!(
            units.format_order(0.025, 10.0),
            Err(RejectReason::BelowMinimumValue(_))
        ));
    }

    #[test]
    fn refuses_non_spot_or_disabled_products() {
        let mut perp = mon_product();
        perp.product_type = Some("FUTURE".to_owned());
        assert!(perp.into_spot_definition().is_err());

        let mut cancel_only = mon_product();
        cancel_only.cancel_only = true;
        assert!(cancel_only.into_spot_definition().is_err());
    }

    #[test]
    fn refuses_off_grid_on_high_priced_product() {
        let btc = BrokerageProduct {
            product_id: "BTC-USD".to_owned(),
            base_currency_id: "BTC".to_owned(),
            quote_currency_id: "USD".to_owned(),
            quote_increment: "0.01".to_owned(),
            base_increment: "0.00000001".to_owned(),
            base_min_size: Some("0.00001".to_owned()),
            base_max_size: Some("1000".to_owned()),
            quote_min_size: Some("1".to_owned()),
            quote_max_size: Some("1000000".to_owned()),
            product_type: Some("SPOT".to_owned()),
            status: Some("online".to_owned()),
            is_disabled: false,
            trading_disabled: false,
            cancel_only: false,
            view_only: false,
        };
        let (_, units) = btc.into_spot_definition().unwrap();
        // 80,000.01 is 8,000,001 ticks — exact on-grid price and size pass.
        let (p, s) = units.format_order(80_000.01, 0.01).unwrap();
        assert_eq!(p, "80000.01");
        assert_eq!(s, "0.01");
        // Half-tick and tenth-tick off-grid prices must be rejected locally,
        // never silently snapped.
        assert!(matches!(
            units.format_order(80_000.005, 0.01),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            units.format_order(80_000.001, 0.01),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            units.format_order(80_000.01, 0.010000005),
            Err(RejectReason::InvalidSize(_))
        ));
    }
}
