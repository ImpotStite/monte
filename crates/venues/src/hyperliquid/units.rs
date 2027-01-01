//! How one Hyperliquid perp's orders are written: its asset index, and
//! prices and sizes as the decimal strings the exchange takes.
//!
//! A size has at most `szDecimals` decimals. A price has at most
//! `6 - szDecimals` decimals and, unless it is a whole number, at most five
//! significant figures. So the price grid is not one tick: BTC (5 size
//! decimals) takes any whole-dollar price but no cents, and a coin near 2,000
//! with 2 size decimals takes 2,000.1 but not 2,000.15 nor, above 10,000,
//! 10,000.5. A price or size off the grid is refused, never rounded: a
//! rounded order would trade a price or size the strategy did not ask for.

use super::{MarketKind, outcome_balance_coin, parse_outcome_coin};
use crate::units::{decimal_text, to_raw};

/// Significant figures a price that is not a whole number may have.
const PRICE_SIGNIFICANT_FIGURES: usize = 5;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OrderUnits {
    /// The asset ID an order signs: perp universe index or
    /// `100_000_000 + 10 * outcome + side` for HIP-4 outcomes.
    pub asset: u32,
    /// The coin, e.g. `BTC` or `#713380`.
    pub coin: String,
    kind: MarketKind,
    sz_decimals: u32,
    max_price_decimals: u32,
}

impl OrderUnits {
    pub(crate) fn new(asset: u32, coin: &str, sz_decimals: u32) -> Self {
        Self {
            asset,
            coin: coin.to_owned(),
            kind: MarketKind::Perp,
            sz_decimals,
            max_price_decimals: 6u32.saturating_sub(sz_decimals),
        }
    }

    pub(crate) fn new_outcome(asset: u32, coin: &str) -> Self {
        Self {
            asset,
            coin: coin.to_owned(),
            kind: MarketKind::Outcome,
            sz_decimals: 0,
            max_price_decimals: 5,
        }
    }

    pub(crate) fn kind(&self) -> MarketKind {
        self.kind
    }

    /// For HIP-4 outcomes (`#<encoding>`), the `spotClearinghouseState`
    /// balance token name (`+<encoding>`). `None` for perps.
    pub(crate) fn balance_coin(&self) -> Option<String> {
        if self.kind != MarketKind::Outcome {
            return None;
        }
        let (outcome, side) = parse_outcome_coin(&self.coin).ok()?;
        outcome_balance_coin(outcome, side).ok()
    }

    pub(crate) fn sz_decimals(&self) -> u32 {
        self.sz_decimals
    }

    /// `price` as the exchange takes it, or why it is off the price grid.
    pub(crate) fn price(&self, price: f64) -> Result<String, String> {
        if self.kind == MarketKind::Outcome && !(price > 0.0 && price < 1.0) {
            return Err(format!(
                "price {price} must be strictly between 0 and 1 (Hyperliquid {} outcome)",
                self.coin
            ));
        }
        let raw = to_raw(price, self.max_price_decimals)
            .map_err(|error| format!("price {price} {error} (Hyperliquid {} prices)", self.coin))?;
        if raw == 0 {
            return Err(format!("price {price} must be positive"));
        }
        if self.kind == MarketKind::Outcome && raw >= 10u128.pow(self.max_price_decimals) {
            return Err(format!(
                "price {price} must be strictly between 0 and 1 (Hyperliquid {} outcome)",
                self.coin
            ));
        }
        let text = decimal_text(raw, self.max_price_decimals);
        if text.contains('.') && significant_figures(&text) > PRICE_SIGNIFICANT_FIGURES {
            return Err(format!(
                "price {text} has more than {PRICE_SIGNIFICANT_FIGURES} significant figures; \
                 Hyperliquid takes only whole-number prices past that"
            ));
        }
        Ok(text)
    }

    /// `quantity` in lots of `10^-szDecimals`.
    pub(crate) fn quantity(&self, quantity: f64) -> Result<u64, String> {
        let raw = to_raw(quantity, self.sz_decimals)
            .map_err(|error| format!("quantity {quantity} {error}"))?;
        let lots = u64::try_from(raw).map_err(|_| format!("quantity {quantity} is too large"))?;
        if lots == 0 {
            return Err(format!("quantity {quantity} must be positive"));
        }
        Ok(lots)
    }

    /// A size the venue reports (a fill, a remaining size, a position), in
    /// lots. Unlike [`Self::quantity`], zero is allowed.
    pub(crate) fn reported_quantity(&self, text: &str) -> Result<u64, String> {
        let value = text
            .parse::<f64>()
            .map_err(|error| format!("size {text:?}: {error}"))?;
        let raw =
            to_raw(value, self.sz_decimals).map_err(|error| format!("size {text} {error}"))?;
        u64::try_from(raw).map_err(|_| format!("size {text} is too large"))
    }

    /// A signed size the venue reports, such as a position's `szi`, in lots.
    pub(crate) fn reported_signed_quantity(&self, text: &str) -> Result<i128, String> {
        match text.strip_prefix('-') {
            Some(magnitude) => Ok(-i128::from(self.reported_quantity(magnitude)?)),
            None => Ok(i128::from(self.reported_quantity(text)?)),
        }
    }

    pub(crate) fn quantity_text(&self, lots: u64) -> String {
        decimal_text(u128::from(lots), self.sz_decimals)
    }

    pub(crate) fn signed_quantity_text(&self, lots: i128) -> String {
        let text = self.quantity_text(lots.unsigned_abs() as u64);
        if lots < 0 { format!("-{text}") } else { text }
    }

    /// Every price the strategy quotes is a multiple of `tick_size`, so the
    /// tick must have no more decimals than a price may, and for perps the
    /// prices around `mid` must pass the significant-figure rule. A tick of 0.5
    /// on BTC near 60,000 fails: 60,000.5 has six significant figures.
    /// For HIP-4 outcomes, any price in `(0, 1)` with `<= 5` decimal places
    /// already has `<= 5` significant figures, so `self.price(tick_size)` is
    /// sufficient and `mid` is not required.
    pub(crate) fn check_tick_size(&self, tick_size: f64, mid: Option<f64>) -> Result<(), String> {
        self.price(tick_size).map_err(|error| {
            format!(
                "tick_size {tick_size} is off Hyperliquid {}'s price grid ({error})",
                self.coin
            )
        })?;
        if self.kind == MarketKind::Outcome {
            return Ok(());
        }
        let Some(mid) = mid.filter(|m| m.is_finite() && *m > 0.0) else {
            return Err(format!("Hyperliquid {} has no mid price", self.coin));
        };
        let near = (mid / tick_size).round();
        for ticks in [near, near + 1.0] {
            let price = ticks * tick_size;
            // Floating-point multiples of the tick land a few units in the
            // last place off; snap them to the tick's own decimals.
            let snapped = format!("{price:.*}", decimals(tick_size)).parse::<f64>();
            self.price(snapped.unwrap_or(price)).map_err(|error| {
                format!(
                    "tick_size {tick_size} does not fit Hyperliquid {}'s price grid near \
                     {mid}: {error}",
                    self.coin
                )
            })?;
        }
        Ok(())
    }
}

/// Significant figures of a positive decimal: its digits, less leading zeros.
fn significant_figures(text: &str) -> usize {
    text.chars()
        .filter(char::is_ascii_digit)
        .skip_while(|digit| *digit == '0')
        .count()
}

/// Decimals in `value`'s shortest decimal form.
fn decimals(value: f64) -> usize {
    let text = format!("{value}");
    text.split_once('.')
        .map_or(0, |(_, fraction)| fraction.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn btc() -> OrderUnits {
        OrderUnits::new(0, "BTC", 5)
    }

    #[test]
    fn prices_follow_the_decimal_and_significant_figure_rules() {
        let btc = btc();
        assert_eq!(btc.balance_coin(), None);
        assert_eq!(btc.price(60_123.0).unwrap(), "60123");
        assert_eq!(btc.price(123_456.0).unwrap(), "123456");
        assert_eq!(btc.price(6_012.3).unwrap(), "6012.3");
        assert!(
            btc.price(60_123.5)
                .unwrap_err()
                .contains("significant figures")
        );
        assert!(btc.price(0.0).is_err());
        // One price decimal for BTC.
        assert!(btc.price(6_012.35).unwrap_err().contains("decimal places"));
        let units = OrderUnits::new(1, "ETH", 2);
        assert_eq!(units.price(1_234.5).unwrap(), "1234.5");
        assert!(units.price(1_234.56).is_err());
        let units = OrderUnits::new(2, "DOGE", 0);
        assert_eq!(units.price(0.001234).unwrap(), "0.001234");
        assert!(units.price(0.0012345).is_err());
        let units = OrderUnits::new(3, "X", 1);
        assert_eq!(units.price(0.01234).unwrap(), "0.01234");
        assert!(units.price(0.012345).is_err());
    }

    #[test]
    fn sizes_are_whole_lots() {
        let btc = btc();
        for size in [0.0004099999999999996, 0.00041000000000000037] {
            let lots = btc.quantity(size).unwrap();
            assert_eq!(lots, 41);
            assert_eq!(btc.quantity_text(lots), "0.00041");
        }
        assert_eq!(btc.quantity(0.001).unwrap(), 100);
        assert_eq!(btc.quantity_text(100), "0.001");
        assert!(btc.quantity(0.000001).is_err());
        assert!(btc.quantity(0.0).is_err());
        assert_eq!(btc.reported_quantity("0.0").unwrap(), 0);
        assert_eq!(btc.reported_signed_quantity("-0.19397").unwrap(), -19_397);
        assert_eq!(btc.signed_quantity_text(-19_397), "-0.19397");
        assert!(btc.reported_quantity("0.000001").is_err());
    }

    #[test]
    fn the_tick_must_fit_the_grid_near_the_mid() {
        let btc = btc();
        btc.check_tick_size(1.0, Some(60_123.4)).unwrap();
        btc.check_tick_size(0.1, Some(6_012.3)).unwrap();
        let error = btc.check_tick_size(0.5, Some(60_123.4)).unwrap_err();
        assert!(error.contains("near 60123.4"), "{error}");
        assert!(btc.check_tick_size(0.05, Some(60.0)).is_err());
        let units = OrderUnits::new(1, "ETH", 4);
        units.check_tick_size(0.01, Some(2_345.67)).unwrap_err();
        units.check_tick_size(0.1, Some(2_345.67)).unwrap();
        units.check_tick_size(0.01, Some(345.67)).unwrap();
        assert!(btc.check_tick_size(1.0, Some(f64::NAN)).is_err());
        assert!(btc.check_tick_size(1.0, None).is_err());
    }

    #[test]
    fn outcome_units_enforce_probability_bounds_and_whole_shares() {
        let outcome = OrderUnits::new_outcome(100_713_380, "#713380");
        assert_eq!(outcome.kind(), MarketKind::Outcome);
        assert_eq!(outcome.balance_coin().as_deref(), Some("+713380"));
        assert_eq!(outcome.price(0.00024).unwrap(), "0.00024");
        assert_eq!(outcome.price(0.49729).unwrap(), "0.49729");
        assert_eq!(outcome.price(0.99976).unwrap(), "0.99976");
        for bad in [
            0.0,
            -0.1,
            f64::NAN,
            f64::INFINITY,
            1.0,
            1.0 - 1e-16,
            1.05,
            0.123456,
        ] {
            assert!(outcome.price(bad).is_err(), "{bad}");
        }
        assert_eq!(outcome.quantity(10.0).unwrap(), 10);
        assert_eq!(outcome.quantity_text(10), "10");
        assert!(outcome.quantity(0.0).is_err());
        assert!(outcome.quantity(0.5).is_err());
        assert_eq!(outcome.reported_quantity("15").unwrap(), 15);
        assert!(outcome.reported_quantity("15.5").is_err());
        // Outcome tick checks do not depend on mid and work near 0, 1, or empty books.
        outcome.check_tick_size(0.001, None).unwrap();
        outcome.check_tick_size(0.001, Some(0.0004)).unwrap();
        outcome.check_tick_size(0.001, Some(0.999)).unwrap();
        outcome.check_tick_size(0.00001, None).unwrap();
        assert!(outcome.check_tick_size(0.000001, None).is_err());
        assert!(outcome.check_tick_size(1.0, None).is_err());
    }
}
