//! What a venue accepts as an order's size on one instrument.

/// A venue's size rules for one instrument. The default sets none, which
/// leaves every size as the actor computed it.
///
/// A position is a running sum of fills in floating point, so the quantity
/// that would take it to flat carries residue: `0.00009000000000000021` for
/// nine 0.00001 lots, or `-0.0000000000829` for a position that is flat. A
/// venue refuses such a size, and one too small to trade, every time it is
/// sent, so an actor reducing a position sizes the order with these instead.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct OrderSizeRules {
    /// Size units per unit of the instrument: every size is a whole number
    /// of `1 / size_units`, as `100_000.0` for 0.00001 lots. `None` when the
    /// venue sets no grid.
    pub size_units: Option<f64>,
    /// The least an order may be worth, in quote; 0 for no minimum.
    pub min_notional: f64,
    /// The least quantity an order may be; 0 for no minimum beyond one size
    /// unit.
    pub min_quantity: f64,
}

/// How far from a whole number of size units, in units, a size may be and
/// still count as that number: far more than the residue a sum of fills
/// leaves, far less than a unit. Relative for sizes of many units, where
/// one floating-point ulp is itself a sizable fraction of a unit.
fn unit_tolerance(units: f64) -> f64 {
    (units.abs() * 1e-12).max(1e-6)
}

impl OrderSizeRules {
    /// `quantity` on the venue's size grid: the grid size it is within
    /// floating-point residue of, else the largest grid size under it. 0 when
    /// that is less than one size unit.
    pub fn on_grid(&self, quantity: f64) -> f64 {
        let Some(size_units) = self.size_units else {
            return quantity;
        };
        // NaN is not positive either.
        let positive = |value: f64| value > 0.0;
        if !positive(quantity) || !positive(size_units) {
            return 0.0;
        }
        let units = quantity * size_units;
        let nearest = units.round();
        let whole = if (units - nearest).abs() <= unit_tolerance(units) {
            nearest
        } else {
            units.floor()
        };
        // Dividing a whole number by a power of ten rounds once, to the
        // nearest double, as the decimal the venue writes does.
        if whole < 1.0 { 0.0 } else { whole / size_units }
    }

    /// Whether `quantity` is at least the venue's minimum quantity. That may
    /// be a product, such as OKX's 0.1 contracts of 0.1 AAVE, which floating
    /// point puts a hair above 0.01.
    pub fn meets_min_quantity(&self, quantity: f64) -> bool {
        quantity >= self.min_quantity * (1.0 - 1e-9)
    }

    /// Whether `quantity` at `price` is at least the venue's minimum
    /// quantity and worth at least its minimum value.
    pub fn meets_minimum(&self, quantity: f64, price: f64) -> bool {
        self.meets_min_quantity(quantity) && quantity * price >= self.min_notional
    }

    /// Whether `quantity`, as configured, is a whole number of size units,
    /// at least one: a configured order size is never rounded.
    pub fn is_on_grid(&self, quantity: f64) -> bool {
        let Some(size_units) = self.size_units else {
            return true;
        };
        let units = quantity * size_units;
        units.round() >= 1.0 && (units - units.round()).abs() <= unit_tolerance(units)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BTC_FIVE_DECIMALS: OrderSizeRules = OrderSizeRules {
        size_units: Some(100_000.0),
        min_notional: 0.0,
        min_quantity: 0.0,
    };

    /// KURU2 cbBTC: 1e-8 size units and a 10 USDC minimum.
    const KURU2_CBBTC: OrderSizeRules = OrderSizeRules {
        size_units: Some(1e8),
        min_notional: 10.0,
        min_quantity: 0.0,
    };

    #[test]
    fn residue_from_a_sum_of_fills_snaps_to_the_grid_size_it_is_off_by() {
        // Nine 0.00001 lots summed in floating point: more than the five
        // decimals the venue takes.
        assert_eq!(BTC_FIVE_DECIMALS.on_grid(0.00009000000000000021), 0.00009);
        assert_eq!(BTC_FIVE_DECIMALS.on_grid(0.0001099999999999998), 0.00011);
        assert_eq!(BTC_FIVE_DECIMALS.on_grid(0.00008999999999999979), 0.00009);
        // A size really between two lots is rounded down, never up.
        assert_eq!(BTC_FIVE_DECIMALS.on_grid(0.000095), 0.00009);
    }

    #[test]
    fn a_size_under_one_unit_is_nothing_to_send() {
        // The residue a flat position can carry, below one KURU2 size unit.
        let kuru2_weth = OrderSizeRules {
            size_units: Some(1e10),
            min_notional: 10.0,
            min_quantity: 0.0,
        };
        assert_eq!(kuru2_weth.on_grid(0.00000000008290218858619802), 0.0);
        assert_eq!(BTC_FIVE_DECIMALS.on_grid(0.000004), 0.0);
        assert_eq!(BTC_FIVE_DECIMALS.on_grid(0.0), 0.0);
        assert_eq!(BTC_FIVE_DECIMALS.on_grid(-0.00009), 0.0);
    }

    #[test]
    fn a_size_on_the_grid_is_unchanged() {
        for quantity in [0.00001, 0.0011, 0.25, 3.0, 800.0] {
            assert_eq!(BTC_FIVE_DECIMALS.on_grid(quantity), quantity, "{quantity}");
            assert!(BTC_FIVE_DECIMALS.is_on_grid(quantity), "{quantity}");
        }
        // 800 MON at KURU2's 1e10 units is 8e12 units, where one ulp is a
        // thousandth of a unit: still exact.
        let kuru2_mon = OrderSizeRules {
            size_units: Some(1e10),
            min_notional: 10.0,
            min_quantity: 0.0,
        };
        assert_eq!(kuru2_mon.on_grid(800.0), 800.0);
        assert!(kuru2_mon.is_on_grid(800.0));
        assert!(KURU2_CBBTC.is_on_grid(0.0002));
    }

    #[test]
    fn an_order_worth_less_than_the_minimum_fails_it() {
        // A cbBTC position worth about 0.07 USDC, under KURU2's 10 USDC
        // minimum.
        assert!(!KURU2_CBBTC.meets_minimum(0.00000117, 61_256.0));
        assert!(KURU2_CBBTC.meets_minimum(0.0002, 61_256.0));
        assert!(BTC_FIVE_DECIMALS.meets_minimum(0.00001, 60_000.0));
    }

    #[test]
    fn an_order_under_the_minimum_quantity_fails_it() {
        let rules = OrderSizeRules {
            size_units: Some(1e8),
            min_notional: 0.0,
            min_quantity: 0.0001,
        };
        assert!(!rules.meets_minimum(0.00009, 60_000.0));
        assert!(rules.meets_minimum(0.0001, 60_000.0));
    }

    #[test]
    fn a_configured_size_off_the_grid_is_refused() {
        assert!(!BTC_FIVE_DECIMALS.is_on_grid(0.000015));
        assert!(!BTC_FIVE_DECIMALS.is_on_grid(0.000001));
        assert!(OrderSizeRules::default().is_on_grid(0.000015));
    }

    #[test]
    fn no_rules_leave_every_size_alone() {
        let none = OrderSizeRules::default();
        assert_eq!(none.on_grid(0.00009000000000000021), 0.00009000000000000021);
        assert!(none.meets_minimum(1e-12, 1.0));
    }
}
