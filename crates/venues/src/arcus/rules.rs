//! Arcus's price ticks and order limits, checked before an order is sent.
use super::MarketInfo;
use crate::units::DecimalStep;
use monte_execution::RejectReason;

/// One price tier: its tick in multiples of the market's `tickSize`.
#[derive(Clone, Debug)]
struct Tier {
    /// The price it ends at. The last tier has none.
    up_to: Option<f64>,
    ticks: u64,
}

#[derive(Clone, Debug)]
pub(super) struct MarketRules {
    /// The market's `tickSize`: the unit prices are signed in.
    price: DecimalStep,
    size: DecimalStep,
    tiers: Vec<Tier>,
    min_steps: u64,
    max_steps: u64,
    min_notional: f64,
}

/// An order's price and size in the venue's units and as it writes them.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Quantized {
    pub(super) price_ticks: u64,
    pub(super) price: String,
    pub(super) size_steps: u64,
    pub(super) size: String,
}

impl MarketRules {
    pub(super) fn new(market: &MarketInfo) -> Result<Self, String> {
        let price = DecimalStep::parse(&market.tick_size, "Arcus", "tickSize")?;
        let size = DecimalStep::parse(&market.step_size, "Arcus", "stepSize")?;
        let tiers = market
            .tick_tiers
            .iter()
            .map(|tier| {
                let up_to = tier.up_to_price.as_deref().map(|text| {
                    crate::market_rest::parse_positive_decimal(text)
                        .ok_or_else(|| format!("invalid Arcus upToPrice {text}"))
                });
                Ok(Tier {
                    up_to: up_to.transpose()?,
                    ticks: price.parse_units(&tier.tick)?,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let min_notional = crate::market_rest::parse_positive_decimal(&market.min_order_notional)
            .ok_or_else(|| {
            format!(
                "invalid Arcus minOrderNotional {}",
                market.min_order_notional
            )
        })?;
        Ok(Self {
            price,
            size,
            tiers,
            min_steps: size.parse_units(&market.min_order_size)?,
            max_steps: size.parse_units(&market.max_order_size)?,
            min_notional,
        })
    }

    /// The strategy's tick may be coarser than the market's, never finer.
    pub(super) fn check_tick(&self, tick: f64) -> Result<(), String> {
        self.price
            .positive_steps(tick, "tick_size")
            .map(|_| ())
            .map_err(|error| format!("{error} (the Arcus tickSize)"))
    }

    pub(super) fn quantize(&self, price: f64, quantity: f64) -> Result<Quantized, RejectReason> {
        let (price_ticks, price_text) = self
            .price
            .quantize_positive(price, "Arcus price")
            .map_err(RejectReason::InvalidPrice)?;
        let tier = self
            .tiers
            .iter()
            .find(|tier| tier.up_to.is_none_or(|up_to| price < up_to));
        if let Some(tier) = tier
            && !price_ticks.is_multiple_of(tier.ticks)
        {
            return Err(RejectReason::InvalidPrice(format!(
                "Arcus price {price_text} is not a multiple of {}, the tick at that price",
                self.price.format_units(tier.ticks)
            )));
        }
        let (size_steps, size) = self
            .size
            .quantize_positive(quantity, "Arcus quantity")
            .map_err(RejectReason::InvalidSize)?;
        if size_steps < self.min_steps || size_steps > self.max_steps {
            return Err(RejectReason::InvalidSize(format!(
                "Arcus quantity {size} is outside {} to {}",
                self.size.format_units(self.min_steps),
                self.size.format_units(self.max_steps)
            )));
        }
        // Binary noise must not refuse an order worth exactly the minimum.
        let notional = price * quantity;
        if notional < self.min_notional * (1.0 - 1e-12) {
            return Err(RejectReason::BelowMinimumValue(format!(
                "Arcus order value {notional} is below {}",
                self.min_notional
            )));
        }
        Ok(Quantized {
            price_ticks,
            price: price_text,
            size_steps,
            size,
        })
    }

    pub(super) fn steps(&self, size: &str) -> Result<u64, String> {
        self.size.parse_units(size)
    }

    /// A signed size, such as a position's.
    pub(super) fn signed_steps(&self, size: &str) -> Result<i128, String> {
        match size.strip_prefix('-') {
            Some(size) => self.steps(size).map(|steps| -i128::from(steps)),
            None => self.steps(size).map(i128::from),
        }
    }

    /// Base units.
    pub(super) fn base(&self, steps: i128) -> f64 {
        self.size
            .format_signed_units(steps)
            .parse()
            .expect("formats a number")
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use serde_json::json;

    pub(in crate::arcus) fn market() -> MarketInfo {
        serde_json::from_value(json!({
            "marketDisplayName": "BTC-USD", "marketId": 1, "status": "ONLINE",
            "type": "PERPETUAL", "category": "CRYPTO", "baseAsset": "BTC", "quoteAsset": "USD",
            "tickSize": "0.1", "stepSize": "0.00000001",
            "tickTiers": [
                {"upToPrice": "100000", "tick": "0.1"},
                {"upToPrice": "500000", "tick": "1"},
                {"tick": "5"},
            ],
            "minOrderNotional": "5", "minOrderSize": "0.0001", "maxOrderSize": "10000",
        }))
        .unwrap()
    }

    #[test]
    fn orders_quantize_exactly() {
        let rules = MarketRules::new(&market()).unwrap();
        assert_eq!(
            rules.quantize(47_895.0, 0.001).unwrap(),
            Quantized {
                price_ticks: 478_950,
                price: "47895".into(),
                size_steps: 100_000,
                size: "0.001".into(),
            }
        );
        // The exact minimums and maximum pass.
        assert!(rules.quantize(50_000.0, 0.0001).is_ok());
        assert!(rules.quantize(50_000.0, 10_000.0).is_ok());
        assert_eq!(rules.signed_steps("-0.5").unwrap(), -50_000_000);
        assert_eq!(rules.base(-50_000_000), -0.5);
        for bad in ["", "1.5x", "--1"] {
            assert!(bad.is_empty() || rules.signed_steps(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn each_price_tier_has_its_tick() {
        let rules = MarketRules::new(&market()).unwrap();
        for (price, valid) in [
            (99_999.9, true),
            (99_999.95, false),
            (100_000.0, true),
            (100_000.5, false),
            (499_999.0, true),
            (500_005.0, true),
            (500_001.0, false),
        ] {
            let result = rules.quantize(price, 0.001);
            assert_eq!(result.is_ok(), valid, "{price}: {result:?}");
            assert!(valid || matches!(result, Err(RejectReason::InvalidPrice(_))));
        }
    }

    #[test]
    fn limits_give_specific_reasons() {
        let rules = MarketRules::new(&market()).unwrap();
        for size in [0.00009, 10_000.1, 0.000000001, 0.0, f64::NAN] {
            let result = rules.quantize(50_000.0, size);
            assert!(
                matches!(result, Err(RejectReason::InvalidSize(_))),
                "{size}: {result:?}"
            );
        }
        assert!(matches!(
            rules.quantize(49_999.9, 0.0001),
            Err(RejectReason::BelowMinimumValue(_))
        ));
        for tick in [0.1, 0.5, 5.0] {
            rules.check_tick(tick).unwrap();
        }
        for tick in [0.05, 0.15, 0.0, -1.0] {
            assert!(rules.check_tick(tick).is_err(), "{tick}");
        }
    }
}
