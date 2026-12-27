//! Thin public wrapper around [`LevelQueuePosition`] for calibrating
//! level-venue queue models against order-by-order books without duplicating
//! simulator logic.

use super::level_queue::LevelQueuePosition;
use crate::{
    LevelQueueModel, OrderBookExchangeSimulatorConfig, OrderBookExchangeSimulatorConfigError,
};

/// Public wrapper around [`LevelQueuePosition`] for a single resting order
/// evaluated under a configured [`LevelQueueModel`].
#[derive(Clone, Debug, PartialEq)]
pub struct LevelQueueEstimate {
    position: LevelQueuePosition,
    model: LevelQueueModel,
}

impl LevelQueueEstimate {
    /// Place an order at the back of a level currently showing `quantity`.
    pub fn joining(
        quantity: f64,
        model: LevelQueueModel,
    ) -> Result<Self, OrderBookExchangeSimulatorConfigError> {
        OrderBookExchangeSimulatorConfig::new(0, 0)
            .with_level_queue_model(model)
            .validate()?;
        Ok(Self {
            position: LevelQueuePosition::joining(Some(quantity.max(0.0))),
            model,
        })
    }

    /// Apply a trade at the order's price. Returns the trade volume that
    /// reached this order (past the estimated queue ahead).
    pub fn on_trade(&mut self, quantity: f64) -> f64 {
        self.position.on_trade(quantity, None)
    }

    /// Apply an aggregate L2 level update showing `quantity` at the order's
    /// price.
    pub fn on_level(&mut self, quantity: f64) {
        self.position.on_level(quantity, self.model, None);
    }

    /// Clear the queue when a trade prints through this price level.
    pub fn clear_through(&mut self) {
        self.position.clear_through(None, None);
    }

    /// Current estimated real quantity ahead of the order.
    pub fn ahead(&self) -> f64 {
        self.position.ahead().unwrap_or(0.0)
    }

    pub fn model(&self) -> LevelQueueModel {
        self.model
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn power(cancel_ahead_exponent: f64) -> LevelQueueModel {
        LevelQueueModel::Power {
            cancel_ahead_exponent,
        }
    }

    #[test]
    fn validates_the_model() {
        assert!(LevelQueueEstimate::joining(10.0, power(0.0)).is_err());
        assert!(LevelQueueEstimate::joining(10.0, power(f64::NAN)).is_err());
        assert!(LevelQueueEstimate::joining(10.0, power(3.0)).is_ok());
        assert!(LevelQueueEstimate::joining(10.0, LevelQueueModel::RiskAverse).is_ok());
    }

    #[test]
    fn estimate_tracks_trades_joins_and_cancels() {
        let mut power = LevelQueueEstimate::joining(50.0, power(2.0)).unwrap();
        let mut averse = LevelQueueEstimate::joining(50.0, LevelQueueModel::RiskAverse).unwrap();

        // 50 joins behind -> level 100.
        power.on_level(100.0);
        averse.on_level(100.0);
        assert_eq!(power.ahead(), 50.0);
        assert_eq!(averse.ahead(), 50.0);

        // Unmatched cancel of 40 -> level 60 (does not match the 50 join).
        power.on_level(60.0);
        averse.on_level(60.0);
        // Power(k=2): share = (50/100)^2 = 0.25 -> 10 canceled ahead -> 40 left.
        assert!((power.ahead() - 40.0).abs() < 1e-9);
        // RiskAverse: all 40 fits behind (50) -> 50 left ahead.
        assert!((averse.ahead() - 50.0).abs() < 1e-9);

        // Trade of 45 reaches Power (5.0 filled) but not RiskAverse (0.0 filled).
        assert!((power.on_trade(45.0) - 5.0).abs() < 1e-9);
        assert_eq!(averse.on_trade(45.0), 0.0);
        assert_eq!(power.ahead(), 0.0);
        assert!((averse.ahead() - 5.0).abs() < 1e-9);
    }
}
