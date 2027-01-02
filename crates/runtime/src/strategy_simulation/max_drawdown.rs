//! The largest drawdown a case's summary reports.
use super::last_marks::LastMarks;
use super::summary::pnl_at_last_marks;
use monte_strategy::{StrategyEngine, StrategyMetrics};

/// Follows the engine's drawdown, and while a PnL mark is invalid, when the
/// engine has none, the drawdown of PnL at the latest valid marks. Only
/// reported: the strategy's drawdown limits never see it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct MaxDrawdown {
    max: Option<f64>,
    /// Peak PnL including times a mark was invalid, which the engine's
    /// high-water mark misses. `None` once the engine's is as high.
    peak: Option<f64>,
}

impl MaxDrawdown {
    /// `None` if the strategy never had valid metrics.
    pub(super) fn get(self) -> Option<f64> {
        self.max
    }

    pub(super) fn record_metrics(&mut self, metrics: StrategyMetrics) {
        self.record(metrics.drawdown);
        if let Some(peak) = self.peak {
            self.record(peak - metrics.pnl);
            if metrics.high_water_mark >= peak {
                self.peak = None;
            }
        }
    }

    /// Call once an event has updated `marks`. Does nothing if every mark is
    /// valid, unless the engine had `no_metrics` for the event.
    pub(super) fn record_marks(
        &mut self,
        no_metrics: bool,
        engine: &StrategyEngine,
        marks: &LastMarks,
        last_metrics: Option<StrategyMetrics>,
    ) {
        let state = &engine.strategy.state;
        // There is no PnL until the strategy first values its positions.
        if !(no_metrics || marks.any_invalid()) || !state.launch_fair_value_initialized {
            return;
        }
        if let Some(pnl) = pnl_at_last_marks(engine, marks.get(), last_metrics) {
            self.record_pnl(pnl, state.high_water_mark);
        }
    }

    fn record_pnl(&mut self, pnl: f64, high_water_mark: f64) {
        if !pnl.is_finite() {
            return;
        }
        let peak = self.peak.unwrap_or(high_water_mark);
        let peak = peak.max(high_water_mark).max(pnl);
        self.peak = Some(peak);
        self.record(peak - pnl);
    }

    fn record(&mut self, drawdown: f64) {
        if drawdown.is_finite() {
            self.max = Some(self.max.map_or(drawdown, |max| max.max(drawdown)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_strategy::StrategyMode;

    fn valid(pnl: f64, high_water_mark: f64) -> StrategyMetrics {
        StrategyMetrics {
            fair_value: 1.0,
            pnl,
            high_water_mark,
            drawdown: high_water_mark - pnl,
            mode: StrategyMode::Normal,
        }
    }

    #[test]
    fn a_peak_at_an_invalid_mark_counts_after_the_mark_recovers() {
        let mut drawdown = MaxDrawdown::default();
        drawdown.record_metrics(valid(2.0, 2.0));
        drawdown.record_pnl(10.0, 2.0);
        drawdown.record_pnl(7.0, 2.0);
        assert_eq!(drawdown.get(), Some(3.0));
        // The engine's high-water mark is still below the peak of 10.
        drawdown.record_metrics(valid(6.0, 6.0));
        assert_eq!(drawdown.get(), Some(4.0));
        // The peak also lasts through a second invalid period.
        drawdown.record_pnl(5.0, 6.0);
        drawdown.record_metrics(valid(1.0, 6.0));
        assert_eq!(drawdown.get(), Some(9.0));
        // From here the engine's own high-water mark is the peak.
        drawdown.record_metrics(valid(12.0, 12.0));
        assert_eq!(drawdown.peak, None);
        drawdown.record_metrics(valid(0.0, 12.0));
        assert_eq!(drawdown.get(), Some(12.0));
    }

    #[test]
    fn a_fall_at_an_invalid_mark_starts_from_the_engines_peak() {
        let mut drawdown = MaxDrawdown::default();
        drawdown.record_metrics(valid(5.0, 5.0));
        drawdown.record_pnl(f64::NAN, 5.0);
        drawdown.record_pnl(1.0, 5.0);
        assert_eq!(drawdown.get(), Some(4.0));
    }
}
