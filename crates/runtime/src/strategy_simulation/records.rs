use monte_core::Timestamp;
use monte_post_trade::PostTradeResponseRecord;
use monte_strategy::{StrategyMetrics, StrategyMode, StrategyRuntime};

pub(crate) fn record_latest_metrics_and_state(
    timestamp: Timestamp,
    metrics: Option<StrategyMetrics>,
    strategy: &StrategyRuntime,
    last_metrics: &mut Option<StrategyMetrics>,
    max_drawdown: &mut Option<f64>,
    state_records: &mut Vec<SimulationStateRecord>,
) {
    let mode_changed = state_records
        .last()
        .is_some_and(|record| record.mode != strategy.effective_mode());
    let initial_mode_ready = state_records.is_empty()
        && (metrics.is_some() || strategy.effective_mode() != StrategyMode::Normal);
    if initial_mode_ready || mode_changed {
        state_records.push(SimulationStateRecord::new(timestamp, strategy, metrics));
    }
    if let Some(metrics) = metrics {
        *last_metrics = Some(metrics);
        if metrics.drawdown.is_finite() {
            *max_drawdown = Some(
                max_drawdown.map_or(metrics.drawdown, |previous| previous.max(metrics.drawdown)),
            );
        }
    }
}

pub(crate) type SimulationResponseRecord = PostTradeResponseRecord;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SimulationStateRecord {
    pub(crate) timestamp: Timestamp,
    pub(crate) mode: StrategyMode,
    pub(crate) pnl: Option<f64>,
    pub(crate) high_water_mark: f64,
    pub(crate) drawdown: Option<f64>,
    pub(crate) fair_value: Option<f64>,
    pub(crate) fair_value_is_valid: bool,
}

impl SimulationStateRecord {
    fn new(
        timestamp: Timestamp,
        strategy: &StrategyRuntime,
        metrics: Option<StrategyMetrics>,
    ) -> Self {
        Self {
            timestamp,
            mode: strategy.effective_mode(),
            pnl: metrics.map(|metrics| metrics.pnl),
            high_water_mark: metrics.map_or(strategy.state.high_water_mark, |metrics| {
                metrics.high_water_mark
            }),
            drawdown: metrics.map(|metrics| metrics.drawdown),
            fair_value: metrics.map(|metrics| metrics.fair_value),
            fair_value_is_valid: metrics.is_some(),
        }
    }
}
