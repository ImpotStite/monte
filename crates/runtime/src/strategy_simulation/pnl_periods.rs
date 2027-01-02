//! How much a case's PnL changed in each period of the run, such as each hour,
//! and how large its total is next to how much those changes vary.
use super::summary::pnl_at_last_marks;
use anyhow::{Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_strategy::{StrategyEngine, StrategyMetrics};
use serde::Serialize;
use std::collections::BTreeMap;

/// The most periods a run may have.
const MAX_PERIODS: u64 = 100_000;

/// The fewest periods that `t_stat` is reported for. With fewer, the standard
/// deviation is itself too uncertain to divide by.
const MIN_T_STAT_PERIODS: usize = 20;

/// Follows one case's PnL to the end of each period.
#[derive(Clone, Debug)]
pub(crate) struct PnlPeriods {
    period_ns: Timestamp,
    /// Where the current period ends.
    next_ns: Timestamp,
    end_ns: Timestamp,
    /// The PnL at the end of the last finished period, and the latest one.
    closed_pnl: f64,
    latest_pnl: f64,
    changes: Vec<f64>,
}

impl PnlPeriods {
    pub(crate) fn new(period_s: u64, start_ns: Timestamp, end_ns: Timestamp) -> Result<Self> {
        let run_ns = end_ns.saturating_sub(start_ns);
        let period_ns = period_s.saturating_mul(1_000_000_000);
        ensure!(period_s > 0, "pnl_period_s must be positive");
        ensure!(
            run_ns / period_ns >= 2,
            "pnl_period_s is {period_s}, but the run must have at least two whole periods"
        );
        ensure!(
            run_ns / period_ns <= MAX_PERIODS,
            "pnl_period_s of {period_s} would give over {MAX_PERIODS} periods"
        );
        Ok(Self {
            period_ns,
            next_ns: start_ns + period_ns,
            end_ns,
            closed_pnl: 0.0,
            latest_pnl: 0.0,
            changes: Vec::new(),
        })
    }

    /// Order events carry their own metrics because a poll can apply several
    /// fills before recording them. For strategy cycles and events without
    /// metrics, value the current position at the latest valid marks.
    pub(crate) fn record_cycle(
        &mut self,
        at: Timestamp,
        event_metrics: Option<StrategyMetrics>,
        engine: &StrategyEngine,
        last_marks: Option<&BTreeMap<InstrumentId, f64>>,
        last_metrics: Option<StrategyMetrics>,
    ) {
        let pnl = event_metrics
            .map(|metrics| metrics.pnl)
            .or_else(|| pnl_at_last_marks(engine, last_marks, last_metrics));
        if let Some(pnl) = pnl {
            self.record(at, pnl);
        }
    }

    /// The PnL is `pnl` from `at` on. A period without a record, as when
    /// nothing changed it, ends with the PnL it began with.
    fn record(&mut self, at: Timestamp, pnl: f64) {
        if !pnl.is_finite() {
            return;
        }
        // `finish` closes a period that ends with the run.
        self.close_through(at.min(self.end_ns - 1));
        self.latest_pnl = pnl;
    }

    fn close_through(&mut self, at: Timestamp) {
        while self.next_ns <= at {
            self.changes.push(self.latest_pnl - self.closed_pnl);
            self.closed_pnl = self.latest_pnl;
            self.next_ns += self.period_ns;
        }
    }

    /// What the summary reports. `ending_pnl` is the run's PnL at its end,
    /// where the last period also ends if the run is a whole number of them.
    pub(crate) fn finish(mut self, ending_pnl: f64) -> PnlPeriodsSummary {
        self.close_through(self.end_ns - 1);
        self.latest_pnl = ending_pnl;
        self.close_through(self.end_ns);
        PnlPeriodsSummary::new(self.period_ns / 1_000_000_000, self.changes)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct PnlPeriodsSummary {
    pub(crate) period_s: u64,
    /// The standard deviation of one period's change.
    pub(crate) std: f64,
    /// The same for the sum of all of them, if they are independent.
    pub(crate) total_std: f64,
    /// The sum of the changes over `total_std`. `None` if they never vary, or
    /// for fewer than `MIN_T_STAT_PERIODS` of them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) t_stat: Option<f64>,
    /// The PnL change in each whole period, in order.
    pub(crate) changes: Vec<f64>,
}

impl PnlPeriodsSummary {
    fn new(period_s: u64, changes: Vec<f64>) -> Self {
        let count = changes.len() as f64;
        let total: f64 = changes.iter().sum();
        let mean = total / count;
        let squares: f64 = changes.iter().map(|change| (change - mean).powi(2)).sum();
        let std = (squares / (count - 1.0)).sqrt();
        let total_std = std * count.sqrt();
        Self {
            period_s,
            std,
            total_std,
            t_stat: (total_std > 0.0 && changes.len() >= MIN_T_STAT_PERIODS)
                .then(|| total / total_std),
            changes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Timestamp = 1_000_000_000;

    #[test]
    fn each_period_ends_with_the_pnl_before_its_end() {
        // Four whole periods from 100 s, and half of one more.
        let mut periods = PnlPeriods::new(10, 100 * S, 145 * S).unwrap();
        periods.record(103 * S, 2.0);
        periods.record(109 * S, 5.0);
        // At the boundary, so in the second period.
        periods.record(110 * S, 6.0);
        periods.record(112 * S, f64::NAN);
        // The third period has no record.
        periods.record(131 * S, 1.0);
        periods.record(139 * S, 4.0);
        periods.record(141 * S, 100.0);
        assert_eq!(periods.finish(200.0).changes, [5.0, 1.0, 0.0, -2.0]);
    }

    #[test]
    fn the_last_whole_period_ends_with_the_run() {
        let mut periods = PnlPeriods::new(10, 0, 30 * S).unwrap();
        periods.record(5 * S, 1.0);
        periods.record(30 * S, 2.0);
        assert_eq!(periods.finish(4.0).changes, [1.0, 0.0, 3.0]);
        let quiet = PnlPeriods::new(10, 0, 300 * S).unwrap().finish(0.0);
        assert_eq!((quiet.total_std, quiet.t_stat), (0.0, None));
    }

    #[test]
    fn the_t_stat_is_the_total_over_its_standard_deviation() {
        let summary = PnlPeriodsSummary::new(60, [1.0, 3.0].repeat(10));
        let std = (20.0f64 / 19.0).sqrt();
        let total_std = std * 20.0f64.sqrt();
        assert!((summary.std - std).abs() < 1e-12);
        assert!((summary.total_std - total_std).abs() < 1e-12);
        assert!((summary.t_stat.unwrap() - 40.0 / total_std).abs() < 1e-12);
    }

    #[test]
    fn too_few_periods_have_no_t_stat() {
        let mut changes = [1.0, 3.0].repeat(10);
        changes.pop();
        let summary = PnlPeriodsSummary::new(60, changes);
        assert_eq!((summary.changes.len(), summary.t_stat), (19, None));
        assert!(summary.std > 0.0 && summary.total_std > 0.0);
    }

    #[test]
    fn a_run_needs_two_whole_periods() {
        for (period_s, message) in [(0, "positive"), (16, "two whole"), (1 << 60, "two whole")] {
            let error = PnlPeriods::new(period_s, 0, 30 * S)
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{error}");
        }
        assert!(PnlPeriods::new(15, 0, 30 * S).is_ok());
        assert!(PnlPeriods::new(1, 0, 200_000 * S).is_err());
    }
}
