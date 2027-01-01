//! When and why a simulated strategy could not send new orders: when it entered
//! `Stopped` or `ReducePosition` mode, and how long it was paused.

use monte_core::Timestamp;
use monte_strategy::{ModeChange, StrategyEngine, StrategyMode};
use serde::Serialize;
use std::collections::BTreeMap;

use super::summary::SimulationSummary;

/// When and why the strategy entered a mode.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct EnteredMode {
    pub(crate) at_ns: Timestamp,
    /// The stable name of the cause, such as `submit_rejects`.
    pub(crate) cause: &'static str,
    /// The details, such as which limit was reached.
    pub(crate) reason: String,
}

impl EnteredMode {
    fn new(at_ns: Timestamp, change: ModeChange) -> Self {
        Self {
            at_ns,
            cause: change.cause.code(),
            reason: change.reason,
        }
    }
}

/// What kept a strategy that had not stopped from sending new orders. Where
/// several apply at once, the first one here takes the time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PauseCause {
    OutsideTradingHours,
    /// A needed feed had no book yet, lost it, or was crossed or silent.
    FeedsInvalid,
    /// A `*Paused` mode: a PnL mark was invalid, or had not been valid again
    /// for the resume delay.
    PnlMarksInvalid,
}

impl PauseCause {
    fn of(engine: &StrategyEngine) -> Option<Self> {
        let mode = engine.strategy.state.mode;
        if mode == StrategyMode::Stopped {
            None
        } else if mode.is_outside_trading_hours() {
            Some(Self::OutsideTradingHours)
        } else if engine.held_by_feeds() {
            Some(Self::FeedsInvalid)
        } else if mode.is_paused() {
            Some(Self::PnlMarksInvalid)
        } else {
            None
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct PauseStats {
    pub(crate) count: usize,
    pub(crate) seconds: f64,
}

/// Follows one case through its cycles.
#[derive(Clone, Debug, Default)]
pub(crate) struct Interruptions {
    start_ns: Timestamp,
    end_ns: Timestamp,
    stopped: Option<EnteredMode>,
    reducing: Option<EnteredMode>,
    /// The pause the last cycle left the strategy in, and when it began.
    open: Option<(PauseCause, Timestamp)>,
    paused: BTreeMap<PauseCause, PauseStats>,
}

impl Interruptions {
    pub(crate) fn new(start_ns: Timestamp, end_ns: Timestamp) -> Self {
        Self {
            start_ns,
            end_ns,
            ..Self::default()
        }
    }

    /// Account for a cycle at `at`. Taking the mode changes only empties a log
    /// that nothing else reads in a simulation.
    pub(crate) fn record(&mut self, at: Timestamp, engine: &mut StrategyEngine) {
        if at < self.start_ns {
            return;
        }
        if !engine.strategy.state.mode_changes.is_empty() {
            for change in engine.strategy.state.take_mode_changes() {
                self.record_change(at, change);
            }
        }
        self.record_pause(at, PauseCause::of(engine));
    }

    fn record_change(&mut self, at: Timestamp, change: ModeChange) {
        if change.to == StrategyMode::Stopped {
            self.stopped = Some(EnteredMode::new(at, change));
            return;
        }
        // A fill the venue took back reopens what the strategy had closed.
        self.stopped = None;
        if reduces(change.to) && self.reducing.is_none() {
            self.reducing = Some(EnteredMode::new(at, change));
        }
    }

    fn record_pause(&mut self, at: Timestamp, cause: Option<PauseCause>) {
        if self.open.map(|(open, _)| open) == cause {
            return;
        }
        self.close(at);
        self.open = cause.map(|cause| (cause, at));
    }

    fn close(&mut self, at: Timestamp) {
        let Some((cause, since)) = self.open.take() else {
            return;
        };
        let paused_ns = at.min(self.end_ns).saturating_sub(since);
        if paused_ns > 0 {
            let stats = self.paused.entry(cause).or_default();
            stats.count += 1;
            stats.seconds += paused_ns as f64 / 1e9;
        }
    }

    /// Write what happened to `summary`, counting a pause still open up to the
    /// end of the run.
    pub(crate) fn finish(mut self, summary: &mut SimulationSummary) {
        self.close(self.end_ns);
        summary.stopped_mode = self.stopped;
        summary.reduce_position_mode = self.reducing;
        summary.paused = self.paused;
    }
}

fn reduces(mode: StrategyMode) -> bool {
    matches!(
        mode,
        StrategyMode::ReducePosition
            | StrategyMode::ReducePositionPaused
            | StrategyMode::ReducePositionOutsideTradingHours
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_strategy::ModeChangeCause;

    const S: Timestamp = 1_000_000_000;

    fn change(to: StrategyMode, cause: ModeChangeCause) -> ModeChange {
        ModeChange {
            from: StrategyMode::Normal,
            to,
            cause,
            reason: format!("because of {}", cause.code()),
        }
    }

    #[test]
    fn pauses_are_split_by_cause_and_end_with_the_run() {
        use PauseCause::{FeedsInvalid, PnlMarksInvalid};
        let mut log = Interruptions::new(10 * S, 100 * S);
        log.record_pause(12 * S, None);
        log.record_pause(20 * S, Some(FeedsInvalid));
        log.record_pause(22 * S, Some(FeedsInvalid));
        // The book is back, but the resume delay still runs.
        log.record_pause(25 * S, Some(PnlMarksInvalid));
        log.record_pause(35 * S, None);
        // Lost and back within one timestamp takes no time.
        log.record_pause(40 * S, Some(FeedsInvalid));
        log.record_pause(40 * S, None);
        log.record_pause(90 * S, Some(FeedsInvalid));
        log.close(120 * S);
        let stats = |count, seconds| PauseStats { count, seconds };
        assert_eq!(
            log.paused,
            BTreeMap::from([
                (FeedsInvalid, stats(2, 15.0)),
                (PnlMarksInvalid, stats(1, 10.0)),
            ])
        );
    }

    #[test]
    fn the_stop_and_the_first_reduce_are_kept_with_their_causes() {
        let mut log = Interruptions::new(0, 100 * S);
        log.record_change(
            S,
            change(
                StrategyMode::ReducePositionPaused,
                ModeChangeCause::DrawdownReduce,
            ),
        );
        log.record_change(
            2 * S,
            change(StrategyMode::ReducePosition, ModeChangeCause::PnlMarksValid),
        );
        log.record_change(3 * S, change(StrategyMode::Stopped, ModeChangeCause::Flat));
        let entered = |mode: &Option<EnteredMode>| {
            (mode.as_ref()).map(|mode| (mode.at_ns, mode.cause, mode.reason.clone()))
        };
        let reduced = Some((
            S,
            "drawdown_reduce",
            "because of drawdown_reduce".to_owned(),
        ));
        assert_eq!(entered(&log.reducing), reduced);
        assert_eq!(
            entered(&log.stopped),
            Some((3 * S, "flat", "because of flat".to_owned()))
        );
        // A reversed fill takes the strategy out of `Stopped`.
        log.record_change(
            4 * S,
            change(StrategyMode::ReducePosition, ModeChangeCause::FillReversed),
        );
        assert_eq!(log.stopped, None);
        assert_eq!(entered(&log.reducing), reduced);
    }
}
