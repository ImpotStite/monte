//! Per-strategy PnL and markout history for the run each strategy is on, so
//! the page can chart it. Kept here rather than in the bot, which publishes
//! only its latest status: the viewer samples those statuses as they arrive.
//! A run that started before this viewer did has history only from when the
//! viewer first saw it.
//!
//! A run of any length fits in `HISTORY_CAPACITY` points: once it would pass
//! that, every other point is dropped and the interval doubles, so a long run
//! is charted whole at a coarser grain rather than losing its start.

use crate::state::{ViewerStrategy, ViewerStrategyMarkout};
use serde::Serialize;
use std::collections::BTreeMap;

/// One point per this much of the bot's status time, while a run is short
/// enough; it doubles each time the run outgrows `HISTORY_CAPACITY`.
pub(crate) const HISTORY_SAMPLE_INTERVAL_NS: u64 = 5_000_000_000;

/// The most points kept per strategy: enough to chart, and a small enough
/// response (about 150 bytes a point) to fetch on every open. Even, so the
/// halving that one more point triggers keeps both the first and the newest.
pub(crate) const HISTORY_CAPACITY: usize = 5_000;

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct StrategyHistoryPoint {
    /// The bot's status timestamp.
    pub(crate) timestamp_ns: u64,
    pub(crate) pnl: Option<f64>,
    pub(crate) drawdown: Option<f64>,
    /// One per `horizons_seconds`, in its order, net of fees (see
    /// `ViewerStrategyMarkout::net_quote`); `None` where the status carried no
    /// markout for that horizon.
    pub(crate) markouts: Vec<Option<f64>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub(crate) struct StrategyHistory {
    pub(crate) strategy_id: String,
    /// The run these points belong to; empty when there are none.
    pub(crate) session_id: String,
    /// The run's current interval, which grows as the run does.
    pub(crate) sample_interval_ms: u64,
    /// The most points kept, so the page appending live statuses coarsens
    /// at the same point the server does.
    pub(crate) capacity: usize,
    pub(crate) horizons_seconds: Vec<u64>,
    pub(crate) points: Vec<StrategyHistoryPoint>,
}

#[derive(Default)]
pub(crate) struct StrategyHistories {
    by_strategy: BTreeMap<String, RunHistory>,
}

struct RunHistory {
    session_id: String,
    horizons_seconds: Vec<u64>,
    sample_interval_ns: u64,
    points: Vec<StrategyHistoryPoint>,
}

impl StrategyHistories {
    /// Sample a status the viewer applied. A new session starts the history
    /// over, since the chart is of one run.
    pub(crate) fn record(&mut self, strategy: &ViewerStrategy) {
        let run = self
            .by_strategy
            .entry(strategy.strategy_id.clone())
            .or_insert_with(|| RunHistory::new(strategy));
        if run.session_id != strategy.session_id {
            *run = RunHistory::new(strategy);
        }
        if run.points.last().is_some_and(|last| {
            strategy.timestamp_ns < last.timestamp_ns.saturating_add(run.sample_interval_ns)
        }) {
            return;
        }
        let point = StrategyHistoryPoint {
            timestamp_ns: strategy.timestamp_ns,
            pnl: strategy.pnl,
            drawdown: strategy.drawdown,
            markouts: run
                .horizons_seconds
                .iter()
                .map(|seconds| {
                    strategy
                        .markouts
                        .iter()
                        .find(|markout| markout.horizon_seconds == *seconds)
                        .map(ViewerStrategyMarkout::net_quote)
                })
                .collect(),
        };
        run.points.push(point);
        if run.points.len() > HISTORY_CAPACITY {
            run.coarsen();
        }
    }

    pub(crate) fn history(&self, strategy_id: &str) -> StrategyHistory {
        let mut history = StrategyHistory {
            strategy_id: strategy_id.to_owned(),
            sample_interval_ms: HISTORY_SAMPLE_INTERVAL_NS / 1_000_000,
            capacity: HISTORY_CAPACITY,
            ..StrategyHistory::default()
        };
        if let Some(run) = self.by_strategy.get(strategy_id) {
            history.session_id = run.session_id.clone();
            history.sample_interval_ms = run.sample_interval_ns / 1_000_000;
            history.horizons_seconds = run.horizons_seconds.clone();
            history.points = run.points.clone();
        }
        history
    }
}

impl RunHistory {
    /// A run's horizons are fixed by the bot build, so its first status
    /// names them.
    fn new(strategy: &ViewerStrategy) -> Self {
        Self {
            session_id: strategy.session_id.clone(),
            horizons_seconds: strategy
                .markouts
                .iter()
                .map(|markout| markout.horizon_seconds)
                .collect(),
            sample_interval_ns: HISTORY_SAMPLE_INTERVAL_NS,
            points: Vec::new(),
        }
    }

    /// Keep every other point, from the first, and double the interval. The
    /// points are cumulative totals, so the kept ones stay exact; what goes
    /// is detail between them, such as a PnL dip shorter than the new
    /// interval.
    fn coarsen(&mut self) {
        let mut index = 0;
        self.points.retain(|_| {
            index += 1;
            index % 2 == 1
        });
        self.sample_interval_ns = self.sample_interval_ns.saturating_mul(2);
    }
}
