use monte_actors::StrategyMode;
use monte_config::{TradingHours, TradingHoursStatus};
use monte_core::{Side, Timestamp};
use std::collections::VecDeque;

pub const DEFAULT_PNL_VALUATION_RESUME_DELAY_SECONDS: f64 = 10.0;
const NS_PER_SECOND: f64 = 1_000_000_000.0;
/// Mode changes kept until a caller takes them. A run nobody reads them from,
/// such as a simulation, keeps only the latest.
const MAX_PENDING_MODE_CHANGES: usize = 64;

/// Why the strategy's mode changed, for readers that act on it. The text next
/// to it says more, such as which limit was reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModeChangeCause {
    Startup,
    ControlCommand,
    Shutdown,
    Reset,
    PnlMarksInvalid,
    PnlMarksValid,
    DrawdownReduce,
    DrawdownShutdown,
    TradingHours,
    Flat,
    FillReversed,
    SubmitRejects,
    RateLimited,
}

impl ModeChangeCause {
    /// A stable name for logs. Do not rename one: readers match on it.
    pub fn code(self) -> &'static str {
        match self {
            Self::Startup => "startup",
            Self::ControlCommand => "control_command",
            Self::Shutdown => "shutdown",
            Self::Reset => "reset",
            Self::PnlMarksInvalid => "pnl_marks_invalid",
            Self::PnlMarksValid => "pnl_marks_valid",
            Self::DrawdownReduce => "drawdown_reduce",
            Self::DrawdownShutdown => "drawdown_shutdown",
            Self::TradingHours => "trading_hours",
            Self::Flat => "flat",
            Self::FillReversed => "fill_reversed",
            Self::SubmitRejects => "submit_rejects",
            Self::RateLimited => "rate_limited",
        }
    }
}

/// The strategy's mode changed, and why.
#[derive(Clone, Debug, PartialEq)]
pub struct ModeChange {
    pub from: StrategyMode,
    pub to: StrategyMode,
    pub cause: ModeChangeCause,
    pub reason: String,
}

impl ModeChange {
    pub fn message(&self) -> String {
        format!(
            "strategy mode {:?} -> {:?}: {}",
            self.from, self.to, self.reason
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DrawdownParams {
    pub drawdown_reduce: f64,
    pub drawdown_shutdown: f64,
    pub pnl_mark_resume_delay_ns: Timestamp,
}

impl DrawdownParams {
    pub fn new(drawdown_reduce: f64, drawdown_shutdown: f64) -> Self {
        Self {
            drawdown_reduce,
            drawdown_shutdown,
            pnl_mark_resume_delay_ns: 0,
        }
    }

    pub fn with_pnl_mark_resume_delay_seconds(mut self, seconds: f64) -> Self {
        self.pnl_mark_resume_delay_ns = seconds_to_timestamp_ns(seconds);
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StrategyMetrics {
    pub fair_value: f64,
    pub pnl: f64,
    pub high_water_mark: f64,
    pub drawdown: f64,
    pub mode: StrategyMode,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StrategyState {
    /// Quote from fills: sells add, buys and fees subtract.
    pub quote_pnl: f64,
    /// Funding settled on perpetual positions, in quote: positive when
    /// received, negative when paid. Kept apart from `quote_pnl` so fill
    /// quote still reconciles with the fills; PnL counts both.
    pub funding_quote: f64,
    /// Interest settled on Pendle yield tokens (`YT`), in quote: positive when
    /// received, negative when paid. PnL counts it, as it does funding.
    pub yield_quote: f64,
    pub starting_position_fair_value: f64,
    pub starting_position_value: f64,
    pub launch_fair_value_initialized: bool,
    pub high_water_mark: f64,
    pub mode: StrategyMode,
    /// In `Stopped` only because `ReducePosition` ran out of position to
    /// reduce. Any later request for a mode, even `Stopped`, clears it.
    stopped_when_flat: bool,
    pub drawdown_params: DrawdownParams,
    pub max_short_position: Option<f64>,
    pub pnl_marks_valid_since: Option<Timestamp>,
    /// Mode changes not yet taken; see [`StrategyState::take_mode_changes`].
    pub mode_changes: VecDeque<ModeChange>,
    pub trading_hours: Option<TradingHoursClock>,
}

/// A strategy's trading hours and whether they were open at the last cycle.
/// The status is looked up again only once a cycle reaches its next change.
#[derive(Clone, Debug, PartialEq)]
pub struct TradingHoursClock {
    hours: TradingHours,
    /// The status and the time it was looked up at, once a cycle has run.
    status: Option<(Timestamp, TradingHoursStatus)>,
}

impl TradingHoursClock {
    pub fn new(hours: TradingHours) -> Self {
        Self {
            hours,
            status: None,
        }
    }

    fn open_at(&mut self, timestamp: Timestamp) -> bool {
        match self.status {
            Some((looked_up_at, status))
                if looked_up_at <= timestamp && timestamp < status.next_change_ns =>
            {
                status.open
            }
            _ => {
                let status = self.hours.status_at(timestamp);
                self.status = Some((timestamp, status));
                status.open
            }
        }
    }

    /// The next window boundary after the last cycle, or `None` before one.
    pub fn next_change_ns(&self) -> Option<Timestamp> {
        self.status.map(|(_, status)| status.next_change_ns)
    }
}

impl StrategyState {
    #[cfg(test)]
    pub fn new(
        initial_fair_value: f64,
        starting_position_value: f64,
        drawdown_params: DrawdownParams,
    ) -> Self {
        Self {
            quote_pnl: 0.0,
            funding_quote: 0.0,
            yield_quote: 0.0,
            starting_position_fair_value: initial_fair_value,
            starting_position_value,
            launch_fair_value_initialized: true,
            high_water_mark: 0.0,
            mode: StrategyMode::Normal,
            stopped_when_flat: false,
            drawdown_params,
            max_short_position: None,
            pnl_marks_valid_since: None,
            mode_changes: VecDeque::new(),
            trading_hours: None,
        }
    }

    pub fn waiting_for_initial_fair_value(drawdown_params: DrawdownParams) -> Self {
        Self {
            quote_pnl: 0.0,
            funding_quote: 0.0,
            yield_quote: 0.0,
            starting_position_fair_value: 0.0,
            starting_position_value: 0.0,
            launch_fair_value_initialized: false,
            high_water_mark: 0.0,
            mode: StrategyMode::Normal,
            stopped_when_flat: false,
            drawdown_params,
            max_short_position: None,
            pnl_marks_valid_since: None,
            mode_changes: VecDeque::new(),
            trading_hours: None,
        }
    }

    pub fn with_trading_hours(mut self, trading_hours: TradingHours) -> Self {
        self.trading_hours = Some(TradingHoursClock::new(trading_hours));
        self
    }

    pub fn with_max_short_position(mut self, max_short_position: f64) -> Self {
        self.max_short_position = Some(max_short_position);
        self
    }

    pub fn pnl_from_position_value(&self, position_value: f64) -> f64 {
        if !self.launch_fair_value_initialized {
            return 0.0;
        }
        self.quote_pnl + self.funding_quote + self.yield_quote + position_value
            - self.starting_position_value
    }

    pub fn mark_to_position_value_at(
        &mut self,
        representative_fair_value: f64,
        position_value: f64,
        starting_position_value: f64,
        timestamp: Timestamp,
    ) -> Option<StrategyMetrics> {
        let candidate_starting_value = if self.launch_fair_value_initialized {
            self.starting_position_value
        } else {
            starting_position_value
        };
        let pnl = self.quote_pnl + self.funding_quote + self.yield_quote + position_value
            - candidate_starting_value;
        if !representative_fair_value.is_finite()
            || !position_value.is_finite()
            || !starting_position_value.is_finite()
            || !pnl.is_finite()
        {
            self.mark_invalid_pnl_marks();
            return None;
        }
        if self.pnl_mark_signal_resume_delay_elapsed(timestamp) {
            self.resume_after_valid_fair_value();
        }
        if !self.launch_fair_value_initialized {
            self.starting_position_fair_value = representative_fair_value;
            self.starting_position_value = starting_position_value;
            self.launch_fair_value_initialized = true;
            self.high_water_mark = 0.0;
        }
        if pnl > self.high_water_mark {
            self.high_water_mark = pnl;
        }

        let drawdown = self.high_water_mark - pnl;
        if threshold_enabled(self.drawdown_params.drawdown_shutdown)
            && drawdown >= self.drawdown_params.drawdown_shutdown
        {
            let threshold = self.drawdown_params.drawdown_shutdown;
            self.set_mode_with(
                StrategyMode::Stopped,
                ModeChangeCause::DrawdownShutdown,
                || format!("drawdown {drawdown:.4} reached drawdown_shutdown {threshold}"),
            );
        } else if self.mode != StrategyMode::Stopped
            && threshold_enabled(self.drawdown_params.drawdown_reduce)
            && drawdown >= self.drawdown_params.drawdown_reduce
        {
            self.enter_reduce_position(drawdown);
        }

        Some(StrategyMetrics {
            fair_value: representative_fair_value,
            pnl,
            high_water_mark: self.high_water_mark,
            drawdown,
            mode: self.mode,
        })
    }

    /// Move `Normal` and `ReducePosition`, paused or not, to their
    /// outside-trading-hours mode when `timestamp` is outside the trading
    /// hours, and back when it is inside. Coming back, a strategy whose PnL
    /// marks have not been valid for the resume delay comes back paused.
    /// Runs after the PnL marks, so they see the mode an operator set.
    pub fn apply_trading_hours(&mut self, timestamp: Timestamp) {
        let marks_ready = self.pnl_marks_ready(timestamp);
        let Some(clock) = &mut self.trading_hours else {
            return;
        };
        let open = clock.open_at(timestamp);
        let mode = match (open, self.mode) {
            (false, StrategyMode::Normal | StrategyMode::NormalPaused) => {
                StrategyMode::NormalOutsideTradingHours
            }
            (false, StrategyMode::ReducePosition | StrategyMode::ReducePositionPaused) => {
                StrategyMode::ReducePositionOutsideTradingHours
            }
            (true, StrategyMode::NormalOutsideTradingHours) if marks_ready => StrategyMode::Normal,
            (true, StrategyMode::NormalOutsideTradingHours) => StrategyMode::NormalPaused,
            (true, StrategyMode::ReducePositionOutsideTradingHours) if marks_ready => {
                StrategyMode::ReducePosition
            }
            (true, StrategyMode::ReducePositionOutsideTradingHours) => {
                StrategyMode::ReducePositionPaused
            }
            _ => return,
        };
        self.set_mode_with(mode, ModeChangeCause::TradingHours, || {
            if open {
                "inside trading hours".to_owned()
            } else {
                "outside trading hours".to_owned()
            }
        });
    }

    /// The next trading hours boundary after the last cycle, when the
    /// strategy has trading hours and a cycle has run.
    pub fn trading_hours_deadline_ns(&self) -> Option<Timestamp> {
        self.trading_hours
            .as_ref()
            .and_then(TradingHoursClock::next_change_ns)
    }

    pub fn mark_invalid_pnl_marks(&mut self) {
        self.pause_for_invalid_fair_value();
        self.pnl_marks_valid_since = None;
    }

    pub fn apply_fill(&mut self, fill: Fill) {
        match fill.side {
            Side::Buy => {
                self.quote_pnl -= fill.price * fill.quantity + fill.fee_quote;
            }
            Side::Sell => {
                self.quote_pnl += fill.price * fill.quantity - fill.fee_quote;
            }
        }
    }

    /// Apply a funding payment settled on a perpetual position, in quote:
    /// positive when the strategy receives it, negative when it pays it. It
    /// counts in PnL, and so in the drawdown modes, from the next mark.
    pub fn apply_funding(&mut self, funding_quote: f64) {
        self.funding_quote += funding_quote;
    }

    /// Apply interest settled on a yield token, in quote, as
    /// [`Self::apply_funding`] does a funding payment.
    pub fn apply_yield(&mut self, yield_quote: f64) {
        self.yield_quote += yield_quote;
    }

    pub fn reset_to_normal(&mut self) {
        self.set_mode(
            StrategyMode::Normal,
            ModeChangeCause::Reset,
            "reset to normal",
        );
    }

    /// Set the mode, recording the change and `reason` if it changes.
    pub fn set_mode(
        &mut self,
        mode: StrategyMode,
        cause: ModeChangeCause,
        reason: impl Into<String>,
    ) {
        self.set_mode_with(mode, cause, || reason.into());
    }

    /// [`Self::set_mode`], building the reason only if the mode changes: for
    /// callers that run every cycle and would otherwise format one each time.
    pub fn set_mode_with(
        &mut self,
        mode: StrategyMode,
        cause: ModeChangeCause,
        reason: impl FnOnce() -> String,
    ) {
        self.stopped_when_flat = false;
        if mode == self.mode {
            return;
        }
        if self.mode_changes.len() >= MAX_PENDING_MODE_CHANGES {
            self.mode_changes.pop_front();
        }
        self.mode_changes.push_back(ModeChange {
            from: self.mode,
            to: mode,
            cause,
            reason: reason(),
        });
        self.mode = mode;
    }

    /// Move `ReducePosition` to `Stopped` because it has nothing left to
    /// reduce; see [`Self::resume_reducing_after_reversal`].
    pub(crate) fn stop_when_flat(&mut self, reason: String) {
        self.set_mode(StrategyMode::Stopped, ModeChangeCause::Flat, reason);
        self.stopped_when_flat = true;
    }

    /// The venue took back a fill, which can reopen the position whose closing
    /// moved the strategy to `Stopped`. Return it to `ReducePosition`, paused
    /// or outside trading hours as those rules require, so it closes the
    /// position again. If nothing tradable reopened, the next cycle moves it
    /// back to `Stopped`. A stop for any other reason stands.
    pub(crate) fn resume_reducing_after_reversal(&mut self, timestamp: Timestamp) {
        if !self.stopped_when_flat || self.mode != StrategyMode::Stopped {
            return;
        }
        let mode = if self.pnl_marks_ready(timestamp) {
            StrategyMode::ReducePosition
        } else {
            StrategyMode::ReducePositionPaused
        };
        self.set_mode(
            mode,
            ModeChangeCause::FillReversed,
            "venue reversed a fill after the strategy stopped flat",
        );
        self.apply_trading_hours(timestamp);
    }

    /// Whether the PnL marks have been valid for the resume delay.
    fn pnl_marks_ready(&self, timestamp: Timestamp) -> bool {
        self.pnl_marks_valid_since.is_some_and(|valid_since| {
            timestamp.saturating_sub(valid_since) >= self.drawdown_params.pnl_mark_resume_delay_ns
        })
    }

    /// The mode changes since the last call, oldest first.
    pub fn take_mode_changes(&mut self) -> Vec<ModeChange> {
        self.mode_changes.drain(..).collect()
    }

    fn pause_for_invalid_fair_value(&mut self) {
        let mode = match self.mode {
            StrategyMode::Normal => StrategyMode::NormalPaused,
            StrategyMode::ReducePosition => StrategyMode::ReducePositionPaused,
            _ => return,
        };
        self.set_mode(mode, ModeChangeCause::PnlMarksInvalid, "PnL marks invalid");
    }

    /// When a paused strategy resumes, if its PnL marks stay valid until then:
    /// the resume delay after they became valid. `None` when not paused, or
    /// while the marks are invalid. The resume itself happens in the first
    /// mark at or after it, so a caller with nothing else due by then runs a
    /// cycle at it.
    pub fn pnl_mark_resume_deadline_ns(&self) -> Option<Timestamp> {
        if !self.mode.is_paused() {
            return None;
        }
        self.pnl_marks_valid_since.map(|valid_since| {
            valid_since.saturating_add(self.drawdown_params.pnl_mark_resume_delay_ns)
        })
    }

    fn pnl_mark_signal_resume_delay_elapsed(&mut self, timestamp: Timestamp) -> bool {
        let valid_since = self.pnl_marks_valid_since.get_or_insert(timestamp);
        timestamp.saturating_sub(*valid_since) >= self.drawdown_params.pnl_mark_resume_delay_ns
    }

    fn resume_after_valid_fair_value(&mut self) {
        let mode = match self.mode {
            StrategyMode::NormalPaused => StrategyMode::Normal,
            StrategyMode::ReducePositionPaused => StrategyMode::ReducePosition,
            _ => return,
        };
        self.set_mode(
            mode,
            ModeChangeCause::PnlMarksValid,
            "PnL marks valid again",
        );
    }

    fn enter_reduce_position(&mut self, drawdown: f64) {
        let mode = match self.mode {
            StrategyMode::NormalPaused | StrategyMode::ReducePositionPaused => {
                StrategyMode::ReducePositionPaused
            }
            StrategyMode::NormalOutsideTradingHours
            | StrategyMode::ReducePositionOutsideTradingHours => {
                StrategyMode::ReducePositionOutsideTradingHours
            }
            StrategyMode::Stopped => StrategyMode::Stopped,
            _ => StrategyMode::ReducePosition,
        };
        let threshold = self.drawdown_params.drawdown_reduce;
        self.set_mode_with(mode, ModeChangeCause::DrawdownReduce, || {
            format!("drawdown {drawdown:.4} reached drawdown_reduce {threshold}")
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Fill {
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
    pub fee_quote: f64,
}

impl Fill {
    pub fn new(side: Side, price: f64, quantity: f64, fee_quote: f64) -> Self {
        Self {
            side,
            price,
            quantity,
            fee_quote,
        }
    }
}

fn threshold_enabled(value: f64) -> bool {
    value > 0.0
}

fn seconds_to_timestamp_ns(seconds: f64) -> Timestamp {
    if !seconds.is_finite() || seconds <= 0.0 {
        return 0;
    }
    (seconds * NS_PER_SECOND).round().min(u64::MAX as f64) as Timestamp
}
