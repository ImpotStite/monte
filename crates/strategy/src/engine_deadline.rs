//! Cycles for time-based transitions that come due with no packet or clock
//! tick to run one: a paused strategy whose PnL marks have stayed valid for the
//! resume delay, a trading hours boundary, the end of a rate-limit backoff
//! wait or of a submit-reject side block, or, live, a feed whose hold for lost
//! messages ran out. Each runs one plain cycle at its deadline; the mode
//! change, the feeds valid again, or the wait or block released inside it
//! evaluate every Actor.

use super::*;

impl StrategyEngine {
    /// When this strategy next needs a cycle with nothing else to run one, or
    /// `None`: the PnL-mark resume of a paused strategy, the next trading
    /// hours boundary, the end of a rate-limit backoff wait, or the end of a
    /// submit-reject side block, whichever is first, unless a deadline cycle
    /// already ran for it.
    pub fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.next_deadline().map(|(deadline_ns, _)| deadline_ns)
    }

    /// [`Self::next_deadline_ns`] and the trigger its cycle records: a trading
    /// hours boundary when one is due at the same time as a resume.
    pub fn next_deadline(&self) -> Option<(Timestamp, ActionTriggerType)> {
        let state = &self.strategy.state;
        [
            (
                state.trading_hours_deadline_ns(),
                ActionTriggerType::TradingHours,
            ),
            (
                state.pnl_mark_resume_deadline_ns(),
                ActionTriggerType::PnlMarkResume,
            ),
            (
                self.rate_limit_backoff.next_deadline_ns(),
                ActionTriggerType::RateLimitBackoff,
            ),
            (
                self.submit_reject_policy
                    .as_ref()
                    .and_then(SubmitRejectPolicy::next_deadline_ns),
                ActionTriggerType::SubmitRejectCooldown,
            ),
        ]
        .into_iter()
        .filter_map(|(deadline_ns, trigger)| Some((deadline_ns?, trigger)))
        .filter(|&(deadline_ns, _)| self.last_deadline_ns != Some(deadline_ns))
        .min_by_key(|&(deadline_ns, _)| deadline_ns)
    }

    /// The trigger for a deadline cycle at `timestamp`: what
    /// [`Self::next_deadline`] has due by then, else a PnL-mark resume.
    pub fn deadline_trigger_at(&self, timestamp: Timestamp) -> ActionTriggerType {
        match self.next_deadline() {
            Some((deadline_ns, trigger)) if deadline_ns <= timestamp => trigger,
            _ => ActionTriggerType::PnlMarkResume,
        }
    }

    /// Note that a deadline cycle at `timestamp` serves the deadline due by
    /// then, if any. One due later, such as a resume pending while a live
    /// feed's hold is released, stays pending.
    fn serve_deadline(&mut self, timestamp: Timestamp) {
        if let Some(deadline_ns) = self.next_deadline_ns()
            && deadline_ns <= timestamp
        {
            self.last_deadline_ns = Some(deadline_ns);
        }
    }

    /// One cycle at `timestamp`, with no packet or clock tick, for a deadline
    /// that came due. Advances `now_ns` to it first.
    pub fn on_deadline(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        let timestamp = self.market_data.cycle_timestamp(timestamp);
        self.serve_deadline(timestamp);
        self.capture_valuations();
        let signal_notifications = self.market_data.set_now_ns(timestamp);
        let force_actor_evaluation = !self.strategy.state.launch_fair_value_initialized;
        self.collect_cycle(
            signal_notifications,
            timestamp,
            force_actor_evaluation,
            trigger_type,
        )
    }

    /// `on_deadline` for a strategy in a batch run, against the engine it
    /// shares with the others, which has already advanced `now_ns`.
    pub fn on_shared_deadline_cycle(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.serve_deadline(timestamp);
        let force_actor_evaluation = !self.strategy.state.launch_fair_value_initialized;
        self.index_feeds_in(shared_market_data);
        let feeds_valid = self.feeds_valid_with(shared_market_data);
        let with_empty = self.with_empty_books(books);
        let books = &*with_empty;
        self.collect_cycle_from(
            CycleNotifications::Omit(signal_notifications),
            timestamp,
            force_actor_evaluation,
            trigger_type,
            fair_values,
            CycleBooks::Shared {
                books,
                feeds: shared_market_data.into(),
            },
            feeds_valid,
        )
    }
}

#[cfg(test)]
#[path = "engine_deadline_tests.rs"]
mod tests;
