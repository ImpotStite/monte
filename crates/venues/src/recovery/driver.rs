//! Synchronous request driver for live recovery episodes.
//! The worker owns I/O, a hard deadline for hung requests, and fatal cleanup.
use super::*;
use monte_execution::ExecutionError;
use tokio::time::Instant;

pub(crate) struct RecoveryDriver {
    pub(crate) manager: RecoveryManager,
    pub(super) venue: &'static str,
    start: Instant,
    token: u64,
    pub(crate) step: Option<Step>,
}

pub(crate) fn units(value: f64, step: f64) -> Result<i128, ExecutionError> {
    let scaled = value / step;
    if !scaled.is_finite()
        || scaled.abs() >= (1_u64 << 53) as f64
        || (scaled - scaled.round()).abs() > 1e-5
    {
        return Err(ExecutionError::new(format!(
            "off-grid recovery size {value}"
        )));
    }
    Ok(scaled.round() as i128)
}

pub(crate) fn size(value: f64, step: f64) -> Result<u64, ExecutionError> {
    units(value, step)?
        .try_into()
        .map_err(|_| ExecutionError::new("negative recovery size"))
}

impl RecoveryDriver {
    pub(crate) fn keep(
        venue: &'static str,
        position: i128,
        orders: Vec<Order>,
        deadline: Instant,
        rearm: bool,
    ) -> Result<Self, ExecutionError> {
        let start = Instant::now();
        let limit = deadline.saturating_duration_since(start).as_nanos() as u64;
        let config = Config {
            policy: Policy::Keep,
            rearm,
            reconnect_ns: limit,
            settle_ns: limit,
        };
        Self::individual(venue, config, position, orders, start)
    }

    pub(crate) fn individual(
        venue: &'static str,
        config: Config,
        position: i128,
        orders: Vec<Order>,
        start: Instant,
    ) -> Result<Self, ExecutionError> {
        // Prior IDs stay in the session tracker, including startup history.
        let (manager, actions) = RecoveryManager::start(config, 0, position, orders, Vec::new());
        Self::start(venue, start, manager, actions)
    }

    pub(crate) fn symbol(
        venue: &'static str,
        limits: crate::live_session::RecoveryLimits,
        rearm: bool,
    ) -> Result<Self, ExecutionError> {
        let config = Config {
            policy: Policy::SweepSymbol,
            reconnect_ns: limits.reconnect.as_nanos() as u64,
            settle_ns: limits.settle.as_nanos() as u64,
            rearm,
        };
        let (manager, actions) = RecoveryManager::projected(config);
        Self::start(venue, Instant::now(), manager, actions)
    }

    pub(crate) fn grouped(
        venue: &'static str,
        limits: crate::live_session::RecoveryLimits,
        rearm: bool,
    ) -> Result<Self, ExecutionError> {
        let (manager, actions) = RecoveryManager::grouped(
            limits.reconnect.as_nanos() as u64,
            limits.settle.as_nanos() as u64,
            rearm,
        );
        Self::start(venue, Instant::now(), manager, actions)
    }

    pub(crate) fn watch(&mut self, output: &mut crate::worker::WorkerOutput, exposure: Exposure) {
        output.recovery = exposure.observe();
        self.manager.ledger.exposure = Some(Box::new(exposure));
    }

    /// A confirmed group releases each request without inventing the owner
    /// of its executions. The adapter commits the staged trades after drain.
    pub(crate) fn confirmed_group<'a>(
        &mut self,
        ids: impl Iterator<Item = &'a Id>,
    ) -> Result<(), ExecutionError> {
        let outstanding = self
            .manager
            .ledger
            .exposure
            .as_mut()
            .ok_or_else(|| ExecutionError::new("untracked recovery group"))?;
        outstanding.reconcile().map_err(ExecutionError::new)?;
        outstanding.confirmed_group(ids)
    }

    /// Move the settlement deadline once the caller knows it.
    pub(super) fn settle_by(&mut self, deadline: Instant) {
        let limit = deadline.saturating_duration_since(self.start).as_nanos() as u64;
        self.manager.settle_deadline = Some(limit);
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.start + std::time::Duration::from_nanos(self.manager.deadline())
    }

    pub(super) fn start(
        venue: &'static str,
        start: Instant,
        manager: RecoveryManager,
        actions: Vec<Action>,
    ) -> Result<Self, ExecutionError> {
        let mut recovery = Self {
            manager,
            venue,
            start,
            token: 0,
            step: None,
        };
        recovery.control(actions)?;
        Ok(recovery)
    }

    // The worker sweeps on the fatal path, including timeouts.
    fn control(&mut self, mut actions: Vec<Action>) -> Result<Vec<Action>, ExecutionError> {
        match actions.pop() {
            Some(Action::Request(token, step)) => {
                self.token = token;
                self.step = Some(step);
            }
            Some(Action::Resume) => self.step = None,
            Some(Action::Stop(reason)) => {
                return Err(ExecutionError::new(format!(
                    "{} recovery: {reason}",
                    self.venue
                )));
            }
            other => {
                return Err(ExecutionError::new(format!(
                    "unexpected {} recovery action: {other:?}",
                    self.venue
                )));
            }
        }
        Ok(actions)
    }

    fn apply(&mut self, input: Input) -> Result<Vec<Action>, ExecutionError> {
        let actions = self
            .manager
            .apply(self.start.elapsed().as_nanos() as u64, input);
        self.control(actions)
    }

    pub(crate) fn lost(&mut self) -> Result<(), ExecutionError> {
        self.apply(Input::Lost)?;
        Ok(())
    }

    pub(crate) fn invalidate(&mut self) -> Result<(), ExecutionError> {
        self.apply(Input::AccountChanged)?;
        Ok(())
    }

    pub(crate) fn reply(&mut self, reply: Reply) -> Result<Vec<Action>, ExecutionError> {
        self.apply(Input::Reply(self.token, reply))
    }
}

/// A sweep clock spans the whole read pass, including pagination. Keep the
/// read pinned so a slow response can still make progress across retries.
/// The worker bounds the pass and owns signing, retry policy and cleanup.
pub(crate) struct SweepSchedule {
    next: Instant,
    period: std::time::Duration,
}

impl SweepSchedule {
    pub(crate) fn new(period: std::time::Duration) -> Self {
        Self {
            next: Instant::now() + period,
            period,
        }
    }

    pub(crate) async fn during<T, E>(
        &mut self,
        read: impl Future<Output = T>,
        mut sweep: impl AsyncFnMut() -> Result<(), E>,
    ) -> Result<T, E> {
        tokio::pin!(read);
        loop {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(self.next) => {
                    sweep().await?;
                    // Never replay a backlog of missed ticks.
                    self.next = Instant::now() + self.period;
                }
                value = &mut read => return Ok(value),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::sleep;

    #[tokio::test(start_paused = true)]
    async fn sweep_clock_spans_pages_without_restarting_a_slow_read() {
        let mut clock = SweepSchedule::new(Duration::from_secs(10));
        let start = Instant::now();
        let mut sweeps = vec![];
        for seconds in [6, 6, 23] {
            clock
                .during(sleep(Duration::from_secs(seconds)), async || {
                    sweeps.push(start.elapsed().as_secs());
                    Ok::<_, ()>(())
                })
                .await
                .unwrap();
        }
        assert_eq!(sweeps, [10, 20, 30]);
        assert_eq!(start.elapsed().as_secs(), 35);
    }
}
