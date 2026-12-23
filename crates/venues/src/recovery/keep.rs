//! Synchronous request driver for venues that keep resting orders on reconnect.
//! The worker owns I/O, a hard deadline for hung requests, and fatal cleanup.
use super::*;
use monte_execution::ExecutionError;
use tokio::time::Instant;

pub(crate) struct KeepRecovery {
    pub(crate) manager: RecoveryManager,
    venue: &'static str,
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

impl KeepRecovery {
    pub(crate) fn start(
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
        // Prior IDs stay in the session tracker, including startup history.
        let (manager, actions) = RecoveryManager::start(config, 0, position, orders, Vec::new());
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

    // Keep never sweeps on a successful reconnect. Errors propagate to the
    // worker's single fatal path, which sweeps the market even on timeout.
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
