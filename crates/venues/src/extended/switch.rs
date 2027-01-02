//! Keeping Extended's dead-man switch armed while trading.
//!
//! Extended cancels every order on the account unless the switch is refreshed
//! within its countdown. One failed refresh leaves most of the countdown, so
//! it is retried. Only a switch about to expire stops the strategy.

use super::live::DMS_COUNTDOWN_SECS;
use super::rest::RestClient;
use monte_execution::ExecutionError;
use std::pin::Pin;
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout_at};

#[derive(Clone, Copy)]
pub(super) struct SwitchTimings {
    /// From one successful refresh to the next.
    pub(super) refresh: Duration,
    /// Bounds one attempt, so a hung request leaves time for others.
    pub(super) attempt: Duration,
    /// From a failed attempt to the next.
    pub(super) retry: Duration,
    /// Stop this long after sending the last successful refresh.
    pub(super) stop: Duration,
}

impl Default for SwitchTimings {
    fn default() -> Self {
        Self {
            refresh: Duration::from_secs(10),
            attempt: Duration::from_secs(4),
            retry: Duration::from_secs(1),
            stop: Duration::from_secs(DMS_COUNTDOWN_SECS - 5),
        }
    }
}

struct Attempt {
    sent_at: Instant,
    reply: Pin<Box<dyn Future<Output = Result<(), String>> + Send>>,
}

pub(super) struct Switch {
    timings: SwitchTimings,
    /// When the last refresh known to have worked was sent. The countdown
    /// restarts when Extended receives it, so this errs early.
    armed_at: Instant,
    next_at: Instant,
    attempt: Option<Attempt>,
    last_error: String,
}

impl Switch {
    pub(super) fn new(timings: SwitchTimings, armed_at: Instant) -> Self {
        Self {
            timings,
            armed_at,
            next_at: armed_at + timings.refresh,
            attempt: None,
            last_error: String::new(),
        }
    }

    /// A refresh sent at `at` worked.
    pub(super) fn armed(&mut self, at: Instant) {
        *self = Self::new(self.timings, at);
    }

    /// Refresh the switch for as long as that works, returning only once it
    /// is about to expire. Dropping this future loses nothing: the next call
    /// carries on with the same attempt.
    pub(super) async fn keep_armed(&mut self, rest: &RestClient) -> ExecutionError {
        loop {
            let stop_at = self.armed_at + self.timings.stop;
            if Instant::now() >= stop_at {
                return ExecutionError::new(format!(
                    "Extended switch refresh failed for {:?}, and the switch is about to expire: {}",
                    self.timings.stop, self.last_error
                ));
            }
            let Some(attempt) = &mut self.attempt else {
                sleep_until(self.next_at.min(stop_at)).await;
                let now = Instant::now();
                if now < stop_at {
                    let rest = rest.clone();
                    self.attempt = Some(Attempt {
                        sent_at: now,
                        reply: Box::pin(
                            async move { rest.set_deadmanswitch(DMS_COUNTDOWN_SECS).await },
                        ),
                    });
                }
                continue;
            };
            let sent_at = attempt.sent_at;
            let give_up_at = (sent_at + self.timings.attempt).min(stop_at);
            let result = timeout_at(give_up_at, attempt.reply.as_mut())
                .await
                .unwrap_or_else(|_| Err("no reply".to_owned()));
            match result {
                Ok(()) => self.armed(sent_at),
                Err(error) => {
                    crate::events::dead_man_switch_refresh_failed(super::VENUE, &error);
                    self.attempt = None;
                    self.last_error = error;
                    self.next_at = Instant::now() + self.timings.retry;
                }
            }
        }
    }

    /// Let a refresh already sent finish, so it cannot arrive after a request
    /// that disarms the switch.
    pub(super) async fn finish_attempt(&mut self) {
        if let Some(attempt) = self.attempt.take() {
            let _ = timeout_at(attempt.sent_at + self.timings.attempt, attempt.reply).await;
        }
    }
}
