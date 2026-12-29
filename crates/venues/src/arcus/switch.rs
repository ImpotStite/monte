//! Arcus's dead-man switch: the venue cancels the market's orders at a set
//! time unless told a later one first. It is the only protection against this
//! process dying, since closing the connection cancels nothing.
use super::rest::Rest;
use monte_execution::ExecutionError;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

/// The venue's own suggestion. It takes 5 s to 5 min.
pub(super) const COUNTDOWN: Duration = Duration::from_secs(60);
const REFRESH: Duration = Duration::from_secs(20);
const RETRY: Duration = Duration::from_secs(5);
/// Stop this long before the switch would cancel orders under a strategy that
/// still counts on them.
const MARGIN: Duration = Duration::from_secs(15);

pub(super) struct Switch {
    rest: Rest,
    market_id: u32,
    fires_at: Instant,
    refresh_at: Instant,
    /// Sent from its own task, so a slow reply never delays an order.
    in_flight: Option<JoinHandle<Result<Instant, String>>>,
}

/// Arm or postpone the switch. Returns when it fires.
pub(super) async fn arm(rest: &Rest, market_id: u32) -> Result<Instant, String> {
    let fires_at = Instant::now() + COUNTDOWN;
    let at_us = crate::worker::now_timestamp_ns() / 1_000 + COUNTDOWN.as_micros() as u64;
    rest.set_switch(market_id, Some(at_us)).await?;
    Ok(fires_at)
}

impl Switch {
    /// `fires_at` is what arming it returned.
    pub(super) fn armed(rest: Rest, market_id: u32, fires_at: Instant) -> Self {
        Self {
            rest,
            market_id,
            fires_at,
            refresh_at: fires_at - COUNTDOWN + REFRESH,
            in_flight: None,
        }
    }

    /// Keep the switch from firing. Returns only once that has failed for too
    /// long. Dropping the future loses no progress.
    pub(super) async fn keep(&mut self) -> ExecutionError {
        loop {
            let last_chance = self.fires_at - MARGIN;
            let Some(request) = &mut self.in_flight else {
                sleep_until(self.refresh_at).await;
                let (rest, market_id) = (self.rest.clone(), self.market_id);
                self.in_flight = Some(tokio::spawn(async move { arm(&rest, market_id).await }));
                continue;
            };
            let result = tokio::select! {
                biased;
                result = request => result,
                () = sleep_until(last_chance) => {
                    return ExecutionError::new("Arcus dead-man switch could not be refreshed in time");
                }
            };
            self.in_flight = None;
            match result.unwrap_or_else(|error| Err(error.to_string())) {
                Ok(fires_at) => {
                    self.fires_at = fires_at;
                    self.refresh_at = Instant::now() + REFRESH;
                }
                Err(error) if Instant::now() + RETRY < last_chance => {
                    eprintln!("Arcus dead-man switch refresh failed, retrying: {error}");
                    self.refresh_at = Instant::now() + RETRY;
                }
                Err(error) => {
                    return ExecutionError::new(format!(
                        "Arcus dead-man switch refresh failed: {error}"
                    ));
                }
            }
        }
    }

    /// Stop refreshing, and wait out a request already sent so it cannot
    /// re-arm a switch disarmed after it.
    pub(super) async fn stop(mut self) {
        if let Some(request) = self.in_flight.take() {
            let _ = request.await;
        }
    }
}
