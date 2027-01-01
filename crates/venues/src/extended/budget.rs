//! How much of Extended's per-IP request limit this process has used.
//!
//! New orders and modifies stop short of the limit, so that dead-man switch
//! refreshes and cancels still get through once a busy strategy reaches it.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// Extended's default limit, per IP address.
pub(super) const DEFAULT_REQUESTS_PER_MINUTE: u32 = 1_000;
const WINDOW: Duration = Duration::from_secs(60);

/// Requests sent in the last minute, shared by every clone. A sliding window
/// stays within the limit wherever Extended's own minute starts.
#[derive(Clone)]
pub(super) struct RequestBudget {
    sent: Arc<Mutex<VecDeque<Instant>>>,
    for_orders: usize,
}

impl RequestBudget {
    pub(super) fn new(per_minute: u32) -> Self {
        let limit = per_minute as usize;
        Self {
            sent: Arc::default(),
            // Keep back a tenth, and at least 20: the switch alone takes 6 a
            // minute, more while it retries.
            for_orders: limit.saturating_sub((limit / 10).max(20)),
        }
    }

    pub(super) fn record(&self) {
        let mut sent = self.sent.lock().unwrap();
        forget_old(&mut sent);
        sent.push_back(Instant::now());
    }

    /// Whether another order or modify fits. Cancels and refreshes do not
    /// ask: Extended decides those.
    pub(super) fn allows_order(&self) -> bool {
        let mut sent = self.sent.lock().unwrap();
        forget_old(&mut sent);
        sent.len() < self.for_orders
    }
}

fn forget_old(sent: &mut VecDeque<Instant>) {
    while sent.front().is_some_and(|at| at.elapsed() >= WINDOW) {
        sent.pop_front();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn orders_stop_short_of_the_limit_until_the_window_moves_on() {
        let budget = RequestBudget::new(100);
        for _ in 0..79 {
            budget.record();
        }
        assert!(budget.allows_order());
        budget.record();
        assert!(!budget.allows_order());
        tokio::time::advance(WINDOW - Duration::from_millis(1)).await;
        assert!(!budget.allows_order());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(budget.allows_order());
    }

    #[test]
    fn a_tenth_of_a_large_limit_is_kept_back() {
        assert_eq!(
            RequestBudget::new(DEFAULT_REQUESTS_PER_MINUTE).for_orders,
            900
        );
    }
}
