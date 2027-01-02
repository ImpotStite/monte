//! Orders an account already rests when a strategy starts: the one policy
//! every live venue applies before it trades.
//!
//! A run that ends without its cancels landing (a fatal venue error while the
//! RPC is down, a killed process) leaves its orders on the book. The next run
//! must not trade around them: nothing manages them, so they fill at prices
//! the strategy has long moved away from. Each venue therefore cancels every
//! order its account rests in the strategy's market, reads the account again,
//! and refuses to start unless it is empty.
//!
//! A venue supplies only how to read its resting orders and how to cancel
//! them; [`cancel_resting_at_startup`] decides everything else, so the venues
//! cannot drift apart. An order the account rests in another market is
//! reported alongside the strategy's own orders in [`RestingOrders::other_market`]:
//! one wallet trades one strategy, so startup cancels and confirms its own
//! market first and then refuses to trade rather than leaving its own orders
//! unmanaged or touching the foreign order.

use monte_execution::ExecutionError;
use std::fmt::Debug;
use std::time::Duration;

/// Rounds of cancels before startup gives up. A cancel can miss an order that
/// a fill or another cancel changed in the meantime; reading the account again
/// and cancelling what is left settles that, and orders that keep coming back
/// mean something else is placing them.
const CANCEL_ROUNDS: usize = 3;
/// Pause after a round of cancels before reading the account again. A cancel
/// has its receipt or acknowledgment by then, but a read can reach a node or
/// cache that has not caught up, which would show cancelled orders still
/// resting and spend a round on them.
#[cfg(not(test))]
const SETTLE_AFTER_CANCEL: Duration = Duration::from_secs(1);
#[cfg(test)]
const SETTLE_AFTER_CANCEL: Duration = Duration::from_millis(10);

/// What an account rests on a venue: its orders in this strategy's market (to
/// cancel) and, when strict checking is enabled, the refusal error for any
/// order resting in another market.
#[derive(Debug)]
pub struct RestingOrders<O> {
    pub own: Vec<O>,
    pub other_market: Option<ExecutionError>,
}

impl<O> RestingOrders<O> {
    /// Only this strategy's market was checked, or no order rests elsewhere.
    pub fn own_only(own: Vec<O>) -> Self {
        Self {
            own,
            other_market: None,
        }
    }

    pub fn with_other_market(own: Vec<O>, other_market: Option<ExecutionError>) -> Self {
        Self { own, other_market }
    }
}

/// The moment at which [`cancel_resting`] logs orders left resting itself.
pub(crate) const STARTUP: &str = "startup";

/// A venue's view of the orders its account rests at startup.
pub trait RestingAtStartup {
    /// What the venue needs to cancel one order, printed in the startup log.
    type Order: Debug;

    /// The account's resting orders in the strategy's market, plus an optional
    /// refusal error when an order rests in another market.
    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError>;

    /// Cancel `orders`, returning once the venue has answered every cancel.
    /// A cancel the venue refuses because the order is already gone is not an
    /// error: the next [`Self::resting_orders`] shows what is left.
    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError>;
}

/// Cancel everything the account rests in the strategy's market and confirm
/// none is left, or refuse to start. Returns how many cancels were sent.
pub fn cancel_resting_at_startup<V: RestingAtStartup>(
    venue: &mut V,
    venue_name: &str,
) -> Result<usize, ExecutionError> {
    cancel_resting(venue, venue_name, STARTUP)
}

/// [`cancel_resting_at_startup`] at another `moment` a venue sweeps its
/// account, such as KURU2's shutdown sweep. `moment` names it in logs. The
/// caller logs a failure as orders left resting: its sweep can also fail before
/// or around this.
pub(crate) fn cancel_resting<V: RestingAtStartup>(
    venue: &mut V,
    venue_name: &str,
    moment: &str,
) -> Result<usize, ExecutionError> {
    cancel_and_confirm(venue, venue_name, moment, SETTLE_AFTER_CANCEL)
}

fn cancel_and_confirm<V: RestingAtStartup>(
    venue: &mut V,
    venue_name: &str,
    moment: &str,
    settle: Duration,
) -> Result<usize, ExecutionError> {
    let mut cancelled = 0;
    let mut other_market: Option<ExecutionError> = None;
    for _ in 0..CANCEL_ROUNDS {
        let reading = venue.resting_orders()?;
        if other_market.is_none() {
            other_market = reading.other_market;
        }
        if reading.own.is_empty() {
            return finish_empty(venue_name, moment, cancelled, other_market);
        }
        eprintln!(
            "{venue_name}: cancelling {} orders resting at {moment}: {:?}",
            reading.own.len(),
            reading.own
        );
        if let Err(error) = venue.cancel(&reading.own) {
            if let Some(foreign) = other_market.as_ref() {
                warn_other_market(venue_name, moment, foreign);
            }
            return Err(left_resting(
                venue_name,
                moment,
                &reading.own,
                error.message(),
            ));
        }
        cancelled += reading.own.len();
        monte_core::clock::sleep(settle);
    }
    let left = venue.resting_orders()?;
    if other_market.is_none() {
        other_market = left.other_market;
    }
    if left.own.is_empty() {
        return finish_empty(venue_name, moment, cancelled, other_market);
    }
    if let Some(foreign) = other_market.as_ref() {
        warn_other_market(venue_name, moment, foreign);
    }
    Err(left_resting(
        venue_name,
        moment,
        &left.own,
        &format!("still resting after {CANCEL_ROUNDS} rounds of {moment} cancels"),
    ))
}

fn finish_empty(
    venue_name: &str,
    moment: &str,
    cancelled: usize,
    other_market: Option<ExecutionError>,
) -> Result<usize, ExecutionError> {
    if let Some(error) = other_market {
        if cancelled > 0 {
            eprintln!(
                "{venue_name}: no orders rest in this market after {cancelled} {moment} cancels"
            );
        }
        warn_other_market(venue_name, moment, &error);
        return Err(error);
    }
    if cancelled > 0 {
        eprintln!("{venue_name}: no orders rest after {cancelled} {moment} cancels");
    }
    Ok(cancelled)
}

fn warn_other_market(venue_name: &str, moment: &str, error: &ExecutionError) {
    eprintln!(
        "{venue_name}: WARNING: order resting in another market at {moment}; \
         refusing to trade: {}",
        error.message()
    );
}

/// Warn, on a line of its own, that `orders` may still rest with nothing
/// managing them, and return the error naming them. The run's final error
/// line is long and the order list is printed lines before it, so without
/// this an operator can miss that an order was left on the book.
fn left_resting<O: Debug>(
    venue_name: &str,
    moment: &str,
    orders: &[O],
    cause: &str,
) -> ExecutionError {
    if moment == STARTUP {
        crate::events::order_left_resting(
            venue_name,
            format_args!(
                "{} orders (startup cancels failed: {cause}): {orders:?}",
                orders.len()
            ),
        );
    }
    ExecutionError::new(format!(
        "{venue_name}: {cause}; {} orders may still rest: {orders:?}",
        orders.len()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A book the test scripts: what each read returns, and what each cancel
    /// does to it.
    struct FakeVenue {
        resting: Vec<u64>,
        /// Orders a cancel leaves resting, once each (or `survive_rounds`
        /// times when > 1), as if a fill raced it.
        survive_once: Vec<u64>,
        survive_rounds: usize,
        /// Orders that appear after each cancel, as if something kept placing.
        reappear: Vec<u64>,
        /// Per-read foreign-market error, if any; when exhausted, falls back
        /// to `other_market`.
        other_market: Option<&'static str>,
        other_market_per_read: Vec<Option<&'static str>>,
        reads: usize,
        cancel_error: Option<&'static str>,
        cancels: Vec<Vec<u64>>,
    }

    impl FakeVenue {
        fn resting(orders: &[u64]) -> Self {
            Self {
                resting: orders.to_vec(),
                survive_once: Vec::new(),
                survive_rounds: 1,
                reappear: Vec::new(),
                other_market: None,
                other_market_per_read: Vec::new(),
                reads: 0,
                cancel_error: None,
                cancels: Vec::new(),
            }
        }
    }

    impl RestingAtStartup for FakeVenue {
        type Order = u64;

        fn resting_orders(&mut self) -> Result<RestingOrders<u64>, ExecutionError> {
            let foreign = if self.reads < self.other_market_per_read.len() {
                self.other_market_per_read[self.reads]
            } else {
                self.other_market
            };
            self.reads += 1;
            Ok(RestingOrders::with_other_market(
                self.resting.clone(),
                foreign.map(ExecutionError::new),
            ))
        }

        fn cancel(&mut self, orders: &[u64]) -> Result<(), ExecutionError> {
            if let Some(message) = self.cancel_error {
                return Err(ExecutionError::new(message));
            }
            self.cancels.push(orders.to_vec());
            let survivors = if self.survive_rounds > 1 {
                self.survive_rounds -= 1;
                self.survive_once.clone()
            } else {
                std::mem::take(&mut self.survive_once)
            };
            self.resting = orders
                .iter()
                .copied()
                .filter(|order| survivors.contains(order))
                .chain(self.reappear.iter().copied())
                .collect();
            Ok(())
        }
    }

    #[test]
    fn an_empty_account_sends_no_cancels() {
        let mut venue = FakeVenue::resting(&[]);
        assert_eq!(
            cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap(),
            0
        );
        assert!(venue.cancels.is_empty());
    }

    #[test]
    fn cancels_what_rests_and_confirms_the_account_is_empty() {
        let mut venue = FakeVenue::resting(&[3, 10]);
        assert_eq!(
            cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap(),
            2
        );
        assert_eq!(venue.cancels, [vec![3, 10]]);
    }

    #[test]
    fn cancels_again_what_a_round_missed() {
        let mut venue = FakeVenue::resting(&[3, 10]);
        venue.survive_once = vec![10];
        assert_eq!(
            cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap(),
            3
        );
        assert_eq!(venue.cancels, [vec![3, 10], vec![10]]);
    }

    #[test]
    fn refuses_to_start_when_orders_keep_resting() {
        for other_market in [None, Some("order in another market")] {
            let mut venue = FakeVenue::resting(&[3]);
            venue.reappear = vec![7];
            venue.other_market = other_market;
            let error =
                cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
            assert_eq!(
                error.message(),
                "Test: still resting after 3 rounds of startup cancels; 1 orders may still rest: [7]",
                "other_market={other_market:?}"
            );
            assert_eq!(
                venue.cancels.len(),
                CANCEL_ROUNDS,
                "other_market={other_market:?}"
            );
        }
    }

    #[test]
    fn orders_left_resting_are_logged_as_an_event() {
        let recording = crate::events::recording::Recording::start();
        let mut venue = FakeVenue::resting(&[3]);
        cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap();
        assert!(recording.take().is_empty());

        let mut venue = FakeVenue::resting(&[3]);
        venue.reappear = vec![7];
        cancel_and_confirm(&mut venue, "Test", "shutdown", Duration::ZERO).unwrap_err();
        assert!(recording.take().is_empty(), "the caller logs it");

        let mut venue = FakeVenue::resting(&[3]);
        venue.reappear = vec![7];
        cancel_and_confirm(&mut venue, "Test", STARTUP, Duration::ZERO).unwrap_err();
        let events = recording.take();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["event"], "strategy.order.left_resting");
        assert_eq!(events[0]["venue"], "test");
        assert!(events[0]["error"].contains("[7]"), "{}", events[0]["error"]);
    }

    #[test]
    fn a_cancel_error_stops_startup() {
        for other_market in [None, Some("order in another market")] {
            let mut venue = FakeVenue::resting(&[3]);
            venue.cancel_error = Some("send refused");
            venue.other_market = other_market;
            let error =
                cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
            assert_eq!(
                error.message(),
                "Test: send refused; 1 orders may still rest: [3]",
                "other_market={other_market:?}"
            );
        }
    }

    #[test]
    fn cancels_own_orders_before_refusing_for_other_market_order() {
        let mut venue = FakeVenue::resting(&[3, 10]);
        venue.other_market = Some("order in another market");
        let error = cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
        assert_eq!(error.message(), "order in another market");
        assert_eq!(venue.cancels, [vec![3, 10]]);
        assert!(venue.resting.is_empty());
    }

    #[test]
    fn refuses_with_no_cancels_when_only_other_market_order_rests() {
        let mut venue = FakeVenue::resting(&[]);
        venue.other_market = Some("order in another market");
        let error = cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
        assert_eq!(error.message(), "order in another market");
        assert!(venue.cancels.is_empty());
    }

    #[test]
    fn refuses_when_other_market_order_disappears_during_cancels() {
        let mut venue = FakeVenue::resting(&[3]);
        venue.other_market_per_read = vec![Some("order in another market"), None];
        let error = cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
        assert_eq!(error.message(), "order in another market");
        assert_eq!(venue.cancels, [vec![3]]);
    }

    #[test]
    fn refuses_when_other_market_order_appears_on_confirm_read() {
        let mut venue = FakeVenue::resting(&[3]);
        venue.other_market_per_read = vec![None, Some("late foreign order")];
        let error = cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
        assert_eq!(error.message(), "late foreign order");
        assert_eq!(venue.cancels, [vec![3]]);
    }

    #[test]
    fn refuses_on_post_loop_confirm_read_after_all_cancel_rounds_clear_own_orders() {
        let mut venue = FakeVenue::resting(&[3, 10]);
        venue.survive_once = vec![10];
        venue.survive_rounds = 2;
        venue.other_market_per_read = vec![None, None, None, Some("foreign on final confirm")];
        let error = cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
        assert_eq!(error.message(), "foreign on final confirm");
        assert_eq!(venue.cancels, [vec![3, 10], vec![10], vec![10]]);
        assert!(venue.resting.is_empty());
    }
}
