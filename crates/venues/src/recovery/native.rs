//! Handoff from a native order tracker after the worker reconnects. The
//! tracker owns event publication. The ledger validates surviving orders,
//! then the manager requires an independent account read, protection (when
//! configured), and a final drain. A retry needs a new book and projection.
use super::*;
use driver::RecoveryDriver;
use monte_execution::ExecutionError;
use tokio::time::Instant;

#[derive(Default)]
pub(crate) struct Book {
    pending: bool,
    resting: Vec<Order>,
    reported: BTreeMap<Id, u64>,
    executed: BTreeMap<Id, u64>,
}

impl Book {
    pub(crate) fn swept(has_open_orders: bool) -> Self {
        Self {
            pending: has_open_orders,
            ..Self::default()
        }
    }

    /// A successful cancellation is not evidence that the book is empty.
    /// A late order forces a fresh listing even if its cancel succeeds.
    pub(crate) async fn after_sweep<T>(
        venue: &str,
        tracked: bool,
        listing: Result<Vec<T>, String>,
        cancel: impl AsyncFnOnce(Vec<T>) -> Result<(), String>,
    ) -> Self {
        match listing {
            Ok(open) if open.is_empty() => return Self::swept(tracked),
            Ok(open) => {
                if let Err(error) = cancel(open).await {
                    crate::events::connection_recovery_failed(venue, "cancel", &error);
                }
            }
            Err(error) => crate::events::connection_recovery_failed(venue, "open orders", &error),
        }
        Self::swept(true)
    }

    pub(crate) fn reported(&mut self, id: &Id, steps: u64) {
        self.reported.insert(id.clone(), steps);
    }

    pub(crate) fn executed(&mut self, id: &Id, steps: u64) {
        self.executed.insert(id.clone(), steps);
    }

    pub(crate) fn pending(&mut self) {
        self.pending = true;
    }

    pub(crate) fn resting(
        &mut self,
        id: &Id,
        venue: Option<&str>,
        side: Side,
        quantity: u64,
        executed: u64,
        ioc: bool,
    ) -> Result<(), ExecutionError> {
        let Some(venue) = venue.filter(|s| !s.is_empty()) else {
            self.pending();
            return Ok(());
        };
        let mut fills = FillProgress::default();
        if executed != 0 {
            fills
                .execute(quantity, executed)
                .map_err(ExecutionError::new)?;
        }
        self.executed(id, executed);
        self.resting.push(Order {
            id: id.clone(),
            side,
            quantity,
            fills,
            state: OrderState::Accepted(venue.into()),
            cancel_pending: false,
            key: 0,
            ioc,
        });
        Ok(())
    }

    pub(super) fn verify(self, ledger: &mut Ledger) -> Result<bool, &'static str> {
        let complete = ledger.resting(self.resting, self.reported, self.executed)?;
        Ok(complete && !self.pending)
    }
}

pub(crate) enum Account {
    Position {
        actual: i128,
        expected: i128,
    },
    Balance {
        actual: f64,
        expected: f64,
        tolerance: f64,
    },
    Unavailable,
}

pub(super) fn balance_matches(actual: f64, expected: f64, tolerance: f64) -> bool {
    actual.is_finite()
        && expected.is_finite()
        && tolerance.is_finite()
        && (actual - expected).abs() <= tolerance
}

impl Account {
    pub(super) fn matches(self) -> bool {
        match self {
            Self::Position { actual, expected } => actual == expected,
            Self::Balance {
                actual,
                expected,
                tolerance,
            } => balance_matches(actual, expected, tolerance),
            Self::Unavailable => false,
        }
    }
}

pub(crate) struct Recovery(RecoveryDriver);

impl Recovery {
    pub(crate) fn new(
        venue: &'static str,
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
        let mut manager = RecoveryManager::new(config, 0, Accounting::Native);
        manager.settle_deadline = Some(limit);
        let mut actions = vec![];
        manager.request(Step::Read, &mut actions);
        RecoveryDriver::start(venue, start, manager, actions).map(Self)
    }

    #[cfg(test)]
    pub(crate) fn interrupt(&mut self, page: &generated::Page<'_>) {
        page.interrupt(&mut self.0);
    }

    pub(crate) fn watch(&mut self, output: &mut crate::worker::WorkerOutput, exposure: Exposure) {
        self.0.watch(output, exposure);
    }

    pub(crate) fn orders_ready(&mut self, current: Exposure) -> Result<bool, ExecutionError> {
        self.0.reply(Reply::Tracked(current))?;
        Ok(self.0.step == Some(Step::Position))
    }

    pub(crate) fn live_orders_ready(
        &mut self,
        ledger: &live::LiveLedger,
    ) -> Result<bool, ExecutionError> {
        self.0.reply(Reply::LiveOrders {
            settled: ledger.settled(),
        })?;
        Ok(self.0.step == Some(Step::Position))
    }

    /// Replace the deadline given to [`Recovery::new`], for a caller that
    /// learns it only after recovery starts.
    pub(crate) fn settle_by(&mut self, deadline: Instant) {
        self.0.settle_by(deadline);
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.0.deadline()
    }

    /// One settlement budget for history, late socket reports and account
    /// verification. A push during backoff can retire the last order.
    pub(crate) async fn run<S, E>(
        &mut self,
        session: &mut S,
        ledger: impl Fn(&S) -> &live::LiveLedger,
        mut read: impl AsyncFnMut(&mut S) -> Result<(), E>,
        mut account: impl AsyncFnMut(&mut S, &mut Recovery) -> Result<bool, E>,
        mut wait: impl AsyncFnMut(&mut S) -> Result<(), E>,
        fatal: impl Fn(ExecutionError) -> E,
    ) -> Result<(), E> {
        loop {
            if !self.live_orders_ready(ledger(session)).map_err(&fatal)? {
                read(session).await?;
                if !self.live_orders_ready(ledger(session)).map_err(&fatal)? {
                    wait(session).await?;
                    continue;
                }
            }
            if account(session, self).await? {
                return Ok(());
            }
            wait(session).await?;
        }
    }

    fn check(&mut self, book: Book, account: Account) -> Result<bool, ExecutionError> {
        self.0.reply(Reply::Native(book, account))?;
        Ok(matches!(self.0.step, Some(Step::Arm | Step::Drain)))
    }

    pub(crate) fn position(
        &mut self,
        book: Book,
        read: Result<i128, String>,
        expected: i128,
        late: bool,
        text: impl Fn(i128) -> String,
    ) -> Result<bool, ExecutionError> {
        if late {
            crate::live_session::position_confirmed(
                self.0.venue,
                read.clone(),
                expected,
                true,
                text,
            )?;
        }
        self.check(
            book,
            read.map_or(Account::Unavailable, |actual| Account::Position {
                actual,
                expected,
            }),
        )
    }

    pub(crate) fn balance(
        &mut self,
        book: Book,
        asset: &str,
        read: Result<f64, String>,
        expected: f64,
        tolerance: f64,
        late: bool,
    ) -> Result<bool, ExecutionError> {
        if late {
            crate::live_session::balance_confirmed(
                self.0.venue,
                asset,
                read.clone(),
                expected,
                tolerance,
                true,
            )?;
        }
        self.check(
            book,
            read.map_or(Account::Unavailable, |actual| Account::Balance {
                actual,
                expected,
                tolerance,
            }),
        )
    }

    pub(crate) fn armed(&mut self) -> Result<(), ExecutionError> {
        self.0.reply(Reply::Armed)?;
        Ok(())
    }

    pub(crate) fn drained(mut self) -> Result<(), ExecutionError> {
        self.0.reply(Reply::Drained)?;
        if self.0.step.is_some() {
            return Err(ExecutionError::new("recovery did not authorize resume"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn episode(arm: bool) -> Recovery {
        Recovery::new("test", Instant::now() + Duration::from_secs(10), arm).unwrap()
    }

    fn resting(id: &str, venue: &str, filled: u64) -> Book {
        let mut book = Book::default();
        book.resting(&id.into(), Some(venue), Side::Buy, 10, filled, false)
            .unwrap();
        book
    }

    #[test]
    fn matching_position_cannot_clear_missing_evidence_or_an_ioc() {
        let mut recovery = episode(false);
        let mut ioc = Book::default();
        ioc.resting(&"a".into(), Some("v"), Side::Buy, 10, 2, true)
            .unwrap();
        for book in [Book::swept(true), ioc] {
            assert!(
                !recovery
                    .position(book, Ok(2), 2, false, |n| n.to_string())
                    .unwrap()
            );
        }
        assert!(
            recovery
                .position(resting("a", "v", 2), Ok(2), 2, false, |n| n.to_string())
                .unwrap()
        );
        recovery.drained().unwrap();
    }

    #[test]
    fn settle_by_replaces_the_deadline_either_way() {
        let read = |recovery: &mut Recovery| {
            recovery.position(Book::default(), Ok(1), 2, false, |n| n.to_string())
        };
        let mut extended = Recovery::new("test", Instant::now(), false).unwrap();
        extended.settle_by(Instant::now() + Duration::from_secs(10));
        assert!(!read(&mut extended).unwrap());

        let mut shortened = episode(false);
        assert!(!read(&mut shortened).unwrap());
        shortened.settle_by(Instant::now());
        let error = read(&mut shortened).unwrap_err();
        assert!(error.message().contains("deadline exceeded"), "{error}");
    }

    #[test]
    fn a_stale_listing_or_disappearance_cannot_erase_missing_executions() {
        let mut recovery = episode(false);
        let mut first = resting("a", "v", 2);
        first.reported(&"a".into(), 4);
        let mut stale = resting("a", "v", 2);
        stale.reported(&"a".into(), 0);
        for book in [first, stale, Book::default()] {
            assert!(
                !recovery
                    .position(book, Ok(2), 2, false, |n| n.to_string())
                    .unwrap()
            );
        }
        let mut closed = Book::default();
        closed.executed(&"a".into(), 4);
        assert!(
            recovery
                .position(closed, Ok(4), 4, false, |n| n.to_string())
                .unwrap()
        );
        recovery.drained().unwrap();
    }

    #[test]
    fn retries_retain_fill_and_identity_evidence() {
        for invalid in [
            resting("b", "v", 2),
            resting("a", "u", 2),
            resting("a", "v", 1),
        ] {
            let mut recovery = episode(false);
            assert!(
                !recovery
                    .position(resting("a", "v", 2), Ok(0), 2, false, |n| n.to_string())
                    .unwrap()
            );
            assert!(
                recovery
                    .position(invalid, Ok(2), 2, false, |n| n.to_string())
                    .is_err()
            );
        }
    }

    #[test]
    fn invalid_balance_and_read_failures_require_fresh_evidence_before_rearm() {
        let mut recovery = episode(true);
        for read in [Err("timeout".into()), Ok(f64::NAN), Ok(1.1)] {
            assert!(
                !recovery
                    .balance(Book::default(), "base", read, 1., 0.001, false)
                    .unwrap()
            );
        }
        assert!(
            recovery
                .balance(Book::default(), "base", Ok(1.0001), 1., 0.001, false)
                .unwrap()
        );
        recovery.armed().unwrap();
        recovery.drained().unwrap();
        let mut unarmed = episode(true);
        assert!(
            unarmed
                .balance(Book::default(), "base", Ok(1.), 1., 0.001, false)
                .unwrap()
        );
        assert!(unarmed.drained().is_err());
    }

    #[tokio::test]
    async fn cancellation_requires_a_new_listing() {
        let mut recovery = episode(false);
        let mut canceled = vec![];
        let book = Book::after_sweep("test", false, Ok(vec![1]), async |ids| {
            canceled = ids;
            Ok(())
        })
        .await;
        assert_eq!(canceled, vec![1]);
        assert!(
            !recovery
                .position(book, Ok(0), 0, false, |n| n.to_string())
                .unwrap()
        );
        let book =
            Book::after_sweep::<u64>("test", false, Err("timeout".into()), async |_| panic!())
                .await;
        assert!(
            !recovery
                .position(book, Ok(0), 0, false, |n| n.to_string())
                .unwrap()
        );
        let book = Book::after_sweep::<u64>("test", false, Ok(vec![]), async |_| panic!()).await;
        assert!(
            recovery
                .position(book, Ok(0), 0, false, |n| n.to_string())
                .unwrap()
        );
        recovery.drained().unwrap();
    }

    #[test]
    fn terminal_reports_bound_native_fills() {
        let mut fills = FillProgress::default();
        fills.execute(10, 2).unwrap();
        fills.observe(10, 4, true).unwrap();
        assert!(fills.missing());
        fills.execute(10, 2).unwrap();
        assert!(!fills.missing());
        assert!(fills.execute(10, 1).is_err());
        assert!(FillProgress::default().observe(10, 11, true).is_err());
    }
}
