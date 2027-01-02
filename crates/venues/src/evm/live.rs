//! On-chain order entry off the strategy thread, used by Crystal.
//!
//! An on-chain venue signs on the calling thread, sends each transaction on
//! its own thread, and makes several blocking RPC calls per poll. A live venue
//! owns it on a worker thread, so the strategy only enqueues requests and
//! drains events, as it does with Kuru's async client. Polling's reads run on
//! a thread of their own, so a request never waits behind a poll's round trips
//! to the node. The worker polls when a send returns or a read is answered, so
//! a receipt is applied as soon as polling reaches its block, and otherwise on
//! an interval for other users' fills. It times every
//! request, so the strategy's action records carry the send times.
//!
//! A request the venue refuses before sending (off tick, below minimum size,
//! order not live) comes back as a rejection event, not an error (for a
//! replace, a rejected new order and a parent left resting): the transport
//! guarantees a send error means nothing was submitted, so the order manager
//! can safely treat it as rejected. Only an unhealthy venue is fatal, and so is
//! a run of consecutive poll failures.

use super::gas_spent::GasSpent;
use super::transport::SendWaker;
use crate::worker::{
    COMMAND_CAPACITY, CommandQueue, QueueError, SweepResult, UntimedRequests, VenueEvent,
    WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{ExecutionError, ExecutionVenue, TimedActionLifecycle};
use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

/// How soon to poll again when the last poll left blocks it could load.
const CATCH_UP_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Clone, Copy, Debug)]
pub struct LiveSettings {
    /// How often the worker polls for other users' fills of this account's
    /// orders, when no send has returned.
    pub poll_interval: Duration,
    /// Consecutive failed polls tolerated before the venue reports fatal. The
    /// transport rereads the same blocks after a failure, so nothing is lost
    /// while it retries; the bound keeps a dead RPC from going unnoticed.
    pub max_consecutive_poll_failures: u32,
}

impl Default for LiveSettings {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            max_consecutive_poll_failures: 20,
        }
    }
}

/// An on-chain venue the worker drives: requests go out through
/// [`ExecutionVenue`], and their outcomes and other users' fills come back
/// from polling the chain.
pub trait PolledVenue: ExecutionVenue {
    /// Poll without treating a transport failure as fatal. The transport
    /// leaves its block cursor in place when a poll fails, so the next poll
    /// rereads the same blocks.
    /// Events from the chain carry its block's time as their venue time.
    fn try_poll(&mut self) -> Result<Vec<VenueEvent>, ExecutionError>;
    /// When each sent action's call started and returned.
    fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle>;
    /// When the receipt of each of our own transactions arrived, by
    /// transaction hash, for those whose events were polled since the last call.
    fn take_answer_times(&mut self) -> Vec<(String, Timestamp)>;
    /// The order was resting and has since left the book with nothing pending
    /// for it: a confirmed terminal state the strategy may not have seen yet.
    fn has_left_book(&self, id: &InternalOrderId) -> bool;
    /// The last poll left something it could load right away.
    fn behind(&self) -> bool;
    /// The last poll returned early while waiting for an off-thread read, so
    /// it neither succeeded nor failed.
    fn poll_waiting(&self) -> bool;
    /// Call `waker` whenever a send returns.
    fn on_send_done(&mut self, waker: SendWaker);
    /// Make polling's RPC reads off the worker thread, waking it with each
    /// answer, so that requests never wait behind a poll.
    fn read_off_thread(&mut self) -> Result<(), ExecutionError>;
    /// What the venue's sends have spent on gas so far.
    fn gas_spent(&self) -> GasSpent;
    /// After a fatal error, cancel whatever the account still rests in the
    /// market, as startup does, so nothing is left on the book while the
    /// strategy stops. Returns how many cancels it sent; `None` for a venue
    /// with no sweep, which leaves its orders to the next start.
    fn sweep_after_fatal(&mut self) -> Result<Option<usize>, ExecutionError> {
        Ok(None)
    }
    /// Whether this venue implements a native single-transaction `cancel_all`
    /// (such as `MonteClmmExecutor.v3CancelAll` / `v4CancelAll`). When `false`,
    /// the worker splits `WorkerCommand::CancelAll` into individual cancels.
    fn supports_native_cancel_all(&self) -> bool {
        false
    }
}

/// Start `venue` on a worker thread named `thread_name`; `name` labels its
/// errors and logs, e.g. `Crystal`.
pub(crate) fn spawn_live_venue<V>(
    name: &'static str,
    thread_name: &str,
    mut venue: V,
    settings: LiveSettings,
) -> Result<WorkerVenue, ExecutionError>
where
    V: PolledVenue + Send + 'static,
{
    let (inputs, input_rx) = mpsc::sync_channel(COMMAND_CAPACITY);
    let inputs = Arc::new(inputs);
    // Weak, so dropping the venue still closes the queue and stops the worker.
    let waker: Weak<SyncSender<Input>> = Arc::downgrade(&inputs);
    let gas_spent = venue.gas_spent();
    venue.on_send_done(Arc::new(move || {
        if let Some(inputs) = waker.upgrade() {
            // A full queue already keeps the worker busy; its next poll
            // collects the send.
            let _ = inputs.try_send(Input::SendDone);
        }
    }));
    venue.read_off_thread()?;
    let (sweep, requests) = mpsc::channel::<mpsc::Sender<SweepResult>>();
    WorkerVenue::spawn(name, thread_name, Inbox(inputs), move |output| {
        let mut worker = Worker {
            name,
            venue,
            settings,
            output,
            untimed: UntimedRequests::default(),
            poll_failures: 0,
            fatal_sweep: None,
        };
        worker.run(input_rx);
        if let Ok(reply) = requests.try_recv() {
            // A fatal during the last poll may already have consumed the
            // venue's one-shot sweep. Return its outcome, including errors.
            let result = worker.fatal_sweep.take().unwrap_or_else(|| worker.sweep());
            let _ = reply.send(result);
        }
    })
    .map(|worker| worker.with_gas_spent(gas_spent).with_shutdown_sweep(sweep))
}

enum Input {
    Command(Box<WorkerCommand>),
    /// A send returned; its receipt may be ready to apply.
    SendDone,
}

/// The strategy's end of the worker's queue.
struct Inbox(Arc<SyncSender<Input>>);

impl CommandQueue for Inbox {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        self.0
            .try_send(Input::Command(Box::new(command)))
            .map_err(|error| match error {
                TrySendError::Full(_) => QueueError::Full,
                TrySendError::Disconnected(_) => QueueError::Disconnected,
            })
    }
}

struct Worker<V> {
    name: &'static str,
    venue: V,
    settings: LiveSettings,
    output: WorkerOutput,
    untimed: UntimedRequests,
    poll_failures: u32,
    fatal_sweep: Option<SweepResult>,
}

impl<V: PolledVenue> Worker<V> {
    fn run(&mut self, inputs: Receiver<Input>) {
        let mut next_poll = Instant::now();
        loop {
            let wait = next_poll.saturating_duration_since(Instant::now());
            match inputs.recv_timeout(wait) {
                Err(RecvTimeoutError::Disconnected) => return,
                Ok(Input::Command(command)) => self.handle(*command),
                Ok(Input::SendDone) => next_poll = Instant::now(),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if Instant::now() >= next_poll {
                self.poll();
                let interval = if self.venue.behind() {
                    CATCH_UP_INTERVAL.min(self.settings.poll_interval)
                } else {
                    self.settings.poll_interval
                };
                next_poll = Instant::now() + interval;
            }
        }
    }

    /// Latch the venue unhealthy, then sweep the account's resting orders.
    /// The strategy no longer sends this venue anything, so nothing else
    /// would cancel them.
    fn stop(&mut self, fatal: ExecutionError) {
        self.output.stop(fatal);
        let result = self.sweep();
        if let Ok(Some(cancels)) = &result {
            eprintln!(
                "{} swept its resting orders after its fatal error ({cancels} cancels)",
                self.name
            );
        }
        self.fatal_sweep = Some(result);
    }

    /// The venue's last sweep of its resting orders. Nothing tries again.
    fn sweep(&mut self) -> SweepResult {
        let result = self.venue.sweep_after_fatal();
        if let Err(error) = &result {
            crate::events::order_left_resting(self.name, error);
        }
        result
    }

    fn report_timings(&mut self) {
        for timed in self.venue.take_action_timings() {
            self.untimed.timed(&self.output, timed);
        }
    }

    /// Time a request answered without a send, so the strategy writes its
    /// action record.
    fn answered_locally(&mut self, command: &WorkerCommand) {
        for internal_order_id in command.internal_order_ids() {
            self.untimed.not_sent(&self.output, internal_order_id);
        }
    }

    fn handle(&mut self, command: WorkerCommand) {
        self.handle_received(command, now_timestamp_ns());
    }

    /// Handle `command`, which the worker took from the strategy at `received`.
    fn handle_received(&mut self, command: WorkerCommand, received: Timestamp) {
        if let WorkerCommand::CancelAll(cancels) = command {
            if !self.venue.supports_native_cancel_all() {
                for cancel in cancels {
                    self.handle_received(WorkerCommand::Cancel(cancel), received);
                }
                return;
            }
            for cancel in &cancels {
                self.untimed
                    .take_id(cancel.internal_order_id.clone(), received);
            }
            if self.output.is_stopped() {
                for cancel in &cancels {
                    self.answered_locally(&WorkerCommand::Cancel(cancel.clone()));
                }
                return;
            }
            if let Err(err) = self.venue.cancel_all(cancels.clone()) {
                if let Err(fatal) = self.venue.check_health() {
                    self.stop(fatal);
                } else {
                    for cancel in &cancels {
                        self.output.emit_all(
                            WorkerCommand::Cancel(cancel.clone())
                                .rejected(now_timestamp_ns(), err.error.reject_reason()),
                        );
                    }
                }
                for cancel in &cancels {
                    self.answered_locally(&WorkerCommand::Cancel(cancel.clone()));
                }
            }
            return;
        }
        for internal_order_id in command.internal_order_ids() {
            self.untimed.take_id(internal_order_id.clone(), received);
        }
        if self.output.is_stopped() {
            self.answered_locally(&command);
            return;
        }
        if let WorkerCommand::Replace(request) = &command {
            let replacement = request.replacement();
            // The parent's fill can be confirmed here before the strategy
            // sees it; that is not a problem with the new order.
            if self.venue.has_left_book(&replacement.parent) {
                self.output
                    .emit(replacement.parent_gone(now_timestamp_ns(), None));
                self.answered_locally(&command);
                return;
            }
        }
        let result = match &command {
            WorkerCommand::Submit(request) => self.venue.submit(request.clone()),
            WorkerCommand::Replace(request) => self.venue.replace(request.clone()),
            WorkerCommand::Cancel(request) => self.venue.cancel(request.clone()),
            WorkerCommand::CancelAll(_) => unreachable!("split into cancels above"),
        };
        let Err(reason) = result else {
            return;
        };
        if let Err(fatal) = self.venue.check_health() {
            self.stop(fatal);
        } else {
            self.output
                .emit_all(command.rejected(now_timestamp_ns(), reason.reject_reason()));
        }
        // Nothing was sent either way.
        self.answered_locally(&command);
    }

    fn poll(&mut self) {
        if self.output.is_stopped() {
            // Sends in flight at the fatal still return; time them so their
            // action records are written.
            self.report_timings();
            return;
        }
        let polled = self.venue.try_poll();
        self.report_timings();
        let answered: HashMap<String, Timestamp> =
            self.venue.take_answer_times().into_iter().collect();
        match polled {
            Ok(events) => {
                if !self.venue.poll_waiting() {
                    self.poll_failures = 0;
                }
                // Our own transaction was answered when its receipt arrived,
                // before polling read its block. Another user's, which filled
                // our order, was first seen by this poll.
                let polled_at = now_timestamp_ns();
                self.output.emit_observed(events.into_iter().map(|event| {
                    let observed = event
                        .event
                        .transaction_hash()
                        .and_then(|hash| answered.get(hash).copied())
                        .unwrap_or(polled_at);
                    (event, observed)
                }));
            }
            Err(failure) => {
                self.poll_failures += 1;
                crate::events::order_state_unknown(
                    self.name,
                    format_args!("poll failed ({} in a row): {failure}", self.poll_failures),
                );
                if self.poll_failures >= self.settings.max_consecutive_poll_failures {
                    self.stop(ExecutionError::new(format!(
                        "{} polling failed {} times in a row: {failure}",
                        self.name, self.poll_failures
                    )));
                    return;
                }
            }
        }
        if let Err(fatal) = self.venue.check_health() {
            self.stop(fatal);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::fees::FeeCaps;
    use crate::evm::transport::{
        ChainTransport, LogTopics, MONAD_CHAIN_ID, RpcTransport, RpcTransportConfig,
    };
    use crate::mock_rpc::mock_rpc;
    use monte_core::{ActionLifecycleTimestamps, Side};
    use monte_execution::{
        CancelOrderRequest, OrderEvent, RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
    };
    use serde_json::json;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    const CONTRACT: &str = "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD";
    const TEST_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

    struct TransportVenue {
        transport: RpcTransport,
        sweeps: Arc<AtomicUsize>,
    }

    impl ExecutionVenue for TransportVenue {
        fn submit(&mut self, _request: SubmitOrderRequest) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn cancel(&mut self, _request: CancelOrderRequest) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn replace(&mut self, _request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn poll(&mut self) -> Vec<OrderEvent> {
            Vec::new()
        }
        fn check_health(&mut self) -> Result<(), ExecutionError> {
            self.transport.fault().map_or(Ok(()), Err)
        }
    }

    impl PolledVenue for TransportVenue {
        fn try_poll(&mut self) -> Result<Vec<VenueEvent>, ExecutionError> {
            self.transport.poll().map(|_| Vec::new())
        }
        fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
            Vec::new()
        }
        fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
            self.transport.take_answer_times()
        }
        fn has_left_book(&self, _id: &InternalOrderId) -> bool {
            false
        }
        fn behind(&self) -> bool {
            self.transport.behind()
        }
        fn poll_waiting(&self) -> bool {
            self.transport.poll_waiting()
        }
        fn on_send_done(&mut self, waker: SendWaker) {
            self.transport.on_send_done(waker);
        }
        fn read_off_thread(&mut self) -> Result<(), ExecutionError> {
            self.transport.read_off_thread()
        }
        fn gas_spent(&self) -> GasSpent {
            self.transport.gas_spent()
        }
        fn sweep_after_fatal(&mut self) -> Result<Option<usize>, ExecutionError> {
            self.sweeps.fetch_add(1, Ordering::SeqCst);
            Err(ExecutionError::new("resting-order sweep failed"))
        }
    }

    /// With off-thread reads enabled (as `spawn_live_venue` always does), each
    /// failed RPC poll is preceded by a waiting run that returns `Ok(vec![])`.
    /// That waiting run must not reset `poll_failures`, or sustained RPC errors
    /// would never trip `max_consecutive_poll_failures` and sweep.
    #[test]
    fn off_thread_rpc_errors_reach_max_consecutive_poll_failures_and_sweep() {
        let anchor_hash = format!("0x{:064x}", 0xb009);
        let parent_hash = format!("0x{:064x}", 0xb008);
        let (url, server) = mock_rpc(vec![
            // Startup checks for `connect`.
            (
                "eth_chainId",
                json!({"result": format!("0x{MONAD_CHAIN_ID:x}")}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x0"})),
            ("eth_getTransactionCount", json!({"result": "0x0"})),
            ("eth_blockNumber", json!({"result": "0x9"})),
            (
                "eth_getBlockByNumber",
                json!({"result": {"hash": anchor_hash, "parentHash": parent_hash, "timestamp": "0x64"}}),
            ),
            // First poll runs the throttled outside-sender check once.
            ("eth_getTransactionCount", json!({"result": "0x0"})),
            // Three consecutive failed polls: anchor header read succeeds,
            // eth_blockNumber fails (interleaved with waiting-Ok runs).
            (
                "eth_getBlockByNumber",
                json!({"result": {"hash": anchor_hash, "parentHash": parent_hash, "timestamp": "0x64"}}),
            ),
            (
                "eth_blockNumber",
                json!({"error": {"code": -32000, "message": "rpc down"}}),
            ),
            (
                "eth_getBlockByNumber",
                json!({"result": {"hash": anchor_hash, "parentHash": parent_hash, "timestamp": "0x64"}}),
            ),
            (
                "eth_blockNumber",
                json!({"error": {"code": -32000, "message": "rpc down"}}),
            ),
            (
                "eth_getBlockByNumber",
                json!({"result": {"hash": anchor_hash, "parentHash": parent_hash, "timestamp": "0x64"}}),
            ),
            (
                "eth_blockNumber",
                json!({"error": {"code": -32000, "message": "rpc down"}}),
            ),
        ]);
        let transport = RpcTransport::connect(
            "Test",
            MONAD_CHAIN_ID,
            RpcTransportConfig {
                rpc_url: url,
                private_key_hex: TEST_KEY.into(),
                fees: FeeCaps::fixed(10, 1),
                pending_timeout: Duration::from_secs(60),
            },
            CONTRACT.into(),
            |_| Ok(LogTopics(Vec::new())),
        )
        .unwrap();
        let recording = crate::events::recording::Recording::start();
        let sweeps = Arc::new(AtomicUsize::new(0));
        let venue = TransportVenue {
            transport,
            sweeps: sweeps.clone(),
        };
        let mut worker = spawn_live_venue(
            "Test",
            "test-evm-oe",
            venue,
            LiveSettings {
                poll_interval: Duration::from_millis(5),
                max_consecutive_poll_failures: 3,
            },
        )
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while worker.check_health().is_ok() {
            assert!(
                Instant::now() < deadline,
                "worker did not stop after 3 consecutive off-thread poll failures"
            );
            thread::sleep(Duration::from_millis(5));
        }
        let error = worker.check_health().unwrap_err();
        assert!(
            error.message().contains("failed 3 times in a row"),
            "{error}"
        );
        while sweeps.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "fatal sweep did not run");
            thread::sleep(Duration::from_millis(5));
        }
        // Shutdown can request a sweep after the worker has already gone
        // fatal. Its original failure must surface without a second attempt.
        let error = worker.sweep_after_shutdown().unwrap_err();
        assert_eq!(error.message(), "resting-order sweep failed");
        assert_eq!(sweeps.load(Ordering::SeqCst), 1);
        assert_eq!(left_resting(&recording), 1, "logged once, not per request");
        drop(worker);
        server.join().unwrap();
    }

    fn left_resting(recording: &crate::events::recording::Recording) -> usize {
        let mut events = recording.take();
        events.retain(|event| event["event"] == "strategy.order.left_resting");
        events.len()
    }

    /// A healthy venue sweeps too, if orders are open when the grace ends.
    #[test]
    fn a_failed_sweep_without_a_fatal_error_is_logged() {
        let recording = crate::events::recording::Recording::start();
        let venue = ScriptedVenue {
            sweep_error: Some("rpc down"),
            ..Default::default()
        };
        let settings = LiveSettings {
            poll_interval: Duration::from_millis(5),
            max_consecutive_poll_failures: 2,
        };
        let mut worker = spawn_live_venue("Test", "test-sweep", venue, settings).unwrap();
        worker.sweep_after_shutdown().unwrap_err();
        drop(worker);
        assert_eq!(left_resting(&recording), 1);
    }

    struct ScriptedPoll {
        result: Result<Vec<VenueEvent>, ExecutionError>,
        behind: bool,
        waiting: bool,
    }

    #[derive(Default)]
    struct ScriptedVenue {
        polls: VecDeque<ScriptedPoll>,
        polls_run: Arc<AtomicUsize>,
        behind: bool,
        waiting: bool,
        timings: Vec<TimedActionLifecycle>,
        sweep_error: Option<&'static str>,
    }

    impl ExecutionVenue for ScriptedVenue {
        fn submit(&mut self, _request: SubmitOrderRequest) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
            // Signing takes time, which the next cancel waits for.
            thread::sleep(Duration::from_millis(1));
            self.timings.push(TimedActionLifecycle::new(
                request.internal_order_id,
                ActionLifecycleTimestamps {
                    send_start_ts: Some(now_timestamp_ns()),
                    ..Default::default()
                },
            ));
            Ok(())
        }
        fn replace(&mut self, _request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn poll(&mut self) -> Vec<OrderEvent> {
            Vec::new()
        }
        fn check_health(&mut self) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    impl PolledVenue for ScriptedVenue {
        fn try_poll(&mut self) -> Result<Vec<VenueEvent>, ExecutionError> {
            self.polls_run.fetch_add(1, Ordering::SeqCst);
            let next = self.polls.pop_front().unwrap_or(ScriptedPoll {
                result: Ok(Vec::new()),
                behind: false,
                waiting: true,
            });
            self.behind = next.behind;
            self.waiting = next.waiting;
            next.result
        }
        fn take_action_timings(&mut self) -> Vec<TimedActionLifecycle> {
            std::mem::take(&mut self.timings)
        }
        fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
            Vec::new()
        }
        fn has_left_book(&self, _id: &InternalOrderId) -> bool {
            false
        }
        fn behind(&self) -> bool {
            self.behind
        }
        fn poll_waiting(&self) -> bool {
            self.waiting
        }
        fn on_send_done(&mut self, _waker: SendWaker) {}
        fn read_off_thread(&mut self) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn gas_spent(&self) -> GasSpent {
            GasSpent::default()
        }
        fn sweep_after_fatal(&mut self) -> Result<Option<usize>, ExecutionError> {
            self.sweep_error
                .map_or(Ok(None), |error| Err(ExecutionError::new(error)))
        }
    }

    fn local_reject(id: &str) -> VenueEvent {
        VenueEvent::local(OrderEvent::Rejected {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(id),
            reason: RejectReason::NotSent("refused".into()),
            transaction_hash: None,
        })
    }

    /// Even if a waiting poll emits non-chain events (such as local API
    /// refusals), it must still emit them without resetting the chain poll
    /// failure streak.
    #[test]
    fn waiting_poll_with_events_does_not_reset_failure_streak() {
        let venue = ScriptedVenue {
            polls: VecDeque::from([
                ScriptedPoll {
                    result: Err(ExecutionError::new("rpc fail 1")),
                    behind: false,
                    waiting: false,
                },
                ScriptedPoll {
                    result: Ok(vec![local_reject("o1")]),
                    behind: true,
                    waiting: true,
                },
                ScriptedPoll {
                    result: Err(ExecutionError::new("rpc fail 2")),
                    behind: false,
                    waiting: false,
                },
            ]),
            polls_run: Arc::new(AtomicUsize::new(0)),
            behind: false,
            waiting: false,
            timings: Vec::new(),
            sweep_error: None,
        };
        let mut worker = spawn_live_venue(
            "Test",
            "test-waiting-events",
            venue,
            LiveSettings {
                poll_interval: Duration::from_millis(5),
                max_consecutive_poll_failures: 2,
            },
        )
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut events = Vec::new();
        while worker.check_health().is_ok() {
            events.extend(worker.poll());
            assert!(Instant::now() < deadline, "worker did not stop");
            thread::sleep(Duration::from_millis(2));
        }
        events.extend(worker.poll());
        assert_eq!(
            events.len(),
            1,
            "local event from waiting poll must still be emitted"
        );
        let error = worker.check_health().unwrap_err();
        assert!(
            error.message().contains("failed 2 times in a row"),
            "{error}"
        );
    }

    /// A completed empty poll that is still catching up (`behind() == true`,
    /// `poll_waiting() == false`) genuinely succeeded and must reset the
    /// consecutive failure counter.
    #[test]
    fn completed_behind_poll_resets_failure_streak() {
        let polls_run = Arc::new(AtomicUsize::new(0));
        let venue = ScriptedVenue {
            polls: VecDeque::from([
                ScriptedPoll {
                    result: Err(ExecutionError::new("rpc fail 1")),
                    behind: false,
                    waiting: false,
                },
                ScriptedPoll {
                    result: Ok(Vec::new()),
                    behind: true,
                    waiting: false,
                },
                ScriptedPoll {
                    result: Err(ExecutionError::new("rpc fail 2")),
                    behind: false,
                    waiting: false,
                },
            ]),
            polls_run: polls_run.clone(),
            behind: false,
            waiting: false,
            timings: Vec::new(),
            sweep_error: None,
        };
        let mut worker = spawn_live_venue(
            "Test",
            "test-behind-reset",
            venue,
            LiveSettings {
                poll_interval: Duration::from_millis(5),
                max_consecutive_poll_failures: 2,
            },
        )
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while polls_run.load(Ordering::SeqCst) < 4 {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for scripted polls to run (ran {})",
                polls_run.load(Ordering::SeqCst)
            );
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            worker.check_health().is_ok(),
            "completed catch-up poll should have reset the failure streak"
        );
    }

    /// A venue without a native cancel-all sends its cancels one at a time.
    /// The worker took them all at once, so they share a `worker_receive_ts`.
    #[test]
    fn split_cancel_all_shares_one_worker_receive_ts() {
        let mut worker = spawn_live_venue(
            "Test",
            "test-split-cancels",
            ScriptedVenue::default(),
            LiveSettings {
                poll_interval: Duration::from_millis(5),
                max_consecutive_poll_failures: 2,
            },
        )
        .unwrap();
        let cancels = ["a", "b", "c"].map(|id| CancelOrderRequest {
            timestamp: 1,
            internal_order_id: id.into(),
            venue_order_id: None,
            actor_id: "test".into(),
            instrument: "TEST.MONUSDC".into(),
            side: Side::Buy,
        });
        worker.cancel_all(cancels.into()).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut timings = Vec::new();
        while timings.len() < 3 {
            timings.extend(worker.poll_action_lifecycle_timestamps());
            assert!(Instant::now() < deadline, "cancels were not timed");
            thread::sleep(Duration::from_millis(1));
        }
        let received = timings[0].timing.worker_receive_ts.expect("received");
        for timed in &timings {
            assert_eq!(timed.timing.worker_receive_ts, Some(received));
            assert!(received <= timed.timing.send_start_ts.unwrap());
        }
    }
}
