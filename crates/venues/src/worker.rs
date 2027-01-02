//! Order entry off the strategy thread, shared by every venue whose I/O blocks
//! (Crystal's RPC) or runs async (HelloTrade's websocket).
//!
//! The venue's own client runs on a worker thread. [`WorkerVenue`] is the
//! strategy's side: it only enqueues requests and drains events, so the
//! strategy never waits on the network. The worker reports order events as
//! they arrive, when each request went out, and, at most once, a fatal error
//! that latches the venue unhealthy. Every report wakes the live loop
//! (`live_wake`), so it is taken without waiting for market data, and each
//! event carries when the worker had it as its `answer_observed_ts`.
//!
//! The strategy holds each action record until the worker times its request,
//! so the record carries the send times. A worker must therefore time every
//! request, including one nothing is sent for, or its record is never
//! written; [`UntimedRequests`] keeps that account for a worker that queues
//! requests before sending them.

use crate::evm::gas_spent::GasSpent;
use monte_core::{
    ActionLifecycleTimestamps, InternalOrderId, ResponseLifecycleTimestamps, Timestamp,
};
use monte_execution::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, FundingPayment, OrderEvent,
    RejectReason, ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle, TimedOrderEvent,
    VenueTime, live_wake,
};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Requests queued ahead of the worker; a full queue is an error, never a block.
pub(crate) const COMMAND_CAPACITY: usize = 1024;

/// A request for the worker. Dropping the [`WorkerVenue`] closes the queue,
/// which tells the worker to stop.
pub(crate) enum WorkerCommand {
    Submit(SubmitOrderRequest),
    Replace(ReplaceOrderRequest),
    Cancel(CancelOrderRequest),
    /// A graceful shutdown's cancels for one instrument, for the venue's
    /// cancel-all. A venue without one handles each as a [`Self::Cancel`].
    CancelAll(Vec<CancelOrderRequest>),
}

impl WorkerCommand {
    /// The orders the strategy's action records for this request are keyed
    /// by: for a replace, the new order.
    pub(crate) fn internal_order_ids(&self) -> Vec<&InternalOrderId> {
        match self {
            Self::Submit(request) => vec![&request.internal_order_id],
            Self::Replace(request) => vec![&request.submit.internal_order_id],
            Self::Cancel(request) => vec![&request.internal_order_id],
            Self::CancelAll(requests) => requests
                .iter()
                .map(|request| &request.internal_order_id)
                .collect(),
        }
    }

    /// The events the order manager expects when the venue refuses this
    /// request before sending it. A refused replace leaves the parent resting
    /// and rejects the new order.
    pub(crate) fn rejected(&self, timestamp: Timestamp, reason: RejectReason) -> Vec<OrderEvent> {
        match self {
            Self::Submit(request) => vec![OrderEvent::Rejected {
                timestamp,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }],
            Self::Replace(request) => request
                .replacement()
                .rejected(timestamp, reason, None)
                .into(),
            Self::Cancel(request) => vec![OrderEvent::CancelRejected {
                timestamp,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }],
            Self::CancelAll(requests) => requests
                .iter()
                .map(|request| OrderEvent::CancelRejected {
                    timestamp,
                    internal_order_id: request.internal_order_id.clone(),
                    reason: reason.clone(),
                    transaction_hash: None,
                })
                .collect(),
        }
    }
}

/// The events the order manager expects when a venue refuses a flattened
/// [`monte_execution::OrderRequest`] before sending it.
pub(crate) fn reject_order_request(
    request: &monte_execution::OrderRequest,
    timestamp: Timestamp,
    reason: RejectReason,
) -> Vec<OrderEvent> {
    match request {
        monte_execution::OrderRequest::Submit(req) => vec![OrderEvent::Rejected {
            timestamp,
            internal_order_id: req.internal_order_id.clone(),
            reason,
            transaction_hash: None,
        }],
        monte_execution::OrderRequest::Cancel(req) => vec![OrderEvent::CancelRejected {
            timestamp,
            internal_order_id: req.internal_order_id.clone(),
            reason,
            transaction_hash: None,
        }],
        monte_execution::OrderRequest::Replace(req) => {
            req.replacement().rejected(timestamp, reason, None).into()
        }
    }
}

pub(crate) enum QueueError {
    Full,
    Disconnected,
}

/// The worker's inbound queue, as the strategy thread fills it: a std channel
/// for a blocking worker, a tokio channel for an async one.
pub(crate) trait CommandQueue: Send {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError>;
}

impl CommandQueue for SyncSender<WorkerCommand> {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        self.try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => QueueError::Full,
            TrySendError::Disconnected(_) => QueueError::Disconnected,
        })
    }
}

impl CommandQueue for tokio::sync::mpsc::Sender<WorkerCommand> {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        use tokio::sync::mpsc::error::TrySendError;
        self.try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => QueueError::Full,
            TrySendError::Closed(_) => QueueError::Disconnected,
        })
    }
}

/// An order event and the venue's own time for it, where the venue gave
/// one: the time in its message off chain, the block's time on chain. It
/// becomes the response's `venue_ts`, which never holds our clock. An event
/// built from a plain `OrderEvent` has none: a local refusal, a lost
/// connection, a state read back over REST without a time.
#[derive(Clone, Debug, PartialEq)]
pub struct VenueEvent {
    pub event: OrderEvent,
    pub venue_ts: Option<Timestamp>,
    /// The venue's time for the event comes later, as a [`VenueTime`] the
    /// worker reports with [`WorkerOutput::venue_time`].
    pub venue_ts_follows: bool,
}

impl VenueEvent {
    /// `event`, whose timestamp is the venue's own time.
    pub fn venue(event: OrderEvent) -> Self {
        let venue_ts = Some(event.timestamp());
        Self {
            event,
            venue_ts,
            venue_ts_follows: false,
        }
    }

    /// `event`, stamped with our clock: the venue gave no time for it.
    pub fn local(event: OrderEvent) -> Self {
        Self {
            event,
            venue_ts: None,
            venue_ts_follows: false,
        }
    }

    /// `event`, stamped with our clock, whose venue time the venue sends in
    /// a later message: the worker owes a [`VenueTime`] for it.
    pub fn venue_time_follows(event: OrderEvent) -> Self {
        Self {
            event,
            venue_ts: None,
            venue_ts_follows: true,
        }
    }
}

impl From<OrderEvent> for VenueEvent {
    fn from(event: OrderEvent) -> Self {
        Self::local(event)
    }
}

/// When the venue did something: its own time, where its message gave one,
/// or else ours when the message came. Only the venue's goes into a
/// response's `venue_ts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stamp {
    Venue(Timestamp),
    Local(Timestamp),
}

impl Stamp {
    /// The venue's time in milliseconds, `ms`, or ours, `now`, if it gave
    /// none.
    pub(crate) fn from_ms(ms: Option<u64>, now: Timestamp) -> Self {
        ms.filter(|&ms| ms > 0)
            .map_or(Self::Local(now), |ms| Self::Venue(ms * 1_000_000))
    }

    /// The venue's time in microseconds, `us`, or ours, `now`, if it gave
    /// none.
    pub(crate) fn from_us(us: Option<u64>, now: Timestamp) -> Self {
        us.filter(|&us| us > 0)
            .map_or(Self::Local(now), |us| Self::Venue(us * 1_000))
    }

    pub(crate) fn timestamp(self) -> Timestamp {
        match self {
            Self::Venue(timestamp) | Self::Local(timestamp) => timestamp,
        }
    }

    /// `event`, stamped with this time, as a [`VenueEvent`].
    pub(crate) fn event(self, event: OrderEvent) -> VenueEvent {
        match self {
            Self::Venue(_) => VenueEvent::venue(event),
            Self::Local(_) => VenueEvent::local(event),
        }
    }
}

/// What a worker reports back to the strategy thread.
pub(crate) struct WorkerOutput {
    pub(crate) recovery: crate::recovery::Observer,
    events: Sender<TimedOrderEvent>,
    timings: Sender<TimedActionLifecycle>,
    venue_times: Sender<VenueTime>,
    funding: Sender<FundingPayment>,
    fatal: Sender<ExecutionError>,
    stopped: bool,
}

impl WorkerOutput {
    #[cfg(test)]
    pub(crate) fn capture_events() -> (Self, Receiver<TimedOrderEvent>) {
        let (events, rx) = mpsc::channel();
        let output = Self {
            recovery: Default::default(),
            events,
            timings: mpsc::channel().0,
            venue_times: mpsc::channel().0,
            funding: mpsc::channel().0,
            fatal: mpsc::channel().0,
            stopped: false,
        };
        (output, rx)
    }

    /// Report `event`, stamped with now as the moment the venue's answer was
    /// seen: a sync send's return, a log poll's find, an API reply. A plain
    /// `OrderEvent` carries no venue time; see [`VenueEvent`].
    pub(crate) fn emit(&self, event: impl Into<VenueEvent>) {
        self.send_event(event.into(), now_timestamp_ns());
        live_wake::wake();
    }

    /// Report `events`, all seen now, with one wake.
    pub(crate) fn emit_all<E: Into<VenueEvent>>(&self, events: impl IntoIterator<Item = E>) {
        let observed = now_timestamp_ns();
        for event in events {
            self.send_event(event.into(), observed);
        }
        live_wake::wake();
    }

    /// Report a batch whose events may have been observed on different reads.
    pub(crate) fn emit_observed(&self, events: impl IntoIterator<Item = (VenueEvent, Timestamp)>) {
        for (event, observed) in events {
            self.send_event(event, observed);
        }
        live_wake::wake();
    }

    fn send_event(&self, event: VenueEvent, observed: Timestamp) {
        self.recovery.record(&event.event);
        let timing = ResponseLifecycleTimestamps {
            answer_observed_ts: Some(observed),
            venue_ts: event.venue_ts,
            ..ResponseLifecycleTimestamps::default()
        };
        let _ = self.events.send(TimedOrderEvent {
            event: event.event,
            timing,
            venue_ts_follows: event.venue_ts_follows,
        });
    }

    /// Report the venue's time for a response reported with
    /// `venue_ts_follows`, or `None` once none will come. Each such
    /// response gets exactly one, before any later event of its order.
    pub(crate) fn venue_time(
        &self,
        internal_order_id: InternalOrderId,
        venue_ts: Option<Timestamp>,
    ) {
        let _ = self.venue_times.send(VenueTime {
            internal_order_id,
            venue_ts,
        });
        live_wake::wake();
    }

    /// Report funding the venue settled, each payment once.
    pub(crate) fn funding(&self, payment: FundingPayment) {
        let _ = self.funding.send(payment);
        live_wake::wake();
    }

    /// Report when the request for `internal_order_id` went out. Every
    /// request must be timed, one answered without a send with default
    /// timing, or its action record is never written.
    pub(crate) fn time(
        &self,
        internal_order_id: InternalOrderId,
        timing: ActionLifecycleTimestamps,
    ) {
        let _ = self
            .timings
            .send(TimedActionLifecycle::new(internal_order_id, timing));
        // A deferred action record is written when its timing is taken.
        live_wake::wake();
    }

    /// Time `command`'s requests, answered without a send.
    pub(crate) fn answered_locally(&self, command: &WorkerCommand) {
        for internal_order_id in command.internal_order_ids() {
            self.time(
                internal_order_id.clone(),
                ActionLifecycleTimestamps::default(),
            );
        }
    }

    /// Report `fatal` and stop acting on requests. Only the first is reported.
    pub(crate) fn stop(&mut self, fatal: ExecutionError) {
        if !self.stopped {
            self.stopped = true;
            let _ = self.fatal.send(fatal);
            live_wake::wake();
        }
    }

    // Cleanup can fail independently after the session has already stopped.
    pub(crate) fn cleanup_failed(&mut self, error: ExecutionError) {
        if self.stopped {
            let _ = self.fatal.send(error);
        } else {
            self.stop(error);
        }
    }

    /// Set once a fatal is reported; the worker then only drains commands.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped
    }
}

/// The requests a worker has taken but not timed, one entry each, oldest
/// first: those it has queued to send, and when it took each. Each is timed
/// when it goes out, or with default timing as soon as nothing will be sent
/// for it.
#[derive(Default)]
pub(crate) struct UntimedRequests {
    untimed: Vec<(InternalOrderId, Timestamp)>,
}

impl UntimedRequests {
    /// Account for `command`'s requests, taken from the strategy now. Call it
    /// before any work on them, which belongs after their `worker_receive_ts`.
    pub(crate) fn take(&mut self, command: &WorkerCommand) {
        let received = now_timestamp_ns();
        for internal_order_id in command.internal_order_ids() {
            self.take_id(internal_order_id.clone(), received);
        }
    }

    /// Account for a single request ID taken from the strategy at `received`.
    pub(crate) fn take_id(&mut self, internal_order_id: InternalOrderId, received: Timestamp) {
        self.untimed.push((internal_order_id, received));
    }

    /// When the oldest request for `internal_order_id` was taken, no longer
    /// accounting for it. `None` for one not taken.
    fn remove(&mut self, internal_order_id: &InternalOrderId) -> Option<Timestamp> {
        let at = self
            .untimed
            .iter()
            .position(|(id, _)| id == internal_order_id)?;
        Some(self.untimed.remove(at).1)
    }

    /// Report a send its venue timed, adding when the request was taken.
    pub(crate) fn timed(&mut self, output: &WorkerOutput, sent: TimedActionLifecycle) {
        let timing = ActionLifecycleTimestamps {
            worker_receive_ts: self.remove(&sent.internal_order_id),
            ..sent.timing
        };
        output.time(sent.internal_order_id, timing);
    }

    /// Time a single previously taken request with default timing when nothing
    /// was sent for it (e.g. signing failed before the network write).
    pub(crate) fn not_sent(&mut self, output: &WorkerOutput, internal_order_id: &InternalOrderId) {
        if self.remove(internal_order_id).is_none() {
            return;
        }
        output.time(
            internal_order_id.clone(),
            ActionLifecycleTimestamps::default(),
        );
    }

    /// Time the requests a send carried, oldest first: it started at
    /// `started`, and we finished writing it at `done`. `done` is `None` when
    /// the write failed, or when nothing measures it, as with an HTTP client
    /// that returns only with the response; never pass the response's time.
    /// An ID not taken, such as a replace's cancel of its old order, is
    /// skipped.
    pub(crate) fn sent<'a>(
        &mut self,
        output: &WorkerOutput,
        requests: impl IntoIterator<Item = &'a InternalOrderId>,
        started: Timestamp,
        done: Option<Timestamp>,
    ) {
        for internal_order_id in requests {
            let Some(received) = self.remove(internal_order_id) else {
                continue;
            };
            output.time(
                internal_order_id.clone(),
                ActionLifecycleTimestamps {
                    worker_receive_ts: Some(received),
                    send_start_ts: Some(started),
                    send_done_ts: done,
                    ..ActionLifecycleTimestamps::default()
                },
            );
        }
    }

    /// Time with default timing every request `is_queued` says nothing will
    /// be sent for: refused, already covered by a request sent, or settled
    /// before it went out.
    pub(crate) fn settle(
        &mut self,
        output: &WorkerOutput,
        is_queued: impl Fn(&InternalOrderId) -> bool,
    ) {
        if self.untimed.is_empty() {
            return;
        }
        let (queued, unsent): (Vec<_>, Vec<_>) = std::mem::take(&mut self.untimed)
            .into_iter()
            .partition(|(internal_order_id, _)| is_queued(internal_order_id));
        self.untimed = queued;
        for (internal_order_id, _) in unsent {
            output.time(internal_order_id, ActionLifecycleTimestamps::default());
        }
    }

    /// Time every request still untimed with default timing: the worker is
    /// stopping and will send none of them.
    pub(crate) fn drain(&mut self, output: &WorkerOutput) {
        self.settle(output, |_| false);
    }
}

pub(crate) type SweepResult = Result<Option<usize>, ExecutionError>;

/// A venue whose client runs on its own thread. See the module docs.
pub struct WorkerVenue {
    name: &'static str,
    /// Closed on drop or when requesting the final sweep.
    commands: Option<Box<dyn CommandQueue>>,
    /// Post-shutdown sweep hook, run once if shutdown leaves orders unresolved.
    shutdown_sweep: Option<Sender<Sender<SweepResult>>>,
    // Local refusals share the worker's queues so both poll methods see them in order.
    local_events: Sender<TimedOrderEvent>,
    local_timings: Sender<TimedActionLifecycle>,
    events: Receiver<TimedOrderEvent>,
    timings: Receiver<TimedActionLifecycle>,
    venue_times: Receiver<VenueTime>,
    funding: Receiver<FundingPayment>,
    fatal: Receiver<ExecutionError>,
    health: Option<ExecutionError>,
    verify_shutdown: bool,
    /// What the worker's sends have spent on gas; zero on a venue without gas.
    gas_spent: GasSpent,
    worker: Option<JoinHandle<()>>,
}

impl WorkerVenue {
    /// Start `run` on a thread named `thread_name`. `commands` is the sending
    /// half of the queue `run` reads from; `name` labels errors and logs.
    pub(crate) fn spawn(
        name: &'static str,
        thread_name: &str,
        commands: impl CommandQueue + 'static,
        run: impl FnOnce(WorkerOutput) + Send + 'static,
    ) -> Result<Self, ExecutionError> {
        let (event_tx, events) = mpsc::channel();
        let (timing_tx, timings) = mpsc::channel();
        let (venue_time_tx, venue_times) = mpsc::channel();
        let (funding_tx, funding) = mpsc::channel();
        let (fatal_tx, fatal) = mpsc::channel();
        let output = WorkerOutput {
            recovery: Default::default(),
            events: event_tx.clone(),
            timings: timing_tx.clone(),
            venue_times: venue_time_tx,
            funding: funding_tx,
            fatal: fatal_tx,
            stopped: false,
        };
        // Let a test that records events see those its worker logs.
        #[cfg(test)]
        let run = {
            let log = tracing::dispatcher::get_default(Clone::clone);
            move |output| tracing::dispatcher::with_default(&log, || run(output))
        };
        let worker = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || run(output))
            .map_err(|_| ExecutionError::new(format!("cannot start the {name} venue thread")))?;
        Ok(Self {
            name,
            commands: Some(Box::new(commands)),
            shutdown_sweep: None,
            local_events: event_tx,
            local_timings: timing_tx,
            events,
            timings,
            venue_times,
            funding,
            fatal,
            health: None,
            verify_shutdown: false,
            gas_spent: GasSpent::default(),
            worker: Some(worker),
        })
    }

    pub(crate) fn with_verified_shutdown(mut self) -> Self {
        self.verify_shutdown = true;
        self
    }

    /// Start the final sweep for workers that report cleanup results.
    /// Multi-venue shutdown signals every such worker before joining any.
    pub fn request_verified_shutdown(&mut self) {
        if self.verify_shutdown {
            self.commands = None;
        }
    }

    /// Stop accepting commands and wait for the session's final account sweep.
    pub fn verify_shutdown(&mut self) -> Result<(), ExecutionError> {
        if !self.verify_shutdown {
            return Ok(());
        }
        self.request_verified_shutdown();
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| ExecutionError::new("venue worker panicked during shutdown"))?;
        }
        // The session fault may already have been observed by check_health.
        // Joining guarantees any subsequent sweep failure is available too.
        for error in self.fatal.try_iter() {
            self.health = Some(match self.health.take() {
                Some(initial) => ExecutionError::new(format!("{initial}; {error}")),
                None => error,
            });
        }
        self.check_health()
    }

    /// Report `gas_spent`, which the worker's sends add to.
    pub(crate) fn with_gas_spent(mut self, gas_spent: GasSpent) -> Self {
        self.gas_spent = gas_spent;
        self
    }

    pub(crate) fn with_shutdown_sweep(mut self, sweep: Sender<Sender<SweepResult>>) -> Self {
        self.shutdown_sweep = Some(sweep);
        self
    }

    /// Request the final sweep once. Bound the wait before other venues get
    /// their turn. Drop still joins the worker while it may be signing.
    pub fn sweep_after_shutdown(&mut self) -> SweepResult {
        self.request_sweep(Duration::from_secs(60))
    }

    fn request_sweep(&mut self, timeout: Duration) -> SweepResult {
        let Some(sweep) = self.shutdown_sweep.take() else {
            return Ok(None);
        };
        // Publish the request separately before closing the command queue.
        // Even a full queue can then drain in order before the worker sweeps.
        let (reply, result) = mpsc::channel();
        sweep
            .send(reply)
            .map_err(|_| self.error("worker stopped before shutdown sweep"))?;
        self.commands = None;
        result.recv_timeout(timeout).map_err(|error| match error {
            mpsc::RecvTimeoutError::Timeout => self.error(&format!(
                "worker shutdown sweep timed out after {timeout:?}"
            )),
            mpsc::RecvTimeoutError::Disconnected => {
                self.error("worker exited during shutdown sweep")
            }
        })?
    }

    /// What the worker's sends have spent on gas so far.
    pub fn gas_spent(&self) -> &GasSpent {
        &self.gas_spent
    }

    /// The venue's name, e.g. `Crystal`.
    pub fn name(&self) -> &'static str {
        self.name
    }

    fn enqueue(&mut self, command: WorkerCommand) -> Result<(), ExecutionError> {
        self.check_health()?;
        let Some(commands) = &self.commands else {
            return Err(self.error("venue thread has stopped"));
        };
        let submit = match &command {
            WorkerCommand::Submit(request) => Some(request),
            WorkerCommand::Replace(request) => Some(&request.submit),
            WorkerCommand::Cancel(_) | WorkerCommand::CancelAll(_) => None,
        };
        if let Some(request) = submit
            && let Err(error) = request.validate_post_only()
        {
            // Report a local refusal just like the worker, including the unsent
            // action timing and the parent's rollback for a replacement.
            let now = now_timestamp_ns();
            let _ = self.local_timings.send(TimedActionLifecycle::new(
                request.internal_order_id.clone(),
                ActionLifecycleTimestamps::default(),
            ));
            let reason = RejectReason::InvalidOrder(error.message().to_owned());
            for event in command.rejected(now, reason) {
                let _ = self.local_events.send(TimedOrderEvent::new(
                    event,
                    ResponseLifecycleTimestamps {
                        answer_observed_ts: Some(now),
                        ..ResponseLifecycleTimestamps::default()
                    },
                ));
            }
            live_wake::wake();
            return Ok(());
        }
        commands.try_push(command).map_err(|error| match error {
            QueueError::Full => self.error("request queue is full"),
            QueueError::Disconnected => self.error("venue thread has stopped"),
        })
    }

    fn error(&self, message: &str) -> ExecutionError {
        ExecutionError::new(format!("{} {message}", self.name))
    }
}

impl ExecutionVenue for WorkerVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue(WorkerCommand::Submit(request))
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue(WorkerCommand::Replace(request))
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue(WorkerCommand::Cancel(request))
    }

    /// One command, so the worker can send the venue's cancel-all; a worker
    /// whose venue has none sends each cancel.
    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        if cancels.is_empty() {
            return Ok(());
        }
        self.enqueue(WorkerCommand::CancelAll(cancels))
            .map_err(BatchSendError::from)
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.try_iter().map(|timed| timed.event).collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.events.try_iter().collect()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        true
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.timings.try_iter().collect()
    }

    fn poll_venue_times(&mut self) -> Vec<VenueTime> {
        self.venue_times.try_iter().collect()
    }

    fn poll_funding(&mut self) -> Vec<FundingPayment> {
        self.funding.try_iter().collect()
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        if self.health.is_none() {
            self.health = match self.fatal.try_recv() {
                Ok(error) => Some(error),
                // A worker reports why it stops. Without a report, a thread
                // gone while it can still be sent requests has panicked.
                Err(mpsc::TryRecvError::Disconnected) if self.commands.is_some() => {
                    Some(self.error("venue thread exited unexpectedly"))
                }
                Err(_) => None,
            };
        }
        self.health.clone().map_or(Ok(()), Err)
    }
}

impl Drop for WorkerVenue {
    fn drop(&mut self) {
        self.commands = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(crate) fn now_timestamp_ns() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
#[track_caller]
pub(crate) fn wait_for_events(
    venue: &mut impl ExecutionVenue,
    mut done: impl FnMut(&[OrderEvent]) -> bool,
) -> Vec<OrderEvent> {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut events = Vec::new();
    while std::time::Instant::now() < deadline {
        events.extend(venue.poll());
        if done(&events) {
            return events;
        }
        thread::sleep(Duration::from_millis(2));
    }
    panic!("timed out; events so far: {events:?}");
}

/// Whether a venue measures when it finished writing a request.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteTime {
    /// A websocket write returns once it is done.
    Measured,
    /// An HTTP or gRPC client returns only with the response.
    Unmeasured,
}

/// Wait for `count` action timings from a venue that sends over a websocket,
/// and say for each whose it is and whether it was sent: with when the worker
/// took it, a later start and a later end of the write, or with none of them.
/// Part of a send fails the test.
#[cfg(test)]
pub(crate) fn wait_for_timings(
    venue: &mut impl ExecutionVenue,
    count: usize,
) -> Vec<(String, bool)> {
    wait_for_send_timings(venue, count, WriteTime::Measured)
}

/// [`wait_for_timings`], for a venue whose sends have the given `write` time.
/// An unmeasured one must be left empty.
#[cfg(test)]
pub(crate) fn wait_for_send_timings(
    venue: &mut impl ExecutionVenue,
    count: usize,
    write: WriteTime,
) -> Vec<(String, bool)> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut timings = Vec::new();
    while timings.len() < count {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out; timings so far: {timings:?}"
        );
        timings.extend(venue.poll_action_lifecycle_timestamps());
        thread::sleep(std::time::Duration::from_millis(2));
    }
    timings
        .iter()
        .map(|timed| {
            let timing = &timed.timing;
            let sent = match (
                timing.worker_receive_ts,
                timing.send_start_ts,
                timing.send_done_ts,
            ) {
                (Some(received), Some(start), done) => {
                    assert_eq!(done.is_some(), write == WriteTime::Measured, "{timing:?}");
                    assert!(received <= start, "{timing:?}");
                    assert!(done.is_none_or(|done| start <= done), "{timing:?}");
                    true
                }
                (None, None, None) => false,
                _ => panic!("part of a send: {timing:?}"),
            };
            (timed.internal_order_id.as_str().to_owned(), sent)
        })
        .collect()
}

/// Wait until `venue` has sent a request for `id` and had its answer. The
/// answer must be seen after the send started, and after the write where that
/// is measured. An answer the venue gave no time for must be stamped between
/// the two, never with zero.
#[cfg(test)]
#[track_caller]
pub(crate) fn assert_sent_and_answered(
    venue: &mut impl ExecutionVenue,
    id: &str,
    write: WriteTime,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let (mut sent, mut answer) = (None, None);
    let (sent, answer) = loop {
        sent = sent.or_else(|| {
            venue
                .poll_action_lifecycle_timestamps()
                .into_iter()
                .find(|timed| {
                    timed.internal_order_id.as_str() == id && timed.timing.send_start_ts.is_some()
                })
        });
        answer = answer.or_else(|| {
            venue
                .poll_with_timing()
                .into_iter()
                .find(|timed| timed.event.internal_order_id().as_str() == id)
        });
        if let (Some(sent), Some(answer)) = (&sent, &answer) {
            break (sent.timing, answer.clone());
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out; sent {sent:?}, answer {answer:?}"
        );
        thread::sleep(Duration::from_millis(2));
    };
    let start = sent.send_start_ts.unwrap();
    assert_eq!(
        sent.send_done_ts.is_some(),
        write == WriteTime::Measured,
        "{sent:?}"
    );
    let observed = answer.timing.answer_observed_ts.unwrap();
    assert!(start <= sent.send_done_ts.unwrap_or(start), "{sent:?}");
    assert!(
        sent.send_done_ts.unwrap_or(start) <= observed && observed <= now_timestamp_ns(),
        "{sent:?} {answer:?}"
    );
    if answer.timing.venue_ts.is_none() {
        let stamped = answer.event.timestamp();
        assert!(
            start <= stamped && stamped <= observed,
            "{sent:?} {answer:?}"
        );
    }
}

/// Each request produces one timing, including locally rejected requests.
#[cfg(test)]
#[track_caller]
pub(crate) fn assert_timings<const N: usize>(
    venue: &mut impl ExecutionVenue,
    expected: [(&str, bool); N],
) {
    assert_send_timings(venue, WriteTime::Measured, expected);
}

/// [`assert_timings`], for a venue whose sends have the given `write` time.
#[cfg(test)]
#[track_caller]
pub(crate) fn assert_send_timings<const N: usize>(
    venue: &mut impl ExecutionVenue,
    write: WriteTime,
    expected: [(&str, bool); N],
) {
    assert_eq!(
        wait_for_send_timings(venue, N, write),
        expected.map(|(id, sent)| (id.to_owned(), sent))
    );
}

/// Independent requests may finish out of order. Keep duplicate IDs so that
/// submitting and cancelling the same order still requires two timings.
#[cfg(test)]
#[track_caller]
pub(crate) fn assert_timings_unordered<const N: usize>(
    venue: &mut impl ExecutionVenue,
    expected: [(&str, bool); N],
) {
    assert_send_timings_unordered(venue, WriteTime::Measured, expected);
}

/// [`assert_timings_unordered`], for a venue whose sends have the given
/// `write` time.
#[cfg(test)]
#[track_caller]
pub(crate) fn assert_send_timings_unordered<const N: usize>(
    venue: &mut impl ExecutionVenue,
    write: WriteTime,
    mut expected: [(&str, bool); N],
) {
    let mut actual = wait_for_send_timings(venue, N, write);
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected.map(|(id, sent)| (id.to_owned(), sent)));
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce};

    fn submit(internal_order_id: &str) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(internal_order_id),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TEST.TEST"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 1.0,
            quantity: 1.0,
            post_only: true,
            reference_price: None,
        }
    }

    #[test]
    fn post_only_ioc_is_refused_without_forwarding_submit_or_replace() {
        let (commands, rx) = mpsc::sync_channel(4);
        let (stop, stopped) = mpsc::channel::<()>();
        let mut venue = WorkerVenue::spawn("Test", "test-local-reject", commands, move |_output| {
            let _ = stopped.recv_timeout(Duration::from_secs(5));
        })
        .unwrap();

        let mut invalid = submit("ioc");
        invalid.time_in_force = TimeInForce::Ioc;
        venue.submit(invalid.clone()).unwrap();
        let events = venue.poll_with_timing();
        assert!(matches!(
            &events[0].event,
            OrderEvent::Rejected { internal_order_id, reason: RejectReason::InvalidOrder(_), .. }
                if internal_order_id.as_str() == "ioc"
        ));
        assert!(events[0].timing.answer_observed_ts.is_some());
        assert_eq!(events[0].timing.venue_ts, None);

        let parent = submit("parent");
        venue.submit(parent.clone()).unwrap();
        assert!(matches!(rx.try_recv(), Ok(WorkerCommand::Submit(order)) if order == parent));
        venue
            .replace(ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: parent.timestamp,
                    internal_order_id: parent.internal_order_id,
                    venue_order_id: Some("resting".into()),
                    actor_id: parent.actor_id,
                    instrument: parent.instrument,
                    side: parent.side,
                },
                submit: SubmitOrderRequest {
                    internal_order_id: InternalOrderId::from("child"),
                    order_type: OrderType::Ioc,
                    ..invalid
                },
            })
            .unwrap();
        assert!(matches!(
            venue.poll().as_slice(),
            [
                OrderEvent::CancelRejected { internal_order_id: parent, reason: RejectReason::BatchRolledBack, .. },
                OrderEvent::Rejected { internal_order_id: child, reason: RejectReason::InvalidOrder(_), .. }
            ] if parent.as_str() == "parent" && child.as_str() == "child"
        ));
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert_eq!(
            wait_for_timings(&mut venue, 2),
            [("ioc".to_owned(), false), ("child".to_owned(), false)]
        );
        venue.check_health().unwrap();
        drop(stop);
    }

    #[test]
    fn check_health_fails_after_the_worker_panics() {
        let (commands, _rx) = mpsc::sync_channel(1);
        let mut venue = WorkerVenue::spawn("Test", "test-panic", commands, |_output| {
            panic!("worker bug");
        })
        .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !venue.worker.as_ref().unwrap().is_finished() {
            assert!(std::time::Instant::now() < deadline, "worker still running");
            thread::sleep(Duration::from_millis(1));
        }
        let error = venue.check_health().unwrap_err();
        assert_eq!(error.message(), "Test venue thread exited unexpectedly");
        // The error stays, so every later check fails too.
        venue.check_health().unwrap_err();
    }

    #[test]
    fn check_health_passes_after_a_requested_shutdown() {
        let (commands, rx) = mpsc::sync_channel::<WorkerCommand>(1);
        let mut venue = WorkerVenue::spawn("Test", "test-shutdown", commands, move |_output| {
            while rx.recv().is_ok() {}
        })
        .unwrap()
        .with_verified_shutdown();
        venue.verify_shutdown().unwrap();
        venue.check_health().unwrap();
    }

    #[test]
    fn verified_shutdown_can_signal_all_workers_before_joining() {
        let (ready, wait) = mpsc::channel();
        let mut workers: Vec<_> = (0..2)
            .map(|_| {
                let (commands, rx) = mpsc::sync_channel(1);
                let ready = ready.clone();
                WorkerVenue::spawn("Test", "test-sweep", commands, move |_| {
                    assert!(rx.recv().is_err());
                    ready.send(()).unwrap();
                })
                .unwrap()
                .with_verified_shutdown()
            })
            .collect();
        for worker in &mut workers {
            worker.request_verified_shutdown();
        }
        for worker in &mut workers {
            wait.recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            worker.verify_shutdown().unwrap();
        }
    }

    #[test]
    fn verified_shutdown_preserves_both_session_and_cleanup_errors() {
        let (commands, _rx) = mpsc::sync_channel(1);
        let mut venue = WorkerVenue::spawn("Test", "test-cleanup", commands, |mut output| {
            output.stop(ExecutionError::new("session lost"));
            output.cleanup_failed(ExecutionError::new("sweep failed"));
        })
        .unwrap()
        .with_verified_shutdown();
        let error = venue.verify_shutdown().unwrap_err();
        assert!(error.message().contains("session lost"), "{error}");
        assert!(error.message().contains("sweep failed"), "{error}");
    }

    #[test]
    fn full_command_queue_does_not_block_the_shutdown_sweep_deadline() {
        let (commands, command_rx) = mpsc::sync_channel(1);
        let (sweep, requests) = mpsc::channel::<Sender<SweepResult>>();
        let (release, blocked) = mpsc::channel();
        let (done, completed) = mpsc::channel();
        let mut venue = WorkerVenue::spawn("Test", "test-full-queue", commands, move |_| {
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(command_rx.recv().is_ok());
            assert!(command_rx.recv().is_err());
            let reply = requests.try_recv().unwrap();
            assert!(reply.send(Ok(Some(1))).is_err());
            done.send(()).unwrap();
        })
        .unwrap()
        .with_shutdown_sweep(sweep);
        venue.submit(submit("a")).unwrap();
        assert!(venue.submit(submit("b")).is_err());
        let error = venue.request_sweep(Duration::ZERO).unwrap_err();
        assert!(error.message().contains("timed out"), "{error}");
        release.send(()).unwrap();
        completed.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    /// The worker times each request it handles; the strategy side reports
    /// those timings and holds action records for them.
    #[test]
    fn timings_from_the_worker_reach_the_strategy() {
        let (commands, command_rx) = mpsc::sync_channel(COMMAND_CAPACITY);
        let venue = WorkerVenue::spawn("Test", "test-venue", commands, move |output| {
            while let Ok(command) = command_rx.recv() {
                let timing = ActionLifecycleTimestamps {
                    send_start_ts: Some(7),
                    ..ActionLifecycleTimestamps::default()
                };
                output.time(command.internal_order_ids()[0].clone(), timing);
            }
        })
        .unwrap();
        let mut venue = venue;
        assert!(venue.defers_action_records_until_timing());

        venue.submit(submit("a")).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let timings = loop {
            let timings = venue.poll_action_lifecycle_timestamps();
            if !timings.is_empty() {
                break timings;
            }
            assert!(std::time::Instant::now() < deadline, "no timing");
            thread::sleep(std::time::Duration::from_millis(2));
        };

        assert_eq!(timings.len(), 1);
        assert_eq!(timings[0].internal_order_id.as_str(), "a");
        assert_eq!(timings[0].timing.send_start_ts, Some(7));
    }

    /// Each event carries when the worker had it, through the timed poll the
    /// strategy uses.
    #[test]
    fn events_carry_when_the_worker_saw_them() {
        let (commands, command_rx) = mpsc::sync_channel::<WorkerCommand>(COMMAND_CAPACITY);
        let mut venue = WorkerVenue::spawn("Test", "test-venue", commands, move |output| {
            while let Ok(command) = command_rx.recv() {
                output.emit(OrderEvent::Rejected {
                    timestamp: 1,
                    internal_order_id: command.internal_order_ids()[0].clone(),
                    reason: RejectReason::NotSent("test".to_owned()),
                    transaction_hash: None,
                });
            }
        })
        .unwrap();
        let before = now_timestamp_ns();
        venue.submit(submit("a")).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let events = loop {
            let events = venue.poll_with_timing();
            if !events.is_empty() {
                break events;
            }
            assert!(std::time::Instant::now() < deadline, "no event");
            thread::sleep(std::time::Duration::from_millis(2));
        };
        let observed = events[0].timing.answer_observed_ts.expect("observed");
        assert!(observed >= before && observed <= now_timestamp_ns());
    }

    /// A sent request carries when the worker took it, whether the worker or
    /// its venue timed the send. An order and its cancel share an ID, and the
    /// first sent is the first taken.
    #[test]
    fn a_send_carries_when_the_worker_took_the_request() {
        let (output, _events) = WorkerOutput::capture_events();
        let (timings, sent) = mpsc::channel();
        let output = WorkerOutput { timings, ..output };
        let (order, other) = (InternalOrderId::from("a"), InternalOrderId::from("b"));
        let mut untimed = UntimedRequests::default();
        untimed.take_id(order.clone(), 1);
        untimed.take_id(order.clone(), 2);
        untimed.take_id(other.clone(), 3);

        untimed.sent(&output, [&order], 10, Some(11));
        let timing = ActionLifecycleTimestamps {
            send_start_ts: Some(12),
            ..ActionLifecycleTimestamps::default()
        };
        untimed.timed(&output, TimedActionLifecycle::new(order, timing));
        untimed.not_sent(&output, &other);
        // Never taken from the strategy, such as a sweep's cancel.
        untimed.timed(&output, TimedActionLifecycle::new(other, timing));

        let sent: Vec<_> = sent
            .try_iter()
            .map(|sent| (sent.timing.worker_receive_ts, sent.timing.send_start_ts))
            .collect();
        assert_eq!(
            sent,
            [
                (Some(1), Some(10)),
                (Some(2), Some(12)),
                (None, None),
                (None, Some(12)),
            ]
        );
        assert!(untimed.untimed.is_empty());
    }

    /// Taking a command stamps its requests with that moment.
    #[test]
    fn taking_a_command_stamps_its_requests() {
        let mut untimed = UntimedRequests::default();
        let before = now_timestamp_ns();
        untimed.take(&WorkerCommand::Submit(submit("a")));
        let received = untimed.remove(&InternalOrderId::from("a")).unwrap();
        assert!(received >= before && received <= now_timestamp_ns());
    }
}
