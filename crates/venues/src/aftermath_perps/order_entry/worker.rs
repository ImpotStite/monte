//! Async `aftermath-perps-oe` order-entry worker thread (`WorkerVenue`).
//!
//! Runs native Move PTB assembly, Ed25519/ML-DSA-65 signing, address-balance
//! gas reservation, gated gRPC submission (`SubmitPolicy::Disabled` by
//! default), single-node digest reconciliation for ambiguous submits, and
//! finalized checkpoint passive-fill ingestion on a dedicated worker thread.
//!
//! Low-latency pre-checkpoint executed-finality streaming (`AftermathExecutedFeed`)
//! is coming soon; until Aftermath exposes its streaming API wrapper, passive
//! fills and expiry sweeps are ingested from finalized Sui gRPC v2 checkpoints
//! (`CheckpointFeed`).

use super::adapter::{AftermathPerpsOrderEntry, Batch, Leg};
use crate::worker::{
    COMMAND_CAPACITY, Stamp, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue,
    now_timestamp_ns, reject_order_request,
};
use monte_core::{InternalOrderId, OrderType, TimeInForce};
use monte_execution::{ExecutionError, OrderEvent, OrderRequest, RejectReason};
use crate::sui::chain::{
    AftermathExecutedFeed, AftermathStreamConfig, CheckpointFeed, EventStream, FeedSource,
    SuiFeedMode, SuiLiveFeed,
};
use crate::sui::exec::{
    Address, AddressBalanceGas, Digest, Executor, GasLimits, Reconciled, Signer, SubmitError,
    SubmitPolicy, Transport, assemble_address_balance,
};
use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};

const DEFAULT_RECONCILE_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_RECONCILE_POLL: Duration = Duration::from_millis(500);
const DEFAULT_EPOCH_REFRESH: Duration = Duration::from_secs(60);
/// Longest a request short of gas waits for the balance to be read again. The
/// worker does nothing else meanwhile, and the order's price is getting older.
const BALANCE_READ_TIMEOUT: Duration = Duration::from_secs(1);
const SEEN_MAKER_FILLS_CAPACITY: usize = 10_000;

/// Bounded FIFO deduplication set for passive maker fill IDs.
struct BoundedSeenFills {
    set: HashSet<String>,
    order: VecDeque<String>,
    capacity: usize,
}

impl BoundedSeenFills {
    fn new(capacity: usize) -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
            capacity,
        }
    }

    /// Returns `true` if `fill_id` was not seen yet.
    fn insert(&mut self, fill_id: String) -> bool {
        if !self.set.insert(fill_id.clone()) {
            return false;
        }
        self.order.push_back(fill_id);
        while self.order.len() > self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.set.remove(&evicted);
            }
        }
        true
    }
}

/// Runtime parameters for [`spawn_aftermath_perps_worker`].
#[derive(Clone, Debug)]
pub struct AftermathPerpsWorkerSettings {
    pub gas_limits: GasLimits,
    /// Optional fixed gas price in MIST; `None` pins to `epoch_rgp` so routine
    /// flow avoids Aftermath's `priorityTakerFee` surcharge.
    pub gas_price_mist: Option<u64>,
    /// Gas budget per transaction in MIST (covers upfront storage deposits;
    /// unused budget is not burned).
    pub gas_budget_mist: u64,
    /// Transaction broadcast policy. Defaults to [`SubmitPolicy::Disabled`].
    pub submit_policy: SubmitPolicy,
    /// Passive-fill stream mode (`Finalized` checkpoints today, or `Executed`
    /// once Aftermath releases its streaming API).
    pub feed_mode: SuiFeedMode,
    /// Optional Sui fullnode gRPC URL for finalized checkpoint passive-fill
    /// ingestion. When `None` in `Finalized` mode, only transaction-inline
    /// acks/taker fills run (useful in unit tests with a fake `Transport`).
    pub checkpoint_grpc_url: Option<String>,
    /// Optional Aftermath executed-finality stream configuration (used when
    /// `feed_mode == SuiFeedMode::Executed`).
    pub stream_config: Option<AftermathStreamConfig>,
    /// Optional `(sender_address, signer_key_address)` pair for Sui Address
    /// Alias accounts.
    pub sender_alias: Option<(Address, Address)>,
    pub reconcile_timeout: Duration,
    pub reconcile_poll: Duration,
    pub epoch_refresh_interval: Duration,
}

impl Default for AftermathPerpsWorkerSettings {
    fn default() -> Self {
        Self {
            gas_limits: GasLimits::default(),
            gas_price_mist: None,
            gas_budget_mist: 25_000_000,
            submit_policy: SubmitPolicy::Disabled,
            feed_mode: SuiFeedMode::Finalized,
            checkpoint_grpc_url: None,
            stream_config: None,
            sender_alias: None,
            reconcile_timeout: DEFAULT_RECONCILE_TIMEOUT,
            reconcile_poll: DEFAULT_RECONCILE_POLL,
            epoch_refresh_interval: DEFAULT_EPOCH_REFRESH,
        }
    }
}

/// Chain epoch and address-balance context resolved at startup before spawning
/// the worker.
#[derive(Clone, Debug)]
pub struct SuiChainContext {
    pub epoch: u64,
    pub reference_gas_price: u64,
    pub chain_digest: Digest,
    pub initial_sui_balance_mist: u64,
    pub initial_nonce: u32,
}

/// Spawn the `aftermath-perps-oe` worker thread backed by `transport` and
/// `signer`.
pub fn spawn_aftermath_perps_worker<T, S>(
    adapter: AftermathPerpsOrderEntry,
    transport: T,
    signer: S,
    context: SuiChainContext,
    settings: AftermathPerpsWorkerSettings,
) -> Result<WorkerVenue, ExecutionError>
where
    T: Transport + Send + 'static,
    S: Signer + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel(COMMAND_CAPACITY);
    WorkerVenue::spawn("AftermathPerps", "aftermath-perps-oe", tx, move |output| {
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(err) => {
                let mut output = output;
                output.stop(ExecutionError::new(format!(
                    "cannot build AftermathPerps tokio runtime: {err}"
                )));
                return;
            }
        };
        rt.block_on(run_worker(
            adapter, transport, signer, context, settings, rx, output,
        ));
    })
}

async fn run_worker<T: Transport, S: Signer>(
    mut adapter: AftermathPerpsOrderEntry,
    transport: T,
    signer: S,
    mut context: SuiChainContext,
    settings: AftermathPerpsWorkerSettings,
    mut rx: tokio::sync::mpsc::Receiver<WorkerCommand>,
    mut output: WorkerOutput,
) {
    let mut executor = Executor::new(transport)
        .with_gas_limits(settings.gas_limits)
        .with_submit_policy(settings.submit_policy);
    if let Some((alias_sender, alias_key)) = settings.sender_alias {
        executor = executor.with_sender_alias(alias_sender, alias_key);
    }
    let mut gas = AddressBalanceGas::new(context.initial_sui_balance_mist, context.initial_nonce);
    let mut gas_price = settings
        .gas_price_mist
        .unwrap_or(context.reference_gas_price)
        .max(context.reference_gas_price);
    let sender: Address = signer.address();

    let mut checkpoint_stream = match connect_fill_stream(&settings).await {
        Ok(stream) => stream,
        Err(err) => {
            output.stop(ExecutionError::new(err));
            None
        }
    };
    let maker_event_type = adapter.config().deployment.event_type("FilledMakerOrders");
    let cancel_event_type = adapter.config().deployment.event_type("CanceledOrder");
    let mut seen_maker_fills = BoundedSeenFills::new(SEEN_MAKER_FILLS_CAPACITY);
    let mut untimed = UntimedRequests::default();
    let mut epoch_refresh = tokio::time::interval(settings.epoch_refresh_interval);
    epoch_refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Consume immediate first tick so refresh runs after the first interval.
    epoch_refresh.tick().await;
    let mut swept_after_fatal = false;

    loop {
        if output.is_stopped() && !swept_after_fatal {
            swept_after_fatal = true;
            sweep_resting_orders(
                &adapter,
                &mut executor,
                &signer,
                sender,
                &mut gas,
                &context,
                gas_price,
                &settings,
            )
            .await;
        }

        let first = if let Some(stream) = checkpoint_stream.as_mut() {
            tokio::select! {
                cmd = rx.recv() => match cmd {
                    Some(cmd) => cmd,
                    None => break,
                },
                frame = stream.next() => {
                    match frame {
                        Ok(Some(checkpoint)) => {
                            ingest_checkpoint_events(
                                &mut adapter,
                                &maker_event_type,
                                &cancel_event_type,
                                &mut seen_maker_fills,
                                &checkpoint,
                                &mut output,
                            );
                        }
                        Ok(None) => {
                            output.stop(ExecutionError::new(
                                "AftermathPerps finalized checkpoint fill stream ended unexpectedly",
                            ));
                            checkpoint_stream = None;
                        }
                        Err(err) => {
                            output.stop(ExecutionError::new(format!(
                                "AftermathPerps finalized checkpoint fill stream error: {err}"
                            )));
                            checkpoint_stream = None;
                        }
                    }
                    continue;
                }
                _ = epoch_refresh.tick() => {
                    refresh_epoch(&mut executor, &mut context, &mut gas_price, &settings).await;
                    continue;
                }
            }
        } else {
            tokio::select! {
                cmd = rx.recv() => match cmd {
                    Some(cmd) => cmd,
                    None => break,
                },
                _ = epoch_refresh.tick() => {
                    refresh_epoch(&mut executor, &mut context, &mut gas_price, &settings).await;
                    continue;
                }
            }
        };

        let mut commands = vec![first];
        while let Ok(more) = rx.try_recv() {
            commands.push(more);
        }

        if output.is_stopped() {
            let now = now_timestamp_ns();
            for cmd in &commands {
                output.answered_locally(cmd);
                output.emit_all(cmd.rejected(
                    now,
                    RejectReason::NotSent("AftermathPerps venue worker stopped".to_owned()),
                ));
            }
            continue;
        }

        for cmd in &commands {
            untimed.take(cmd);
        }
        let requests = flatten_commands(commands);
        for chunk in split_into_ptb_chunks(requests) {
            if output.is_stopped() {
                let now = now_timestamp_ns();
                for req in &chunk {
                    untimed.not_sent(&output, &request_order_id(req));
                    output.emit_all(reject_order_request(
                        req,
                        now,
                        RejectReason::NotSent("AftermathPerps venue worker stopped".to_owned()),
                    ));
                }
                continue;
            }
            process_chunk(
                &mut adapter,
                &mut executor,
                &signer,
                sender,
                &mut gas,
                &context,
                gas_price,
                &settings,
                &chunk,
                &mut untimed,
                &mut output,
            )
            .await;
        }
    }

    // Graceful shutdown: sweep any remaining resting orders so none are left
    // orphaned on chain.
    if !swept_after_fatal {
        sweep_resting_orders(
            &adapter,
            &mut executor,
            &signer,
            sender,
            &mut gas,
            &context,
            gas_price,
            &settings,
        )
        .await;
    }
}

async fn refresh_epoch<T: Transport>(
    executor: &mut Executor<T>,
    context: &mut SuiChainContext,
    gas_price: &mut u64,
    settings: &AftermathPerpsWorkerSettings,
) {
    if let Ok(info) = executor.epoch().await {
        context.epoch = info.epoch;
        context.reference_gas_price = info.reference_gas_price;
        *gas_price = settings
            .gas_price_mist
            .unwrap_or(context.reference_gas_price)
            .max(context.reference_gas_price);
        if settings.gas_price_mist.is_none() {
            const DYNAMIC_MAX_GAS_PRICE_CEILING_MIST: u64 = 50_000;
            let mut limits = executor.gas_limits();
            let capped = (*gas_price).min(DYNAMIC_MAX_GAS_PRICE_CEILING_MIST);
            if capped > limits.max_price {
                limits.max_price = capped;
                executor.set_gas_limits(limits);
            }
        }
    }
}

async fn connect_fill_stream(
    settings: &AftermathPerpsWorkerSettings,
) -> Result<Option<EventStream>, String> {
    let mut feed = match settings.feed_mode {
        SuiFeedMode::Finalized => {
            let Some(url) = settings.checkpoint_grpc_url.as_deref() else {
                return Ok(None);
            };
            let feed = CheckpointFeed::connect(url)
                .map_err(|err| format!("AftermathPerps checkpoint stream connect failed: {err}"))?;
            SuiLiveFeed::Finalized(feed)
        }
        SuiFeedMode::Executed => {
            let config = settings.stream_config.clone().ok_or_else(|| {
                "AftermathPerps feed_mode=\"executed\" requires stream_url".to_owned()
            })?;
            let feed = AftermathExecutedFeed::connect(config)
                .map_err(|err| format!("AftermathPerps executed stream config error: {err}"))?;
            SuiLiveFeed::Executed(feed)
        }
    };
    let checkpoints = feed.subscribe().await.map_err(|err| {
        format!(
            "AftermathPerps {:?} passive-fill stream unavailable: {err}",
            feed.mode()
        )
    })?;
    Ok(Some(EventStream::new(checkpoints)))
}

#[allow(clippy::too_many_arguments)]
async fn sweep_resting_orders<T: Transport, S: Signer>(
    adapter: &AftermathPerpsOrderEntry,
    executor: &mut Executor<T>,
    signer: &S,
    sender: Address,
    gas: &mut AddressBalanceGas,
    context: &SuiChainContext,
    gas_price: u64,
    settings: &AftermathPerpsWorkerSettings,
) {
    if settings.submit_policy != SubmitPolicy::Enabled {
        return;
    }
    let ids = adapter.resting_order_ids();
    if ids.is_empty() {
        return;
    }
    let Ok(Some(ptb)) = adapter.build_cancel_sweep(&ids) else {
        return;
    };
    // The last transaction this worker sends, and the one that keeps orders
    // from resting unattended. Local accounting can only underestimate the
    // balance (a budget held for an ambiguous submit, a top-up it never
    // saw), so it must not hold the sweep back: the chain decides.
    let mut lease = gas.reserve(settings.gas_budget_mist).ok();
    let tx = assemble_address_balance(
        sender,
        ptb,
        gas_price,
        settings.gas_budget_mist,
        context.epoch,
        context.chain_digest,
        gas.next_nonce(),
    );
    let Ok(sig) = signer.sign_transaction(&tx) else {
        return;
    };
    if let Some(lease) = lease.as_mut() {
        lease.mark_sent();
    }
    let result = executor.submit(&tx, &[sig]).await;
    let Some(lease) = lease else {
        return;
    };
    match result {
        Ok(execution) => lease.settle(execution.gas.net_cost()),
        Err(SubmitError::Failed { execution, .. }) => lease.settle(execution.gas.net_cost()),
        Err(SubmitError::Ambiguous { .. }) => {
            let _ = lease.hold();
        }
        Err(_) => lease.release(),
    }
}

fn ingest_checkpoint_events(
    adapter: &mut AftermathPerpsOrderEntry,
    maker_event_type: &str,
    cancel_event_type: &str,
    seen: &mut BoundedSeenFills,
    checkpoint: &crate::sui::chain::CheckpointEvents,
    output: &mut WorkerOutput,
) {
    let now = now_timestamp_ns();
    let stamp = Stamp::from_ms(Some(checkpoint.timestamp_ms), now);
    let mut emitted = Vec::new();
    for event in &checkpoint.events {
        if event.event_type == maker_event_type {
            match adapter.decode_checkpoint_maker_events(
                &event.transaction_digest,
                event.event_index,
                &event.contents,
                stamp.timestamp(),
            ) {
                Ok(events) => {
                    for ev in events {
                        if let OrderEvent::Filled { ref fill_id, .. } = ev
                            && !seen.insert(fill_id.clone())
                        {
                            continue;
                        }
                        emitted.push(stamp.event(ev));
                    }
                }
                Err(err) => {
                    output.stop(ExecutionError::new(format!(
                        "AftermathPerps checkpoint FilledMakerOrders: {err}"
                    )));
                    return;
                }
            }
        } else if event.event_type == cancel_event_type {
            match adapter.decode_checkpoint_cancel_event(
                &event.transaction_digest,
                &event.contents,
                stamp.timestamp(),
            ) {
                Ok(Some(ev)) => emitted.push(stamp.event(ev)),
                Ok(None) => {}
                Err(err) => {
                    output.stop(ExecutionError::new(format!(
                        "AftermathPerps checkpoint CanceledOrder: {err}"
                    )));
                    return;
                }
            }
        }
    }
    let expired = adapter.expire_resting_orders(checkpoint.timestamp_ms, stamp.timestamp());
    emitted.extend(expired.into_iter().map(|ev| stamp.event(ev)));
    if !emitted.is_empty() {
        output.emit_all(emitted);
    }
}

fn flatten_commands(commands: Vec<WorkerCommand>) -> Vec<OrderRequest> {
    let mut out = Vec::with_capacity(commands.len());
    for command in commands {
        match command {
            WorkerCommand::Submit(req) => out.push(OrderRequest::Submit(req)),
            WorkerCommand::Replace(req) => out.push(OrderRequest::Replace(req)),
            WorkerCommand::Cancel(req) => out.push(OrderRequest::Cancel(req)),
            WorkerCommand::CancelAll(reqs) => {
                for req in reqs {
                    out.push(OrderRequest::Cancel(req));
                }
            }
        }
    }
    out
}

fn is_taking_request(request: &OrderRequest) -> bool {
    match request {
        OrderRequest::Submit(s) => {
            !s.post_only || s.order_type == OrderType::Ioc || s.time_in_force == TimeInForce::Ioc
        }
        OrderRequest::Replace(r) => {
            !r.submit.post_only
                || r.submit.order_type == OrderType::Ioc
                || r.submit.time_in_force == TimeInForce::Ioc
        }
        OrderRequest::Cancel(_) => false,
    }
}

/// Groups requests into PTB batches such that at most one taking order appears
/// in any single PTB (guaranteeing unambiguous taker-fill attribution), while
/// plain cancels and post-only quotes batch together into one atomic PTB.
fn split_into_ptb_chunks(requests: Vec<OrderRequest>) -> Vec<Vec<OrderRequest>> {
    let mut chunks = Vec::new();
    let mut current = Vec::new();
    let mut has_taker = false;
    for req in requests {
        let taking = is_taking_request(&req);
        if taking && has_taker {
            chunks.push(std::mem::take(&mut current));
            has_taker = false;
        }
        if taking {
            has_taker = true;
        }
        current.push(req);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn request_order_id(request: &OrderRequest) -> InternalOrderId {
    match request {
        OrderRequest::Submit(req) => req.internal_order_id.clone(),
        OrderRequest::Replace(req) => req.submit.internal_order_id.clone(),
        OrderRequest::Cancel(req) => req.internal_order_id.clone(),
    }
}

fn leg_order_id(leg: &Leg) -> InternalOrderId {
    match leg {
        Leg::Submit {
            internal_order_id, ..
        }
        | Leg::Cancel {
            internal_order_id, ..
        } => internal_order_id.clone(),
        Leg::Replace { replacement, .. } => replacement.child.clone(),
    }
}

fn time_batch_not_sent(batch: &Batch, untimed: &mut UntimedRequests, output: &WorkerOutput) {
    for leg in &batch.legs {
        untimed.not_sent(output, &leg_order_id(leg));
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_chunk<T: Transport, S: Signer>(
    adapter: &mut AftermathPerpsOrderEntry,
    executor: &mut Executor<T>,
    signer: &S,
    sender: Address,
    gas: &mut AddressBalanceGas,
    context: &SuiChainContext,
    gas_price: u64,
    settings: &AftermathPerpsWorkerSettings,
    requests: &[OrderRequest],
    untimed: &mut UntimedRequests,
    output: &mut WorkerOutput,
) {
    let now_ns = now_timestamp_ns();
    let now_ms = now_ns / 1_000_000;
    let built = match adapter.build(requests, now_ms, now_ns) {
        Ok(built) => built,
        Err(err) => {
            for req in requests {
                untimed.not_sent(output, &request_order_id(req));
            }
            output.stop(ExecutionError::new(format!(
                "AftermathPerps PTB build failed: {err}"
            )));
            return;
        }
    };

    if !built.refused.is_empty() {
        for ev in &built.refused {
            let id = match ev {
                OrderEvent::Rejected {
                    internal_order_id, ..
                }
                | OrderEvent::CancelRejected {
                    internal_order_id, ..
                } => Some(internal_order_id),
                _ => None,
            };
            if let Some(id) = id {
                untimed.not_sent(output, id);
            }
        }
        output.emit_all(built.refused);
    }

    let Some(batch) = built.batch else {
        return;
    };

    let mut reserved = gas.reserve(settings.gas_budget_mist);
    // The wallet may have been topped up since the balance was read.
    if reserved.is_err()
        && let Ok(Ok(balance)) =
            tokio::time::timeout(BALANCE_READ_TIMEOUT, executor.sui_address_balance(sender)).await
    {
        gas.set_balance(balance);
        reserved = gas.reserve(settings.gas_budget_mist);
    }
    let mut lease = match reserved {
        Ok(lease) => lease,
        Err(err) => {
            time_batch_not_sent(&batch, untimed, output);
            let events = adapter.not_sent(&batch, &format!("SUI gas balance: {err}"), now_ns);
            output.emit_all(events);
            return;
        }
    };

    let tx = assemble_address_balance(
        sender,
        batch.programmable.clone(),
        gas_price,
        settings.gas_budget_mist,
        context.epoch,
        context.chain_digest,
        gas.next_nonce(),
    );

    if settings.submit_policy == SubmitPolicy::Disabled {
        let digest = tx.digest().to_string();
        time_batch_not_sent(&batch, untimed, output);
        let events = adapter.not_sent(
            &batch,
            &format!("AftermathPerps submit disabled (SubmitPolicy::Disabled; digest={digest})"),
            now_ns,
        );
        output.emit_all(events);
        return;
    }

    let signature = match signer.sign_transaction(&tx) {
        Ok(sig) => sig,
        Err(err) => {
            time_batch_not_sent(&batch, untimed, output);
            let events = adapter.not_sent(&batch, &format!("signing failed: {err}"), now_ns);
            output.emit_all(events);
            output.stop(ExecutionError::new(format!(
                "AftermathPerps signing failed: {err}"
            )));
            return;
        }
    };

    let send_start = now_timestamp_ns();
    lease.mark_sent();
    let result = executor.submit(&tx, &[signature]).await;
    let reply_ts = now_timestamp_ns();
    let batch_ids: Vec<InternalOrderId> = batch.legs.iter().map(leg_order_id).collect();
    // The gRPC call returns only with the execution result, so nothing measures
    // when the request was written.
    untimed.sent(output, batch_ids.iter(), send_start, None);

    match result {
        Ok(execution) => {
            lease.settle(execution.gas.net_cost());
            let stamp = Stamp::from_ms(execution.timestamp_ms, reply_ts);
            match adapter.executed(&batch, &execution, stamp.timestamp()) {
                Ok(events) => output.emit_all(events.into_iter().map(|ev| stamp.event(ev))),
                Err(err) => output.stop(ExecutionError::new(format!(
                    "AftermathPerps event decode failed: {err}"
                ))),
            }
        }
        Err(SubmitError::Failed { failure, execution }) => {
            lease.settle(execution.gas.net_cost());
            let stamp = Stamp::from_ms(execution.timestamp_ms, reply_ts);
            let digest = (!execution.digest.is_empty()).then_some(execution.digest.as_str());
            let events = adapter.failed(&batch, &failure, digest, stamp.timestamp());
            output.emit_all(events.into_iter().map(|ev| stamp.event(ev)));
        }
        Err(SubmitError::Disabled) => {
            lease.release();
            let events = adapter.not_sent(&batch, "SubmitPolicy::Disabled", reply_ts);
            output.emit_all(events);
        }
        Err(SubmitError::Rejected(status)) => {
            lease.release();
            let events = adapter.not_sent(&batch, &format!("node rejected tx: {status}"), reply_ts);
            output.emit_all(events);
        }
        Err(
            err @ (SubmitError::Unsigned
            | SubmitError::BadSignature(_)
            | SubmitError::GasLimit(_)),
        ) => {
            lease.release();
            let events = adapter.not_sent(&batch, &err.to_string(), reply_ts);
            output.emit_all(events);
        }
        Err(SubmitError::Ambiguous { digest, cause }) => {
            reconcile_ambiguous(
                adapter,
                executor,
                &batch,
                &tx,
                lease,
                &digest,
                &cause,
                settings,
                output,
            )
            .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_ambiguous<T: Transport>(
    adapter: &mut AftermathPerpsOrderEntry,
    executor: &mut Executor<T>,
    batch: &Batch,
    tx: &crate::sui::exec::Transaction,
    lease: crate::sui::exec::BudgetLease,
    digest: &str,
    cause: &str,
    settings: &AftermathPerpsWorkerSettings,
    output: &mut WorkerOutput,
) {
    let deadline = Instant::now() + settings.reconcile_timeout;
    loop {
        match executor.reconcile(tx).await {
            Ok(Reconciled::Executed(execution)) => {
                let observed = now_timestamp_ns();
                lease.settle(execution.gas.net_cost());
                let stamp = Stamp::from_ms(execution.timestamp_ms, observed);
                if let Some(failure) = &execution.failure {
                    let events = adapter.failed(batch, failure, Some(digest), stamp.timestamp());
                    output.emit_all(events.into_iter().map(|ev| stamp.event(ev)));
                } else {
                    match adapter.executed(batch, &execution, stamp.timestamp()) {
                        Ok(events) => output.emit_all(events.into_iter().map(|ev| stamp.event(ev))),
                        Err(err) => output.stop(ExecutionError::new(format!(
                            "AftermathPerps reconciled event decode failed: {err}"
                        ))),
                    }
                }
                return;
            }
            Ok(Reconciled::Expired) => {
                lease.release();
                let events = adapter.not_sent(
                    batch,
                    &format!("transaction {digest} expired unexecuted after ambiguous submit"),
                    now_timestamp_ns(),
                );
                output.emit_all(events);
                return;
            }
            Ok(Reconciled::Pending) | Err(_) => {
                if Instant::now() >= deadline {
                    let _ = lease.hold();
                    output.stop(ExecutionError::new(format!(
                        "AftermathPerps ambiguous submit {digest} ({cause}) did not reconcile within {:?}",
                        settings.reconcile_timeout
                    )));
                    return;
                }
                tokio::time::sleep(settings.reconcile_poll).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aftermath_perps::order_entry::adapter::OrderEntryConfig;
    use crate::aftermath_perps::order_entry::calls::SessionEnd;
    use crate::aftermath_perps::order_entry::calls::testing as fixtures;
    use crate::aftermath_perps::order_entry::contracts::{CapabilityRole, Deployment};
    use crate::aftermath_perps::order_entry::events::testing::{
        canceled_order, posted_order,
    };
    use crate::aftermath_perps::order_entry::ids::order_id;
    use crate::worker::{WriteTime, assert_sent_and_answered, wait_for_send_timings};
    use monte_core::{ActorId, InstrumentId, Side, VenueOrderId};
    use monte_execution::{CancelOrderRequest, ExecutionVenue, SubmitOrderRequest};
    use crate::sui::exec::rpc_proto::{
        Bcs, Event, ExecuteTransactionResponse, ExecutedTransaction, ExecutionStatus,
        GasCostSummary, SimulateTransactionResponse, TransactionEffects, TransactionEvents,
    };
    use crate::sui::exec::tonic::Status;
    use crate::sui::exec::{Ed25519Signer, EpochInfo, ObjectInfo, SubmitPermit, Transaction, UserSignature};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    const INSTRUMENT: &str = "AFPERPS.BTCUSDCP";

    struct FakeTransport {
        execute_replies: Arc<Mutex<VecDeque<Result<ExecuteTransactionResponse, Status>>>>,
        lookup_replies: Arc<Mutex<VecDeque<Result<Option<ExecutedTransaction>, Status>>>>,
        execute_calls: Arc<Mutex<usize>>,
        balance_read_hangs: bool,
    }

    impl FakeTransport {
        fn new() -> Self {
            Self {
                execute_replies: Arc::new(Mutex::new(VecDeque::new())),
                lookup_replies: Arc::new(Mutex::new(VecDeque::new())),
                execute_calls: Arc::new(Mutex::new(0)),
                balance_read_hangs: false,
            }
        }

        fn push_execute(&self, reply: Result<ExecuteTransactionResponse, Status>) {
            self.execute_replies.lock().unwrap().push_back(reply);
        }

        fn push_lookup(&self, reply: Result<Option<ExecutedTransaction>, Status>) {
            self.lookup_replies.lock().unwrap().push_back(reply);
        }
    }

    impl Transport for FakeTransport {
        async fn simulate(
            &mut self,
            _tx: &Transaction,
        ) -> Result<SimulateTransactionResponse, Status> {
            Err(Status::unimplemented("not used"))
        }

        async fn execute(
            &mut self,
            _permit: SubmitPermit,
            _tx: &Transaction,
            _signatures: &[UserSignature],
        ) -> Result<ExecuteTransactionResponse, Status> {
            *self.execute_calls.lock().unwrap() += 1;
            self.execute_replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err(Status::unavailable("no scripted reply")))
        }

        async fn transaction(
            &mut self,
            _digest: &str,
        ) -> Result<Option<ExecutedTransaction>, Status> {
            self.lookup_replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(None))
        }

        async fn epoch(&mut self) -> Result<EpochInfo, Status> {
            Ok(EpochInfo {
                epoch: 100,
                reference_gas_price: 100,
            })
        }

        async fn chain_id(&mut self) -> Result<Digest, Status> {
            Ok(Digest::new([0x42; 32]))
        }

        async fn sui_address_balance(&mut self, _owner: Address) -> Result<u64, Status> {
            if self.balance_read_hangs {
                std::future::pending::<()>().await;
            }
            Ok(1_000_000_000)
        }

        async fn object(&mut self, _id: Address) -> Result<ObjectInfo, Status> {
            Err(Status::unimplemented("not used"))
        }
    }

    fn executed_tx(digest: &str, events: Vec<Event>) -> ExecutedTransaction {
        let mut status = ExecutionStatus::default();
        status.success = Some(true);
        let mut gas = GasCostSummary::default();
        gas.computation_cost = Some(100_000);
        let mut effects = TransactionEffects::default();
        effects.status = Some(status);
        effects.gas_used = Some(gas);
        let mut tx_events = TransactionEvents::default();
        tx_events.events = events;
        let mut tx = ExecutedTransaction::default();
        tx.digest = Some(digest.to_owned());
        tx.effects = Some(effects);
        tx.events = Some(tx_events);
        tx
    }

    fn proto_event(event_type: String, contents: Vec<u8>) -> Event {
        let mut bcs = Bcs::default();
        bcs.value = Some(contents.into());
        let mut ev = Event::default();
        ev.event_type = Some(event_type);
        ev.contents = Some(bcs);
        ev
    }

    fn test_adapter() -> AftermathPerpsOrderEntry {
        AftermathPerpsOrderEntry::new(
            OrderEntryConfig {
                deployment: Deployment::mainnet(),
                market: fixtures::market(),
                account: fixtures::account(CapabilityRole::Assistant),
                instrument: InstrumentId::from(INSTRUMENT),
                session_end: SessionEnd::default(),
                order_ttl_ms: Some(60_000),
                builder_code: None,
                ioc_mode: super::super::adapter::IocOrderMode::ImmediateOrCancel,
            },
            100,
        )
    }

    fn test_context() -> SuiChainContext {
        SuiChainContext {
            epoch: 100,
            reference_gas_price: 100,
            chain_digest: Digest::new([0x42; 32]),
            initial_sui_balance_mist: 500_000_000,
            initial_nonce: 1,
        }
    }

    fn submit_req(id: &str, price: f64, qty: f64) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price,
            quantity: qty,
            post_only: true,
            reference_price: None,
        }
    }

    fn wait_events(venue: &mut WorkerVenue, count: usize) -> Vec<OrderEvent> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut out = Vec::new();
        while out.len() < count {
            assert!(Instant::now() < deadline, "timed out; got {out:?}");
            out.extend(venue.poll());
            std::thread::sleep(Duration::from_millis(2));
        }
        out
    }

    #[test]
    fn disabled_policy_never_broadcasts_and_times_every_request() {
        let transport = FakeTransport::new();
        let calls = transport.execute_calls.clone();
        let signer = Ed25519Signer::from_secret_key([0x11; 32]);
        let mut venue = spawn_aftermath_perps_worker(
            test_adapter(),
            transport,
            signer,
            test_context(),
            AftermathPerpsWorkerSettings::default(),
        )
        .unwrap();

        venue.submit(submit_req("o1", 1.35, 10.0)).unwrap();
        let events = wait_events(&mut venue, 1);
        assert!(matches!(
            events.as_slice(),
            [OrderEvent::Rejected {
                reason: RejectReason::NotSent(_),
                ..
            }]
        ));
        assert_eq!(wait_for_send_timings(&mut venue, 1, WriteTime::Unmeasured), vec![("o1".into(), false)]);
        assert_eq!(*calls.lock().unwrap(), 0);
    }

    #[test]
    fn every_request_is_timed_sent_or_not_including_submit_cancel_and_reconcile() {
        let transport = FakeTransport::new();
        let market_bytes = fixtures::market().clearing_house.id.into_inner();
        let oid = order_id(Side::Buy, 1_350_000_000, 42);
        let posted = proto_event(
            Deployment::mainnet().event_type("PostedOrder"),
            posted_order(market_bytes, 7, oid, Some(100), 10_000_000_000),
        );
        // First submit returns ambiguous Unavailable, then reconciles as Executed!
        transport.push_execute(Err(Status::unavailable("network blip")));
        transport.push_lookup(Ok(Some(executed_tx("tx-submit", vec![posted]))));

        // Second request is a Cancel that succeeds directly.
        let canceled = proto_event(
            Deployment::mainnet().event_type("CanceledOrder"),
            canceled_order(market_bytes, 7, oid),
        );
        let mut cancel_resp = ExecuteTransactionResponse::default();
        cancel_resp.transaction = Some(executed_tx("tx-cancel", vec![canceled]));
        transport.push_execute(Ok(cancel_resp));

        let signer = Ed25519Signer::from_secret_key([0x22; 32]);
        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        settings.reconcile_poll = Duration::from_millis(5);
        let mut venue = spawn_aftermath_perps_worker(
            test_adapter(),
            transport,
            signer,
            test_context(),
            settings,
        )
        .unwrap();

        // Locally refused off-tick order + valid submit.
        venue.submit(submit_req("bad-tick", 1.355625, 10.0)).unwrap();
        venue.submit(submit_req("o1", 1.35, 10.0)).unwrap();
        let evs = wait_events(&mut venue, 2);
        assert!(evs.iter().any(|e| matches!(
            e,
            OrderEvent::Rejected {
                internal_order_id,
                reason: RejectReason::InvalidPrice(_),
                ..
            } if internal_order_id.as_str() == "bad-tick"
        )));
        assert!(evs.iter().any(|e| matches!(
            e,
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } if internal_order_id.as_str() == "o1" && venue_order_id.as_str() == oid.to_string()
        )));

        venue
            .cancel(CancelOrderRequest {
                timestamp: 2,
                internal_order_id: InternalOrderId::from("o1"),
                venue_order_id: Some(VenueOrderId::new(oid.to_string())),
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from(INSTRUMENT),
                side: Side::Buy,
            })
            .unwrap();
        let cancel_evs = wait_events(&mut venue, 1);
        assert!(matches!(
            cancel_evs.as_slice(),
            [OrderEvent::CancelAccepted {
                internal_order_id,
                ..
            }] if internal_order_id.as_str() == "o1"
        ));

        let timings = wait_for_send_timings(&mut venue, 3, WriteTime::Unmeasured);
        assert_eq!(timings.len(), 3);
        assert!(timings.contains(&("bad-tick".into(), false)));
        assert!(timings.contains(&("o1".into(), true)));
    }

    /// The gRPC call returns only with the execution result, so `send_done_ts`
    /// stays empty; the result still times the answer, and stamps an event
    /// the chain gave no time for.
    #[test]
    fn an_execute_leaves_send_done_ts_empty() {
        let transport = FakeTransport::new();
        let posted = proto_event(
            Deployment::mainnet().event_type("PostedOrder"),
            posted_order(
                fixtures::market().clearing_house.id.into_inner(),
                7,
                order_id(Side::Buy, 1_350_000_000, 42),
                Some(100),
                10_000_000_000,
            ),
        );
        let mut executed = ExecuteTransactionResponse::default();
        executed.transaction = Some(executed_tx("tx-submit", vec![posted]));
        transport.push_execute(Ok(executed));
        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        let mut venue = spawn_aftermath_perps_worker(
            test_adapter(),
            transport,
            Ed25519Signer::from_secret_key([0x22; 32]),
            test_context(),
            settings,
        )
        .unwrap();
        venue.submit(submit_req("o1", 1.35, 10.0)).unwrap();
        assert_sent_and_answered(&mut venue, "o1", WriteTime::Unmeasured);
    }

    #[test]
    fn shutdown_sweeps_resting_orders_and_executed_mode_fails_fast() {
        let signer = Ed25519Signer::from_secret_key([0x22; 32]);
        let transport = FakeTransport::new();
        let execute_calls = Arc::clone(&transport.execute_calls);
        let oid = order_id(Side::Buy, 1_350_000_000, 7);
        let market = fixtures::market().clearing_house.id.into_inner();
        let posted = proto_event(
            Deployment::mainnet().event_type("PostedOrder"),
            posted_order(market, 7, oid, Some(100), 10_000_000_000),
        );
        let canceled = proto_event(
            Deployment::mainnet().event_type("CanceledOrder"),
            canceled_order(market, 7, oid),
        );
        // 1) Post order; 2) Shutdown sweep cancel.
        let mut resp1 = ExecuteTransactionResponse::default();
        resp1.transaction = Some(executed_tx("post-tx", vec![posted]));
        transport.push_execute(Ok(resp1));
        let mut resp2 = ExecuteTransactionResponse::default();
        resp2.transaction = Some(executed_tx("sweep-tx", vec![canceled]));
        transport.push_execute(Ok(resp2));

        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        let mut venue = spawn_aftermath_perps_worker(
            test_adapter(),
            transport,
            signer,
            test_context(),
            settings,
        )
        .unwrap();
        venue.submit(submit_req("o1", 1.35, 10.0)).unwrap();
        let evs = wait_events(&mut venue, 1);
        assert!(matches!(evs.as_slice(), [OrderEvent::Accepted { .. }]));
        // Drop triggers graceful shutdown + automatic resting-order sweep PTB.
        drop(venue);
        let deadline = Instant::now() + Duration::from_secs(2);
        while *execute_calls.lock().unwrap() < 2 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(*execute_calls.lock().unwrap(), 2);

        // Executed-finality feed mode fails fast with an explicit unavailable error.
        let signer2 = Ed25519Signer::from_secret_key([0x33; 32]);
        let mut exec_settings = AftermathPerpsWorkerSettings::default();
        exec_settings.feed_mode = SuiFeedMode::Executed;
        exec_settings.stream_config = Some(AftermathStreamConfig {
            endpoint: "https://stream.aftermath.finance".to_owned(),
            api_key: None,
        });
        let mut venue2 = spawn_aftermath_perps_worker(
            test_adapter(),
            FakeTransport::new(),
            signer2,
            test_context(),
            exec_settings,
        )
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut stopped = None;
        while Instant::now() < deadline {
            let _ = venue2.poll();
            if let Err(err) = venue2.check_health() {
                stopped = Some(err.to_string());
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let err = stopped.expect("executed feed mode must fail fast until API ships");
        assert!(err.contains("not yet available"), "unexpected error: {err}");
    }

    #[test]
    fn a_held_budget_does_not_keep_the_fatal_sweep_from_cancelling_resting_orders() {
        let signer = Ed25519Signer::from_secret_key([0x44; 32]);
        let transport = FakeTransport::new();
        let execute_calls = Arc::clone(&transport.execute_calls);
        let oid = order_id(Side::Buy, 1_350_000_000, 7);
        let market = fixtures::market().clearing_house.id.into_inner();
        let posted = proto_event(
            Deployment::mainnet().event_type("PostedOrder"),
            posted_order(market, 7, oid, Some(100), 10_000_000_000),
        );
        // 1) The order rests. 2) The next submit is ambiguous and never
        // reconciles, so its budget stays held and the worker stops.
        // 3) The sweep after the stop must still go out.
        let mut resp1 = ExecuteTransactionResponse::default();
        resp1.transaction = Some(executed_tx("post-tx", vec![posted]));
        transport.push_execute(Ok(resp1));
        transport.push_execute(Err(Status::unavailable("network blip")));

        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        settings.reconcile_poll = Duration::from_millis(5);
        settings.reconcile_timeout = Duration::from_millis(30);
        let mut context = test_context();
        // Room for one budget in flight, not two.
        context.initial_sui_balance_mist = settings.gas_budget_mist + settings.gas_budget_mist / 2;
        let mut venue =
            spawn_aftermath_perps_worker(test_adapter(), transport, signer, context, settings)
                .unwrap();
        venue.submit(submit_req("o1", 1.35, 10.0)).unwrap();
        let evs = wait_events(&mut venue, 1);
        assert!(matches!(evs.as_slice(), [OrderEvent::Accepted { .. }]));
        venue.submit(submit_req("o2", 1.34, 10.0)).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while *execute_calls.lock().unwrap() < 3 && Instant::now() < deadline {
            let _ = venue.poll();
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(*execute_calls.lock().unwrap(), 3, "the sweep was not sent");
        assert!(venue.check_health().is_err());
    }

    #[test]
    fn an_order_goes_out_after_the_wallet_is_topped_up() {
        let signer = Ed25519Signer::from_secret_key([0x77; 32]);
        let transport = FakeTransport::new();
        let oid = order_id(Side::Buy, 1_350_000_000, 7);
        let market = fixtures::market().clearing_house.id.into_inner();
        let posted = proto_event(
            Deployment::mainnet().event_type("PostedOrder"),
            posted_order(market, 7, oid, Some(100), 10_000_000_000),
        );
        let mut resp = ExecuteTransactionResponse::default();
        resp.transaction = Some(executed_tx("post-tx", vec![posted]));
        transport.push_execute(Ok(resp));

        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        let mut context = test_context();
        context.initial_sui_balance_mist = settings.gas_budget_mist - 1;
        let mut venue =
            spawn_aftermath_perps_worker(test_adapter(), transport, signer, context, settings)
                .unwrap();
        venue.submit(submit_req("o1", 1.35, 10.0)).unwrap();
        let evs = wait_events(&mut venue, 1);
        assert!(matches!(evs.as_slice(), [OrderEvent::Accepted { .. }]), "{evs:?}");
    }

    #[test]
    fn an_order_short_of_gas_is_refused_when_the_balance_read_never_answers() {
        let signer = Ed25519Signer::from_secret_key([0x77; 32]);
        let mut transport = FakeTransport::new();
        transport.balance_read_hangs = true;
        let execute_calls = transport.execute_calls.clone();

        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        let mut context = test_context();
        context.initial_sui_balance_mist = settings.gas_budget_mist - 1;
        let mut venue =
            spawn_aftermath_perps_worker(test_adapter(), transport, signer, context, settings)
                .unwrap();
        venue.submit(submit_req("o1", 1.35, 10.0)).unwrap();
        let evs = wait_events(&mut venue, 1);
        assert!(
            matches!(
                evs.as_slice(),
                [OrderEvent::Rejected {
                    reason: RejectReason::NotSent(_),
                    ..
                }]
            ),
            "{evs:?}"
        );
        assert_eq!(*execute_calls.lock().unwrap(), 0);
    }

    /// Aftermath emits nothing when a resting order expires.
    #[test]
    fn a_checkpoint_past_an_orders_expiration_reports_it_expired() {
        use crate::sui::chain::CheckpointEvents;
        use crate::sui::exec::{Event as MoveEvent, Execution};

        // `posted_order`'s expiration.
        const EXPIRATION_MS: u64 = 1_796_792_597_381;
        let mut adapter = test_adapter();
        let request = OrderRequest::Submit(submit_req("o1", 1.35, 10.0));
        let batch = adapter
            .build(&[request], EXPIRATION_MS - 60_000, 1)
            .unwrap()
            .batch
            .unwrap();
        let oid = order_id(Side::Buy, 1_350_000_000, 7);
        let market = fixtures::market().clearing_house.id.into_inner();
        let posted = Execution {
            events: vec![MoveEvent {
                event_type: Deployment::mainnet().event_type("PostedOrder"),
                sender: None,
                contents: posted_order(market, 7, oid, Some(100), 10_000_000_000),
            }],
            ..Execution::default()
        };
        adapter.executed(&batch, &posted, 1).unwrap();

        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let mut venue =
            WorkerVenue::spawn("AftermathPerps", "checkpoints", tx, move |mut output| {
                for timestamp_ms in [EXPIRATION_MS, EXPIRATION_MS + 1] {
                    let checkpoint = CheckpointEvents {
                        sequence: 1,
                        digest: String::new(),
                        timestamp_ms,
                        events: Vec::new(),
                    };
                    let mut seen = BoundedSeenFills::new(1);
                    ingest_checkpoint_events(
                        &mut adapter,
                        "",
                        "",
                        &mut seen,
                        &checkpoint,
                        &mut output,
                    );
                }
            })
            .unwrap();
        let events = wait_events(&mut venue, 1);
        assert!(
            matches!(
                events.as_slice(),
                [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id.as_str() == "o1"
            ),
            "{events:?}"
        );
    }

    #[test]
    fn local_replace_refusal_times_only_child_not_parent() {
        let signer = Ed25519Signer::from_secret_key([0x55; 32]);
        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        let mut venue = spawn_aftermath_perps_worker(
            test_adapter(),
            FakeTransport::new(),
            signer,
            test_context(),
            settings,
        )
        .unwrap();
        let bad_replace = monte_execution::ReplaceOrderRequest {
            cancel: monte_execution::CancelOrderRequest {
                timestamp: 1,
                internal_order_id: "parent-1".into(),
                venue_order_id: Some("12345".into()),
                actor_id: ActorId::from("Quoter:q"),
                instrument: INSTRUMENT.into(),
                side: Side::Buy,
            },
            submit: submit_req("child-1", 0.0, 10.0), // invalid price -> locally refused
        };
        venue.replace(bad_replace).unwrap();
        let evs = wait_events(&mut venue, 2);
        assert_eq!(evs.len(), 2);
        let timings = wait_for_send_timings(&mut venue, 1, WriteTime::Unmeasured);
        assert_eq!(timings, vec![("child-1".into(), false)]);
        // Ensure no second bogus timing was emitted for parent-1.
        std::thread::sleep(Duration::from_millis(20));
        assert!(venue.poll_venue_times().is_empty());
    }

    #[test]
    fn stopped_worker_does_not_submit_subsequent_ptb_chunks() {
        let signer = Ed25519Signer::from_secret_key([0x66; 32]);
        let transport = FakeTransport::new();
        let execute_calls = Arc::clone(&transport.execute_calls);
        // Chunk 1 (IOC #1) fails with Ambiguous and times out reconciliation -> output.stop().
        transport.push_execute(Err(Status::unavailable("chunk 1 timeout")));
        let mut settings = AftermathPerpsWorkerSettings::default();
        settings.submit_policy = SubmitPolicy::Enabled;
        settings.reconcile_poll = Duration::from_millis(5);
        settings.reconcile_timeout = Duration::from_millis(25);
        let mut venue = spawn_aftermath_perps_worker(
            test_adapter(),
            transport,
            signer,
            test_context(),
            settings,
        )
        .unwrap();
        let mut ioc1 = submit_req("ioc-1", 1.35, 10.0);
        ioc1.order_type = OrderType::Ioc;
        ioc1.time_in_force = TimeInForce::Ioc;
        ioc1.post_only = false;
        let mut ioc2 = submit_req("ioc-2", 1.36, 10.0);
        ioc2.order_type = OrderType::Ioc;
        ioc2.time_in_force = TimeInForce::Ioc;
        ioc2.post_only = false;
        // Enqueue both taking orders back-to-back so they drain in one batch and split into 2 chunks.
        venue.submit(ioc1).unwrap();
        venue.submit(ioc2).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut rejected_ioc2 = false;
        while Instant::now() < deadline {
            for ev in venue.poll() {
                if matches!(
                    ev,
                    OrderEvent::Rejected {
                        ref internal_order_id,
                        reason: RejectReason::NotSent(_),
                        ..
                    } if internal_order_id.as_str() == "ioc-2"
                ) {
                    rejected_ioc2 = true;
                }
            }
            if rejected_ioc2 && venue.check_health().is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(rejected_ioc2, "chunk 2 should be locally rejected as NotSent");
        assert_eq!(
            *execute_calls.lock().unwrap(),
            1,
            "chunk 2 must not be submitted after chunk 1 stopped the worker"
        );
    }

    #[test]
    fn refresh_epoch_raises_executor_max_price_when_dynamic_rgp_increases() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let transport = FakeTransport::new();
            let mut executor = Executor::new(transport).with_gas_limits(GasLimits {
                max_budget: 50_000_000,
                max_price: 50, // lower than FakeTransport::epoch() RGP of 100
            });
            let mut context = test_context();
            context.reference_gas_price = 50;
            let mut gas_price = 50;
            let settings = AftermathPerpsWorkerSettings::default(); // gas_price_mist: None
            refresh_epoch(&mut executor, &mut context, &mut gas_price, &settings).await;
            assert_eq!(gas_price, 100);
            assert_eq!(executor.gas_limits().max_price, 100);
        });
    }
}
