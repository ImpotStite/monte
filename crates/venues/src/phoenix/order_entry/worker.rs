//! The `phoenix-oe` session: it signs and sends the tracker's transactions,
//! polls their statuses, and reads the `traderState` stream.
//!
//! A send that may have reached a node (a transport error, or a reply that
//! did not parse) is never signed again: its signature's status decides, and
//! once the chain's confirmed block height passes its blockhash's last valid
//! height without the signature landing, its orders are refused as not sent.
//! Only a confirmed status decides: a `processed` one, error or not, may be
//! on a fork that never confirms.

mod recovery;

use super::adapter::{CancelAdmit, Fault, Op, SentTx, Tracker};
use super::instructions::{MAX_CANCEL_IDS, MarketAccounts, PacketKind};
use super::multi_limit_order::{CondensedOrder, MultipleOrderPacket};
use super::reconcile::{failing_instruction, preflight_error, reject_reason};
use super::timing::ActionTimings;
use super::wire::{Payload, ServerFrame, TraderStateMessage, parse_frame, subscribe_message};
use crate::live_session::{
    Interrupt, RecoveryLimits, SessionEnd, Socket, connect, disconnected, read_frame,
    retry_until_or_shutdown, send_text, within,
};
use crate::solana::{
    BlockhashCache, Commitment, DEFAULT_LOADED_ACCOUNTS_DATA_SIZE_LIMIT, Instruction,
    MAX_V1_TX_BYTES, MessageV1, Pubkey, SendTransactionOptions, Signature, SignatureStatus,
    SolanaError, SolanaRpcClient, SolanaSigner, Transaction, TransactionConfigV1,
    recommended_priority_fee_lamports,
};
use crate::worker::{WorkerCommand, WorkerOutput, now_timestamp_ns};
use futures_util::{SinkExt, StreamExt};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{ExecutionError, RejectReason};
use serde_json::Value;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep};
use tokio_tungstenite::tungstenite::Message as WsMessage;

pub(crate) const VENUE: &str = "Phoenix";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const STATUS_POLL: Duration = Duration::from_millis(400);
const PING_INTERVAL: Duration = Duration::from_secs(20);
/// The server sends a snapshot at least every 30 s, so a stream with no
/// `traderState` message for this long has stopped reporting the account,
/// whatever pongs still come.
const SILENCE_LIMIT: Duration = Duration::from_secs(75);
/// How long a sent transaction may stay unresolved, its status unknown and
/// its blockhash not yet known to be expired, before the venue gives up.
const TX_RESOLVE_LIMIT: Duration = Duration::from_secs(150);
/// Commands taken at once and packed into as few transactions as fit.
const MAX_COMMANDS_PER_ROUND: usize = 64;
/// Phoenix instructions in one transaction, so its compute stays inside the
/// configured limit.
const MAX_PHOENIX_INSTRUCTIONS_PER_TX: usize = 4;
/// Post-only orders packed into one `PlaceMultiLimitOrder` instruction.
const MAX_MULTI_LIMIT_ORDERS: usize = 20;
/// Confirmation budget per shutdown sweep. A still-valid placement
/// requires another sweep even after the normal shutdown grace.
const SHUTDOWN_CANCEL_LIMIT: Duration = Duration::from_secs(10);
/// How often a cancel-all waiting to land is sent again, as the same bytes.
const REBROADCAST: Duration = Duration::from_millis(1_500);
/// Signatures in one `getSignatureStatuses` request, the RPC's limit.
const STATUS_CHUNK: usize = 256;
/// Distinct compute-unit limits a cancel-all cycles through, so two
/// cancel-alls under one blockhash are two transactions, not one signature.
const SWEEP_NONCES: u32 = 1_024;
/// How often the background poller refreshes `getRecentPrioritizationFees`.
const PRIORITY_FEE_REFRESH: Duration = Duration::from_secs(2);

fn shutdown_reason() -> RejectReason {
    RejectReason::NotSent("Phoenix order entry is shutting down".into())
}

/// What a send came to.
pub(crate) enum SendOutcome {
    /// A node took the transaction, or may have: its status decides. It went
    /// out at `started`.
    Sent { tx: SentTx, started: Timestamp },
    /// Nothing landed: refused before sending (`started` `None`), or by
    /// every node.
    Refused {
        reason: RejectReason,
        failing: Option<usize>,
        started: Option<Timestamp>,
    },
}

/// What the nodes made of one signed transaction.
enum Broadcast {
    Accepted,
    Refused {
        reason: RejectReason,
        failing: Option<usize>,
        reached_node: bool,
    },
}

/// Cached SIMD-0385 v1 priority fee in total lamports. Either fixed or
/// refreshed in the background by polling `getRecentPrioritizationFees`,
/// clamped to a ceiling.
pub(crate) struct PriorityFeeCache {
    current: Arc<AtomicU64>,
}

impl PriorityFeeCache {
    pub(crate) fn fixed(lamports: u64) -> Self {
        Self {
            current: Arc::new(AtomicU64::new(lamports)),
        }
    }

    /// Perform an initial non-fatal fetch, then spawn a background task on
    /// `handle` that refreshes the priority fee every [`PRIORITY_FEE_REFRESH`]
    /// until this cache is dropped.
    pub(crate) async fn start_polling(
        rpc: SolanaRpcClient,
        accounts: Vec<Pubkey>,
        compute_unit_limit: u32,
        max_priority_fee_lamports: u64,
    ) -> Self {
        let current = Arc::new(AtomicU64::new(0));
        if let Ok(samples) = rpc.get_recent_prioritization_fees(&accounts).await {
            let fee = recommended_priority_fee_lamports(
                &samples,
                compute_unit_limit,
                max_priority_fee_lamports,
            );
            current.store(fee, Ordering::Relaxed);
        }
        let weak = Arc::downgrade(&current);
        tokio::spawn(async move {
            let mut tick = interval(PRIORITY_FEE_REFRESH);
            tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            tick.tick().await;
            loop {
                tick.tick().await;
                let Some(slot) = weak.upgrade() else {
                    break;
                };
                if let Ok(samples) = rpc.get_recent_prioritization_fees(&accounts).await {
                    let fee = recommended_priority_fee_lamports(
                        &samples,
                        compute_unit_limit,
                        max_priority_fee_lamports,
                    );
                    slot.store(fee, Ordering::Relaxed);
                }
            }
        });
        Self { current }
    }

    pub(crate) fn current(&self) -> u64 {
        self.current.load(Ordering::Relaxed)
    }
}

/// Signs and sends Phoenix SIMD-0385 v1 transactions for one trader account.
pub(crate) struct TxSender {
    pub rpc: SolanaRpcClient,
    pub extra_urls: Vec<String>,
    pub blockhash: BlockhashCache,
    pub signer: SolanaSigner,
    pub accounts: MarketAccounts,
    pub options: SendTransactionOptions,
    pub compute_unit_limit: u32,
    pub priority_fee: PriorityFeeCache,
    /// Cancel-alls signed so far.
    pub sweeps: AtomicU32,
}

impl TxSender {
    /// The SIMD-0385 v1 header configuration, its compute-unit limit lowered
    /// by `nonce` for distinct cancel-all signatures.
    fn v1_config(&self, nonce: u32) -> TransactionConfigV1 {
        TransactionConfigV1 {
            priority_fee_lamports: Some(self.priority_fee.current()),
            compute_unit_limit: Some(self.compute_unit_limit.saturating_sub(nonce)),
            loaded_accounts_data_size_limit: Some(DEFAULT_LOADED_ACCOUNTS_DATA_SIZE_LIMIT),
            heap_size: None,
        }
    }

    fn is_multi_limit(ops: &[Op]) -> bool {
        ops.len() >= 2
            && ops.iter().all(|op| {
                matches!(
                    op,
                    Op::Place { packet, .. } if packet.kind == PacketKind::PostOnly
                )
            })
    }

    fn is_coalesced_cancels(ops: &[Op]) -> bool {
        ops.len() >= 2 && ops.iter().all(|op| matches!(op, Op::Cancel { .. }))
    }

    fn instructions(&self, ops: &[Op]) -> Vec<Instruction> {
        if Self::is_multi_limit(ops) {
            let mut packet = MultipleOrderPacket {
                client_order_id: ops.first().and_then(|op| match op {
                    Op::Place { packet, .. } => Some(packet.client_order_id),
                    _ => None,
                }),
                slide: false,
                ..MultipleOrderPacket::default()
            };
            for op in ops {
                if let Op::Place { packet: order, .. } = op {
                    let condensed = CondensedOrder {
                        price_in_ticks: order.price_in_ticks,
                        size_in_base_lots: order.num_base_lots,
                        last_valid_slot: None,
                    };
                    match order.side {
                        monte_core::Side::Buy => packet.bids.push(condensed),
                        monte_core::Side::Sell => packet.asks.push(condensed),
                    }
                }
            }
            return vec![self.accounts.place_multi_limit_order(&packet)];
        }
        if Self::is_coalesced_cancels(ops) {
            let ids: Vec<_> = ops
                .iter()
                .filter_map(|op| match op {
                    Op::Cancel { id, .. } => Some(*id),
                    _ => None,
                })
                .collect();
            return vec![self.accounts.cancel_orders_by_id(&ids)];
        }
        ops.iter()
            .map(|op| match op {
                Op::Place { packet, .. } => self.accounts.place(packet),
                Op::Cancel { id, .. } => self.accounts.cancel_orders_by_id(&[*id]),
                Op::CancelAll { .. } => self.accounts.cancel_all(),
            })
            .collect()
    }

    /// Whether `ops` fit in one signed SIMD-0385 v1 transaction.
    fn fits(&self, ops: &[Op]) -> bool {
        if Self::is_multi_limit(ops) {
            if ops.len() > MAX_MULTI_LIMIT_ORDERS {
                return false;
            }
        } else if Self::is_coalesced_cancels(ops) {
            if ops.len() > MAX_CANCEL_IDS {
                return false;
            }
        } else if ops.len() > MAX_PHOENIX_INSTRUCTIONS_PER_TX
            || ops.iter().filter(|op| op.takes()).count() > 1
        {
            return false;
        }
        MessageV1::compile(
            self.signer.pubkey(),
            &self.instructions(ops),
            [0; 32],
            self.v1_config(0),
        )
        .is_ok_and(|message| message.serialize().len() + 64 <= MAX_V1_TX_BYTES)
    }

    /// `ops`, packed into as few transactions as fit: cancels first
    /// (coalesced into one `CancelOrdersById` per transaction so a refused
    /// order cannot roll one back), then each cancel-all alone, then
    /// post-only orders (2+ packed into one `PlaceMultiLimitOrder`), then
    /// limit/IOC orders.
    pub(crate) fn pack(&self, ops: Vec<Op>) -> Vec<Vec<Op>> {
        let (mut cancels, mut sweeps, mut post_only, mut other_places) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for op in ops {
            match op {
                Op::Cancel { .. } => cancels.push(op),
                Op::CancelAll { .. } => sweeps.push(vec![op]),
                Op::Place { packet, .. } if packet.kind == PacketKind::PostOnly => {
                    post_only.push(op);
                }
                Op::Place { .. } => other_places.push(op),
            }
        }
        let mut batches = self.pack_in_order(std::mem::take(&mut cancels));
        batches.append(&mut sweeps);
        batches.extend(self.pack_in_order(std::mem::take(&mut post_only)));
        batches.extend(self.pack_in_order(std::mem::take(&mut other_places)));
        batches
    }

    fn pack_in_order(&self, ops: Vec<Op>) -> Vec<Vec<Op>> {
        let mut batches: Vec<Vec<Op>> = Vec::new();
        for op in ops {
            if let Some(last) = batches.last_mut() {
                last.push(op);
                if self.fits(last) {
                    continue;
                }
                let op = last.pop().expect("just pushed");
                batches.push(vec![op]);
            } else {
                batches.push(vec![op]);
            }
        }
        batches
    }

    /// Sign `ops` under the cached blockhash. A transaction holding a
    /// cancel-all gets a compute-unit limit of its own, so every cancel-all
    /// signs to a new signature.
    async fn sign(
        &self,
        ops: &[Op],
        check: impl Fn() -> Result<(), RejectReason>,
    ) -> Result<(Transaction, SentTx), RejectReason> {
        check()?;
        let info =
            self.blockhash.get(&self.rpc).await.map_err(|error| {
                RejectReason::NotSent(format!("cannot fetch a blockhash: {error}"))
            })?;
        check()?;
        let nonce = if ops.iter().any(Op::is_cancel_all) {
            self.sweeps.fetch_add(1, Ordering::Relaxed) % SWEEP_NONCES + 1
        } else {
            0
        };
        let tx = Transaction::new_v1_signed(
            &self.signer,
            &self.instructions(ops),
            info.blockhash,
            self.v1_config(nonce),
        )
        .map_err(|error| RejectReason::NotSent(format!("cannot sign the transaction: {error}")))?;
        let coalesced = Self::is_multi_limit(ops) || Self::is_coalesced_cancels(ops);
        let sent = SentTx::new(
            tx.signature().to_string(),
            info.blockhash,
            info.last_valid_block_height,
            ops.to_vec(),
            0,
            coalesced,
        );
        check()?;
        Ok((tx, sent))
    }

    async fn broadcast(&self, tx: &Transaction, sent: &SentTx) -> Broadcast {
        match self
            .rpc
            .send_transaction_fanout(tx, self.options, &self.extra_urls)
            .await
        {
            Ok(_) => Broadcast::Accepted,
            Err(error) if error.is_blockhash_not_found() => {
                self.blockhash.invalidate_if(sent.blockhash);
                Broadcast::Refused {
                    reason: RejectReason::NotSent(format!(
                        "the node did not know the blockhash: {error}"
                    )),
                    failing: None,
                    reached_node: true,
                }
            }
            Err(error @ SolanaError::Rpc { code: -32429, .. }) => Broadcast::Refused {
                reason: RejectReason::RateLimited(format!("Phoenix send rate limited: {error}")),
                failing: None,
                reached_node: true,
            },
            Err(error @ SolanaError::Rpc { .. }) => {
                let simulated = preflight_error(&error);
                Broadcast::Refused {
                    failing: simulated
                        .and_then(failing_instruction)
                        .and_then(|ix| sent.op_at(ix)),
                    reason: simulated.map_or_else(
                        || RejectReason::VenueError(format!("Phoenix send refused: {error}")),
                        reject_reason,
                    ),
                    reached_node: true,
                }
            }
            Err(error @ (SolanaError::Transport(_) | SolanaError::Decode(_))) => {
                crate::events::order_state_unknown(
                    VENUE,
                    format_args!(
                        "send of {} may have reached a node ({error}); its status decides",
                        sent.signature
                    ),
                );
                Broadcast::Accepted
            }
            Err(error) => Broadcast::Refused {
                reason: RejectReason::NotSent(error.to_string()),
                failing: None,
                reached_node: false,
            },
        }
    }

    async fn send(&self, ops: &[Op], check: impl Fn() -> Result<(), RejectReason>) -> SendOutcome {
        let (tx, sent) = match self.sign(ops, check).await {
            Ok(signed) => signed,
            Err(reason) => {
                return SendOutcome::Refused {
                    reason,
                    failing: None,
                    started: None,
                };
            }
        };
        // Timed from here: after the blockhash fetch and the signing.
        let started = now_timestamp_ns();
        match self.broadcast(&tx, &sent).await {
            Broadcast::Accepted => SendOutcome::Sent { tx: sent, started },
            Broadcast::Refused {
                reason,
                failing,
                reached_node,
            } => SendOutcome::Refused {
                reason,
                failing,
                started: reached_node.then_some(started),
            },
        }
    }

    /// Send a `CancelAll` and wait until it lands, fails, or `limit` passes.
    /// Returns the slot it landed in.
    pub(crate) async fn cancel_all_and_confirm(&self, limit: Duration) -> Result<u64, String> {
        let deadline = Instant::now() + limit;
        within(limit, "Phoenix cancel-all", self.sweep_until(deadline)).await
    }

    async fn sweep_until(&self, deadline: Instant) -> Result<u64, String> {
        loop {
            // A history miss can prove expiry immediately on every attempt.
            if Instant::now() >= deadline {
                return Err("timed out waiting for Phoenix cancel-all".into());
            }
            let refused = match self
                .sign(&[Op::CancelAll { orders: vec![] }], || Ok(()))
                .await
            {
                Ok((tx, sent)) => match self.broadcast(&tx, &sent).await {
                    Broadcast::Accepted => match self.wait_landed(&tx, &sent, deadline).await? {
                        Some((slot, None)) => return Ok(slot),
                        Some((_, Some(err))) => {
                            return Err(format!("Phoenix cancel-all failed: {err}"));
                        }
                        None => continue,
                    },
                    Broadcast::Refused { reason, .. } => reason,
                },
                Err(reason) => reason,
            };
            if Instant::now() >= deadline {
                return Err(format!("Phoenix cancel-all refused: {refused:?}"));
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    // Only an explicit miss from a sufficiently recent node proves expiry.
    // A processed signature can still confirm, even after blockhash expiry.
    async fn expiry_status(
        &self,
        signature: Signature,
        slot: u64,
    ) -> Option<Option<SignatureStatus>> {
        let (context, statuses) = self
            .rpc
            .signature_statuses_at(&[signature], true)
            .await
            .ok()?;
        match statuses.into_iter().next()? {
            Some(status) if landed(&status) => Some(Some(status)),
            None if context >= slot => Some(None),
            _ => None,
        }
    }

    /// `Some((slot, err))` once `tx` lands (`err` `None` for success),
    /// `None` once its blockhash expired unlanded, or an error at
    /// `deadline`. Until then the same signed bytes go out again every
    /// [`REBROADCAST`], so one lost packet does not lose it.
    async fn wait_landed(
        &self,
        tx: &Transaction,
        sent: &SentTx,
        deadline: Instant,
    ) -> Result<Option<(u64, Option<Value>)>, String> {
        let signature = parse_signature(&sent.signature)?;
        let mut last_send = Instant::now();
        loop {
            if let Ok(statuses) = self.rpc.get_signature_statuses(&[signature], false).await
                && let Some(Some(status)) = statuses.into_iter().next()
                && landed(&status)
            {
                return Ok(Some((status.slot, status.err)));
            }
            if let Ok((height, slot)) = self.rpc.confirmed_height_and_slot().await
                && height > sent.last_valid_block_height
            {
                // Once more, through the node's history, before calling it lost.
                match self.expiry_status(signature, slot).await {
                    Some(Some(status)) => return Ok(Some((status.slot, status.err))),
                    Some(None) => {
                        self.blockhash.invalidate_if(sent.blockhash);
                        return Ok(None);
                    }
                    None => {}
                }
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out waiting for Phoenix transaction {} to land",
                    sent.signature
                ));
            }
            if last_send.elapsed() >= REBROADCAST {
                let _ = self
                    .rpc
                    .send_transaction_fanout(tx, self.options, &self.extra_urls)
                    .await;
                last_send = Instant::now();
            }
            sleep(STATUS_POLL).await;
        }
    }
}

fn parse_signature(text: &str) -> Result<Signature, String> {
    Signature::from_str(text).map_err(|error| format!("bad signature {text}: {error}"))
}

/// Whether a status is confirmed: final enough to act on its error or read
/// the stream against.
pub(super) fn landed(status: &SignatureStatus) -> bool {
    match status.confirmation_status {
        Some(Commitment::Confirmed | Commitment::Finalized) => true,
        Some(Commitment::Processed) => false,
        None => status.confirmations == Some(None),
    }
}

/// Connect, subscribe to `traderState`, and wait for the first snapshot.
pub(crate) async fn open_socket(
    ws_url: &str,
    authority: &str,
    trader_pda_index: u8,
) -> Result<(Socket, TraderStateMessage), String> {
    let mut socket = connect(ws_url).await?;
    send_text(&mut socket, subscribe_message(authority, trader_pda_index)).await?;
    let snapshot = within(
        HANDSHAKE_TIMEOUT,
        "the Phoenix traderState snapshot",
        async {
            loop {
                let frame = socket.next().await;
                let Some(text) = read_frame(&mut socket, frame, VENUE).await? else {
                    continue;
                };
                match parse_frame(&text)? {
                    ServerFrame::Error(error) => {
                        return Err(format!("Phoenix refused the subscription: {error}"));
                    }
                    ServerFrame::TraderState(message)
                        if message.authority == authority
                            && message.trader_pda_index == trader_pda_index
                            && matches!(message.payload, Payload::Snapshot(_)) =>
                    {
                        return Ok(message);
                    }
                    _ => {}
                }
            }
        },
    )
    .await?;
    Ok((socket, snapshot))
}

pub(crate) struct Session {
    pub http: reqwest::Client,
    pub rest_url: String,
    pub sender: Arc<TxSender>,
    pub tracker: Tracker,
    pub commands: mpsc::Receiver<WorkerCommand>,
    pub output: WorkerOutput,
    pub(super) untimed: ActionTimings,
    pub socket: Option<Socket>,
    pub ws_url: String,
    pub authority: String,
    pub trader_pda_index: u8,
    pub limits: RecoveryLimits,
    pub shutdown_grace: Duration,
    pub sent_at: HashMap<String, Instant>,
}

impl Session {
    pub(crate) async fn run(mut self) {
        loop {
            match self.run_connected().await {
                SessionEnd::Shutdown => {
                    self.shutdown_cancel(false).await;
                    self.untimed.drain(&self.output);
                    return;
                }
                SessionEnd::Fatal { error, .. } => {
                    self.fail(error).await;
                    return;
                }
                SessionEnd::Disconnected(reason) => {
                    crate::events::connection_dropped(VENUE, &reason);
                    self.socket = None;
                    match self.reconnect().await {
                        Ok(()) => crate::events::connection_restored(VENUE),
                        Err(Interrupt::Shutdown) => {
                            self.shutdown_cancel(false).await;
                            self.untimed.drain(&self.output);
                            return;
                        }
                        Err(Interrupt::Lost(error)) => {
                            self.fail(ExecutionError::new(format!(
                                "Phoenix reconnect failed: {error}"
                            )))
                            .await;
                            return;
                        }
                        Err(Interrupt::Failed(error)) => {
                            self.fail(error).await;
                            return;
                        }
                    }
                }
            }
        }
    }

    async fn run_connected(&mut self) -> SessionEnd {
        let mut poll = interval(STATUS_POLL);
        poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut ping = interval(PING_INTERVAL);
        ping.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut last_data = Instant::now();
        loop {
            let Some(socket) = self.socket.as_mut() else {
                return disconnected("the Phoenix socket is gone".to_string());
            };
            tokio::select! {
                biased;
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return SessionEnd::Shutdown;
                    };
                    let mut commands = vec![command];
                    while commands.len() < MAX_COMMANDS_PER_ROUND
                        && let Ok(command) = self.commands.try_recv()
                    {
                        commands.push(command);
                    }
                    self.handle_commands(commands).await;
                }
                frame = socket.next() => {
                    match read_frame(socket, frame, VENUE).await {
                        Ok(Some(text)) => match self.on_frame(&text).await {
                            Ok(true) => last_data = Instant::now(),
                            Ok(false) => {}
                            Err(end) => return end,
                        },
                        Ok(None) => {}
                        Err(error) => return disconnected(error),
                    }
                }
                _ = poll.tick() => {
                    if let Err(end) = self.poll(None).await {
                        return end;
                    }
                }
                _ = ping.tick() => {
                    if last_data.elapsed() > SILENCE_LIMIT {
                        return disconnected(format!(
                            "Phoenix traderState silent for {}s",
                            SILENCE_LIMIT.as_secs()
                        ));
                    }
                    if let Some(socket) = self.socket.as_mut()
                        && let Err(error) = socket.send(WsMessage::Ping(Vec::new().into())).await
                    {
                        return disconnected(format!("Phoenix ping failed: {error}"));
                    }
                }
            }
        }
    }

    async fn handle_commands(&mut self, commands: Vec<WorkerCommand>) {
        let now = now_timestamp_ns();
        let mut ops = Vec::new();
        let mut events = Vec::new();
        for command in &commands {
            self.untimed.take(command, now);
            match command {
                WorkerCommand::Submit(_) if self.commands.is_closed() => {
                    events.extend(command.rejected(now, shutdown_reason()));
                }
                WorkerCommand::Submit(request) => match self.tracker.admit_submit(request, now) {
                    Ok(op) => ops.push(op),
                    Err(answer) => events.extend(answer),
                },
                // `ModifySupport::Unsupported`: the parent keeps resting.
                WorkerCommand::Replace(_) => {
                    let reason = RejectReason::InvalidOrder(
                        "Phoenix order entry does not modify orders".to_string(),
                    );
                    events.extend(command.rejected(now, reason));
                }
                WorkerCommand::Cancel(request) => match self.tracker.admit_cancel(request, now) {
                    CancelAdmit::Send(op) => ops.push(op),
                    CancelAdmit::Deferred => {}
                    CancelAdmit::Answered(answer) => events.extend(answer),
                },
                WorkerCommand::CancelAll(requests) => {
                    let (op, answer) = self.tracker.admit_cancel_all(requests, now);
                    ops.extend(op);
                    events.extend(answer);
                }
            }
        }
        self.output.emit_all(events);
        self.send_ops(ops).await;
    }

    async fn send_ops(&mut self, ops: Vec<Op>) {
        for batch in self.sender.pack(ops) {
            self.send_batch(batch).await;
        }
        self.settle_untimed();
    }

    fn settle_untimed(&mut self) {
        let tracker = &self.tracker;
        self.untimed
            .settle(&self.output, |id| tracker.awaits_send(id));
    }

    async fn send_batch(&mut self, ops: Vec<Op>) {
        let ids: Vec<InternalOrderId> = ops
            .iter()
            .flat_map(|op| op.timed_ids().into_iter().cloned())
            .collect();
        // Shutdown can start during an earlier batch or a blockhash fetch.
        // Once broadcast starts, always track its outcome for the final sweep.
        let placing = ops.iter().any(|op| op.placed().is_some());
        let check = || {
            if placing && self.commands.is_closed() {
                Err(shutdown_reason())
            } else {
                Ok(())
            }
        };
        match self.sender.send(&ops, check).await {
            SendOutcome::Sent { tx, started } => {
                self.untimed.sent(&ids, started, Some(&tx.signature));
                self.sent_at.insert(tx.signature.clone(), Instant::now());
                self.tracker.sent(tx);
            }
            SendOutcome::Refused {
                reason,
                failing,
                started,
            } => {
                let now = now_timestamp_ns();
                if let Some(started) = started {
                    self.untimed.sent(&ids, started, None);
                }
                let events = self.tracker.refuse(&ops, &reason, failing, None, now);
                self.output.emit_all(events);
            }
        }
    }

    /// Apply one text frame; `true` if it was a `traderState` message for
    /// this account.
    async fn on_frame(&mut self, text: &str) -> Result<bool, SessionEnd> {
        let message = match parse_frame(text) {
            Ok(ServerFrame::TraderState(message)) => message,
            Ok(ServerFrame::Error(error)) => {
                return Err(disconnected(format!("Phoenix stream error: {error}")));
            }
            Ok(_) => return Ok(false),
            Err(error) => return Err(fatal(error)),
        };
        if message.authority != self.authority || message.trader_pda_index != self.trader_pda_index
        {
            return Ok(false);
        }
        self.apply(&message)?;
        self.settle_untimed();
        self.send_ready_cancels().await;
        Ok(true)
    }

    fn apply(&mut self, message: &TraderStateMessage) -> Result<(), SessionEnd> {
        match self
            .tracker
            .on_message(message, now_timestamp_ns(), Instant::now().into_std())
        {
            Ok(events) => {
                self.output.emit_all(events);
                Ok(())
            }
            Err(Fault::Resync(reason)) => Err(disconnected(reason)),
            Err(Fault::Fatal(reason)) => Err(fatal(reason)),
        }
    }

    async fn send_ready_cancels(&mut self) {
        let ready = self.tracker.take_ready_cancels();
        if !ready.is_empty() {
            self.send_ops(ready).await;
        }
    }

    async fn poll(&mut self, recovery_deadline: Option<Instant>) -> Result<(), SessionEnd> {
        let unlanded = self.tracker.unlanded();
        if !unlanded.is_empty() {
            self.poll_statuses(unlanded, recovery_deadline).await?;
            if let Some((signature, _)) = self
                .sent_at
                .iter()
                .find(|(_, sent)| sent.elapsed() > TX_RESOLVE_LIMIT)
            {
                return Err(fatal(format!(
                    "cannot learn whether Phoenix transaction {signature} landed"
                )));
            }
        }
        let events = self
            .tracker
            .on_tick(now_timestamp_ns(), Instant::now().into_std())
            .map_err(fatal)?;
        self.output.emit_all(events);
        self.send_ready_cancels().await;
        self.settle_untimed();
        Ok(())
    }

    async fn poll_statuses(
        &mut self,
        unlanded: Vec<(String, [u8; 32], u64)>,
        deadline: Option<Instant>,
    ) -> Result<(), SessionEnd> {
        let mut unconfirmed = Vec::new();
        for chunk in unlanded.chunks(STATUS_CHUNK) {
            let Ok(signatures) = chunk
                .iter()
                .map(|(signature, _, _)| parse_signature(signature))
                .collect::<Result<Vec<_>, _>>()
            else {
                return Ok(());
            };
            self.untimed
                .polling(chunk, now_timestamp_ns(), &self.output);
            let statuses = match recovery::read(
                deadline,
                &mut self.commands,
                &self.output,
                self.sender.rpc.get_signature_statuses(&signatures, false),
            )
            .await?
            {
                Ok(statuses) => statuses,
                Err(error) => {
                    crate::events::order_state_unknown(
                        VENUE,
                        format_args!("status poll failed: {error}"),
                    );
                    continue;
                }
            };
            for (tx, status) in chunk.iter().zip(statuses) {
                match status {
                    Some(status) if landed(&status) => self.on_status(&tx.0, &status),
                    _ => unconfirmed.push(tx.clone()),
                }
            }
        }
        if unconfirmed.is_empty() {
            return Ok(());
        }
        // Past its last valid height at confirmed commitment, an unconfirmed
        // transaction can no longer land.
        let Ok((height, slot)) = recovery::read(
            deadline,
            &mut self.commands,
            &self.output,
            self.sender.rpc.confirmed_height_and_slot(),
        )
        .await?
        else {
            return Ok(());
        };
        for (signature, blockhash, last_valid) in unconfirmed {
            if height <= last_valid {
                continue;
            }
            // Once more, through the node's history, before calling it lost.
            let Ok(parsed) = parse_signature(&signature) else {
                continue;
            };
            match recovery::read(
                deadline,
                &mut self.commands,
                &self.output,
                self.sender.expiry_status(parsed, slot),
            )
            .await?
            {
                Some(Some(status)) => self.on_status(&signature, &status),
                Some(None) => {
                    self.sender.blockhash.invalidate_if(blockhash);
                    self.sent_at.remove(&signature);
                    let reason = RejectReason::NotSent(format!(
                        "Phoenix transaction {signature} expired without landing"
                    ));
                    let events = self
                        .tracker
                        .not_landed(&signature, reason, now_timestamp_ns());
                    self.output.emit_all(events);
                }
                None => {}
            }
        }
        Ok(())
    }

    /// A confirmed status: the transaction failed, or landed.
    fn on_status(&mut self, signature: &str, status: &SignatureStatus) {
        self.sent_at.remove(signature);
        if let Some(err) = &status.err {
            let events = self.tracker.failed(signature, err, now_timestamp_ns());
            self.output.emit_all(events);
        } else {
            self.tracker
                .landed(signature, status.slot, Instant::now().into_std());
        }
    }

    /// Keep sweeping while unresolved placements can still reach the
    /// market. The shared sweep clock keeps a slow status read in flight.
    async fn shutdown_cancel(&mut self, always: bool) {
        if !always
            && !self.tracker.has_live_orders()
            && self.tracker.pending_placements() == 0
            && !self.tracker.pending_sweep()
        {
            return;
        }
        let sender = Arc::clone(&self.sender);
        let deadline = Instant::now() + TX_RESOLVE_LIMIT;
        let outstanding = self.tracker.unlanded();
        if !outstanding.is_empty() {
            // Avoid a redundant sweep for already confirmed placements,
            // without delaying cancellation behind an unhealthy node.
            let _ = tokio::time::timeout(STATUS_POLL, self.poll_statuses(outstanding, None)).await;
        }
        let mut sweeps = Vec::new();
        let mut interim = async || {
            match sender
                .send(&[Op::CancelAll { orders: vec![] }], || Ok(()))
                .await
            {
                SendOutcome::Sent { tx, .. } => sweeps.push(tx),
                SendOutcome::Refused { reason, .. } => crate::events::order_cancel_failed(
                    Some(VENUE),
                    None,
                    format_args!("{reason:?}"),
                ),
            }
            Ok::<(), ()>(())
        };
        while self.tracker.pending_placements() > 0 {
            let pending = self.tracker.pending_placements();
            let settle = async {
                let _ = interim().await;
                let mut schedule = crate::recovery::driver::SweepSchedule::new(REBROADCAST);
                let _ = schedule
                    .during(
                        async {
                            while self.tracker.pending_placements() == pending {
                                sleep(STATUS_POLL).await;
                                let _ = self.poll_statuses(self.tracker.unlanded(), None).await;
                            }
                        },
                        &mut interim,
                    )
                    .await;
            };
            if tokio::time::timeout_at(deadline, settle).await.is_err() {
                let error = format!(
                    "Phoenix shutdown cannot verify {pending} outstanding placement transactions"
                );
                // One can still land after the final cancel below.
                crate::events::order_left_resting(VENUE, &error);
                self.output.cleanup_failed(ExecutionError::new(error));
                break;
            }
        }
        let cancel_limit = SHUTDOWN_CANCEL_LIMIT.min(self.shutdown_grace);
        if let Err(error) = sender.cancel_all_and_confirm(cancel_limit).await {
            let error = format!("Phoenix shutdown cancel-all failed: {error}");
            crate::events::order_left_resting(VENUE, &error);
            self.output.cleanup_failed(ExecutionError::new(error));
        }
        // Landing the final sweep does not order it after older signatures.
        // A still-valid cancel-all could cancel the next session's orders.
        for tx in sweeps {
            self.tracker.sent(tx);
        }
        let settle = async {
            while self.tracker.pending_sweep() {
                let _ = self.poll_statuses(self.tracker.unlanded(), None).await;
                if self.tracker.pending_sweep() {
                    sleep(STATUS_POLL).await;
                }
            }
        };
        if tokio::time::timeout_at(deadline, settle).await.is_err() {
            self.output.cleanup_failed(ExecutionError::new(
                "Phoenix shutdown cannot verify outstanding cancel-all transactions",
            ));
        }
    }

    /// Stop the venue first, so a bot trading other venues stops them
    /// without waiting out this one's cancel-all; then sweep the book.
    async fn fail(&mut self, error: ExecutionError) {
        self.output.stop(error);
        self.shutdown_cancel(true).await;
        self.untimed.drain(&self.output);
        crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output).await;
    }
}

fn fatal(reason: String) -> SessionEnd {
    SessionEnd::Fatal {
        error: ExecutionError::new(reason),
        connected: true,
    }
}
