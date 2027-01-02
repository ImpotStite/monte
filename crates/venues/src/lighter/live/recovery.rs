//! Recovering a lost connection, or a batch whose reply never came, without
//! stopping the strategy.
//!
//! Transaction outcomes, order updates, and trades sent while the connection
//! was down are gone, so recovery first makes the account's orders final,
//! then reads how each ended:
//!
//! 1. Reconnect and subscribe, read the API key's nonce again (a batch in
//!    flight may or may not have consumed some), and cancel every order on
//!    the market. Split keys cancel by client ID on the original key so
//!    a late cancel cannot sweep another key's new quotes.
//! 2. Settle each open order from the account's active and recently ended
//!    orders, and count the trades it missed from the trade history, read
//!    back to the oldest open order's submission. Trades already counted are
//!    skipped by ID. An order ends once the venue shows it ended and its
//!    trades add up to what the venue says it filled.
//! 3. Check that the account's position is what the counted trades add up
//!    to. A mismatch means something was missed, and is fatal.
//!
//! A placement still queued when the connection dropped never went out, so it
//! is rejected at once. One sent but never shown may or may not have arrived;
//! absence never proves rejection. A failed placement or an applied cancel
//! using its nonce can prove rejection. Stop on unresolved exposure at the deadline.
//!
//! While recovering, the strategy's submits are refused rather than queued,
//! so no quote goes out at a stale price, and its cancels are recorded as
//! requested: the cancel-all already covers them.

use super::super::orders::{CancelAction, ClientIndex, MAX_BATCH, recovery::Recovery};
use super::{Session, VENUE, open_session};
use crate::events::Attempt;
use crate::live_session::{SessionEnd, fatal, next_json, position_confirmed, retry_until};
use crate::recovery::{Action, Reply, Step, driver::SweepSchedule};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use std::future::{pending, ready};
use tokio::time::{Instant, sleep_until, timeout_at};

/// Trades read back before the oldest open order's submission, for clock
/// skew between this host and the venue.
pub(super) const TRADE_LOOKBACK_MS: u64 = 5_000;

/// Eight lookups per one-second poll cover a 50-order batch in seven
/// rounds while bounding additional traffic during a disconnect.
const LOOKUPS_PER_POLL: usize = 8;
/// One full batch at most, including failed and timed-out attempts. At 300
/// weight per lookup this caps optional traffic at 15,000 per episode.
const MAX_LOOKUPS: usize = 50;

impl Session {
    /// Reconnect and settle every open order. An error ends the session.
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_dropped_with(VENUE, self.orders.open_orders().len(), &reason);
        let lost = self.orders.lose_connection(now_timestamp_ns());
        self.output.emit_all(lost);
        let started = Instant::now();
        let since = self
            .orders
            .oldest_open_ms()
            .map(|ms| ms.saturating_sub(TRADE_LOOKBACK_MS));
        let mut recovery = Recovery::start(&mut self.orders, self.limits).map_err(fatal)?;
        let mut mismatch = None;
        let mut remaining = MAX_LOOKUPS;
        let mut attempted = std::collections::HashSet::new();
        while let Some(step) = recovery.episode.step {
            let deadline = recovery.episode.deadline();
            let expired = || fatal(ExecutionError::new("Lighter recovery deadline exceeded"));
            if Instant::now() >= deadline {
                return Err(mismatch.map(fatal).unwrap_or_else(expired));
            }
            let actions = match step {
                Step::Connect => {
                    timeout_at(
                        deadline,
                        retry_until(deadline, Attempt::Reconnect("Lighter"), async || {
                            self.reconnect(&mut recovery).await
                        }),
                    )
                    .await
                    .map_err(|_| expired())?
                    .map_err(|e| fatal(ExecutionError::new(e)))?;
                    recovery.episode.reply(Reply::Connected).map_err(fatal)?
                }
                Step::Read => {
                    let market = self.orders.units().market_index;
                    let token = self
                        .auth
                        .get(&mut self.orders)
                        .map_err(|e| fatal(ExecutionError::new(e)))?;
                    let rest = self.rest.clone();
                    let read = async {
                        let inactive = rest.inactive_orders(market, &token).await;
                        let trades = match since {
                            Some(since) => rest.trades_since(market, since, &token).await,
                            None => Ok(Vec::new()),
                        };
                        let active = rest.active_orders(Some(market), &token).await;
                        (inactive, trades, active)
                    };
                    let (inactive, trades, active) =
                        timeout_at(deadline, self.protected(&recovery, read))
                            .await
                            .map_err(|_| mismatch.take().map(fatal).unwrap_or_else(expired))??;
                    let read = |result: Result<Vec<serde_json::Value>, String>| {
                        result
                            .inspect_err(|e| {
                                crate::events::connection_recovery_failed(VENUE, "reads", e)
                            })
                            .ok()
                    };
                    // Validate frames already queued during the REST pass in
                    // the same batch, even if the socket subsequently closed.
                    let connection = self.collect_ready(&mut recovery);
                    let (events, actions) = recovery
                        .reconcile(
                            &mut self.orders,
                            read(active),
                            read(inactive),
                            read(trades),
                            now_timestamp_ns(),
                        )
                        .map_err(|error| {
                            // The deadline can also expire inside the manager
                            // after the retry read has already returned.
                            match &mismatch {
                                Some(previous) => fatal(ExecutionError::new(format!(
                                    "{error} (last position check was unsuccessful. {previous})"
                                ))),
                                None => fatal(error),
                            }
                        })?;
                    self.output.emit_all(events);
                    if let Err(reason) = connection {
                        self.lost_again(&mut recovery, reason)?;
                        continue;
                    }
                    actions
                }
                Step::Position => {
                    let rest = self.rest.clone();
                    let Some(read) = self
                        .monitor(&mut recovery, deadline, rest.account())
                        .await?
                    else {
                        continue;
                    };
                    let read = read.and_then(|account| self.orders.account_position(&account));
                    mismatch = position_confirmed(
                        VENUE,
                        read.clone(),
                        self.orders.position(),
                        true,
                        |p| self.orders.position_text(p),
                    )
                    .err();
                    recovery
                        .episode
                        .reply(read.map_or(Reply::Failed, Reply::Position))
                        .map_err(|e| fatal(mismatch.take().unwrap_or(e)))?
                }
                Step::Drain => {
                    while let Ok(command) = self.commands.try_recv() {
                        self.output.answered_locally(&command);
                        self.on_recovery_command(command);
                        if Instant::now() >= deadline {
                            return Err(expired());
                        }
                    }
                    // Check frames already queued behind the position reply.
                    if self
                        .monitor(&mut recovery, deadline, ready(()))
                        .await?
                        .is_none()
                    {
                        continue;
                    }
                    recovery.episode.reply(Reply::Drained).map_err(fatal)?
                }
                Step::Arm => return Err(fatal(ExecutionError::new("unexpected Lighter re-arm"))),
            };
            for action in actions {
                self.sweep(&recovery, &action, step == Step::Connect)
                    .await?;
            }
            // The secondary transport is only needed for live submissions.
            // Start protection first and keep sweeping through its handshake.
            if step == Step::Connect && self.taker.is_some() {
                let url = self.websocket_url.clone();
                let until = recovery.episode.deadline();
                let connect = retry_until(until, Attempt::Reconnect("Lighter"), async || {
                    super::connect(&url).await
                });
                let socket = timeout_at(until, self.protected(&recovery, connect))
                    .await
                    .map_err(|_| expired())??
                    .map_err(|e| fatal(ExecutionError::new(e)))?;
                let taker = self.taker.as_mut().expect("split-key session");
                taker.socket = socket;
                taker.last_frame = Instant::now();
            }
            if matches!(
                (step, recovery.episode.step),
                (Step::Read, Some(Step::Read))
                    | (Step::Position, Some(Step::Position | Step::Read))
            ) {
                let poll = (Instant::now() + self.limits.poll).min(recovery.episode.deadline());
                // Use only the existing wait between reads. Never delay the next
                // snapshot or the position check for optional evidence.
                if remaining == 0 {
                    self.monitor(&mut recovery, poll, pending::<()>()).await?;
                    continue;
                }
                // Recompute priorities after each sweep. A newly accepted retry
                // can now outrank a fallback queued before the last reconnect.
                let mut batch = recovery.lookup_hashes(&self.orders);
                if batch.iter().all(|hash| attempted.contains(hash)) {
                    attempted.clear();
                }
                batch.retain(|hash| !attempted.contains(hash));
                batch.truncate(LOOKUPS_PER_POLL.min(remaining));
                let rest = self.rest.clone();
                let mut replies = Vec::new();
                let lookup = async {
                    // A queued disconnect can win monitor's select before
                    // this future is polled. Charge only when dispatch starts.
                    remaining -= batch.len();
                    attempted.extend(batch.iter().cloned());
                    let mut requests: FuturesUnordered<_> =
                        batch.iter().map(|hash| rest.transaction(hash)).collect();
                    while let Some(result) = requests.next().await {
                        match result {
                            Ok(reply) => replies.extend(reply),
                            // Stop optional traffic for this episode. The
                            // account and order reads must still run.
                            Err(_) => remaining = 0,
                        }
                    }
                    pending::<()>().await
                };
                self.monitor(&mut recovery, poll, lookup).await?;
                for tx in replies {
                    recovery.observe_transaction(tx);
                }
            }
        }
        recovery.finish(&mut self.orders);
        self.last_frame = Instant::now();
        self.opened = Instant::now();
        crate::events::connection_restored_at(
            VENUE,
            started.elapsed(),
            &self.orders.position_text(self.orders.position()),
        );
        Ok(())
    }

    async fn reconnect(&mut self, recovery: &mut Recovery) -> Result<(), String> {
        let token = self.auth.fresh(&mut self.orders)?;
        let market = self.orders.units().market_index;
        self.socket = open_session(&self.websocket_url, &self.rest, market, &token, |message| {
            recovery.observe(message, &self.orders)
        })
        .await?;
        Ok(())
    }

    async fn protected<T>(
        &mut self,
        recovery: &Recovery,
        operation: impl Future<Output = T>,
    ) -> Result<T, SessionEnd> {
        let pending = recovery.episode.manager.pending_sweep();
        SweepSchedule::new(self.limits.poll)
            .during(Box::pin(operation), async || {
                if let Some(action) = &pending {
                    Box::pin(self.sweep(recovery, action, false)).await?;
                }
                Ok(())
            })
            .await
    }

    async fn sweep(
        &mut self,
        recovery: &Recovery,
        action: &Action,
        connected: bool,
    ) -> Result<(), SessionEnd> {
        let deadline = recovery.episode.deadline();
        timeout_at(deadline, async {
            match action {
                Action::CancelMarket if self.taker.is_none() => {
                    let orders = tokio::sync::Mutex::new(&mut self.orders);
                    retry_until(
                        deadline,
                        Attempt::Recover("Lighter", "cancel"),
                        async || super::sweep_key(&orders, 0, &self.rest).await,
                    )
                    .await
                }
                Action::CancelByKey(targets) => {
                    // Serialize access to signing state only. Each key can send
                    // and retry independently, preserving nonce order within it.
                    let orders = tokio::sync::Mutex::new(&mut self.orders);
                    let sends = targets.iter().map(|(&key, ids)| {
                        let orders = &orders;
                        let indexes = recovery.targets(ids);
                        let rest = match key {
                            0 => Some(&self.rest),
                            1 => self.taker.as_ref().map(|taker| &taker.rest),
                            _ => None,
                        };
                        sweep_indexes(orders, rest, key, indexes, connected, deadline)
                    });
                    futures_util::future::join_all(sends)
                        .await
                        .into_iter()
                        .collect()
                }
                _ => Err("invalid Lighter recovery sweep".to_owned()),
            }
        })
        .await
        .map_err(|_| fatal(ExecutionError::new("Lighter recovery deadline exceeded")))?
        .map_err(|e| fatal(ExecutionError::new(e)))
    }

    async fn next_update(socket: &mut super::Socket) -> Result<serde_json::Value, String> {
        let message = next_json(socket, VENUE).await?;
        if let Some(error) = super::error_frame(&message) {
            return Err(format!("Lighter recovery socket error: {error}"));
        }
        Ok(message)
    }

    fn collect_ready(&mut self, recovery: &mut Recovery) -> Result<(), String> {
        let deadline = recovery.episode.deadline();
        while Instant::now() < deadline
            && let Some(frame) = Self::next_update(&mut self.socket).now_or_never()
        {
            recovery.observe(frame?, &self.orders);
        }
        Ok(())
    }

    fn lost_again(&mut self, recovery: &mut Recovery, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_reconnect_failed(VENUE, &reason);
        self.orders.lose_connection(now_timestamp_ns());
        recovery.episode.lost().map_err(fatal)
    }

    /// A new observation supersedes a position check or final drain. During
    /// a poll wait for another read, retain it for the already scheduled batch.
    async fn monitor<T>(
        &mut self,
        recovery: &mut Recovery,
        until: Instant,
        operation: impl Future<Output = T>,
    ) -> Result<Option<T>, SessionEnd> {
        let timer = sleep_until(until);
        tokio::pin!(operation, timer);
        loop {
            tokio::select! {
                biased;
                // Return to the deadline check even on a continuously busy socket.
                _ = &mut timer => return Ok(None),
                frame = Self::next_update(&mut self.socket) => {
                    let message = match frame {
                        Ok(message) => message,
                        Err(reason) => {
                            self.lost_again(recovery, reason)?;
                            return Ok(None);
                        }
                    };
                    recovery.observe(message, &self.orders);
                    if recovery.has_updates() && recovery.episode.step != Some(Step::Read) {
                        recovery.episode.invalidate().map_err(fatal)?;
                        return Ok(None);
                    }
                }
                result = &mut operation => return Ok(Some(result)),
                command = self.commands.recv() => {
                    let command = command.ok_or(SessionEnd::Shutdown)?;
                    self.output.answered_locally(&command);
                    self.on_recovery_command(command);
                }
            }
        }
    }

    fn on_recovery_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Cancel(request) => match self.orders.cancel(request) {
                CancelAction::Queued | CancelAction::Deferred => {
                    // The cancel-all covers it.
                    self.orders.cover_queued_cancels();
                }
                CancelAction::CancelledLocally => {
                    self.output.emit(OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id: request.internal_order_id.clone(),
                        transaction_hash: None,
                    });
                }
                CancelAction::Refused(reason) => {
                    self.output.emit_all(command.rejected(now, reason));
                }
            },
            WorkerCommand::CancelAll(cancels) => {
                for cancel in cancels {
                    self.on_recovery_command(WorkerCommand::Cancel(cancel.clone()));
                }
            }
            WorkerCommand::Submit(_) | WorkerCommand::Replace(_) => {
                self.output.emit_all(command.rejected(
                    now,
                    RejectReason::Reconnecting("Lighter is reconnecting".to_owned()),
                ));
            }
        }
    }
}

async fn sweep_indexes(
    orders: &tokio::sync::Mutex<&mut super::LighterOrders>,
    rest: Option<&super::Rest>,
    key: usize,
    indexes: Vec<ClientIndex>,
    mut refresh: bool,
    deadline: Instant,
) -> Result<(), String> {
    let rest = rest.ok_or("missing Lighter recovery key")?;
    retry_until(
        deadline,
        Attempt::Recover("Lighter", "cancel"),
        async || {
            // A disconnect or failed send can consume any prefix of a batch.
            if std::mem::replace(&mut refresh, true) || orders.lock().await.nonce_unknown(key) {
                let nonce = rest.next_nonce().await?;
                orders.lock().await.reset_nonce(key, nonce);
            }
            for chunk in indexes.chunks(MAX_BATCH) {
                let batch = orders
                    .lock()
                    .await
                    .cancel_indexes(key, chunk, now_timestamp_ns())?;
                let reply = rest.send(&batch).await?;
                orders.lock().await.sweep_reply(&batch, &reply);
                if let super::SendReply::Refused { code, message } = reply {
                    return Err(format!(
                        "Lighter refused recovery cancels ({code:?}): {message}"
                    ));
                }
            }
            Ok(())
        },
    )
    .await
}
