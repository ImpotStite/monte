//! Recovering a lost connection without stopping the strategy.
//!
//! Replies, order updates, and fills sent while the connection was down are
//! gone, so recovery first makes the account's orders final, then reads how
//! each ended:
//!
//! 1. Reconnect, subscribe, and cancel every open order by cloid. Retry
//!    orders still visible in `openOrders` by venue order ID.
//! 2. Settle each open order from `orderStatus` or `historicalOrders`, and count the
//!    fills it missed from `userFillsByTime`, read back to the oldest unresolved
//!    order's submission. Fills already counted are skipped by trade ID. An
//!    order ends once the venue shows it ended and its fills add up to what
//!    the venue says it filled.
//! 3. Check that the account's position is what the counted fills add up
//!    to. A mismatch means something was missed, and is fatal.
//!
//! A placement still queued when the connection dropped never went out, so it
//! is rejected at once. One sent but never acknowledged may or may not have
//! arrived. Keep its exposure until the venue confirms a terminal outcome.
//! A flat position cannot rule out resting orders.
//!
//! While recovering, the session still answers the venue's pings. The
//! strategy's submits are refused rather than queued, so no quote goes out at
//! a stale price, and its cancels are recorded as requested: the cancel-all
//! already covers them.

use super::{
    DEAD_MAN_SWITCH_TIMEOUT, HANDSHAKE_TIMEOUT, Session, VENUE, expect_post_reply, open_session,
};
use crate::events::Attempt;
use crate::hyperliquid::orders::{CancelAction, GroupPlan};
use crate::live_session::{
    Interrupt, SessionEnd, Socket, fatal, position_confirmed, read_frame, retry_until, send_text,
};
use crate::recovery::{
    Action, Reply, Step,
    driver::{RecoveryDriver, SweepSchedule},
};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use futures_util::StreamExt;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{
    Instant, Interval, MissedTickBehavior, interval_at, sleep, sleep_until, timeout_at,
};
/// Fills read back before the oldest open order's submission, for clock skew
/// between this host and the venue.
const FILL_LOOKBACK_MS: u64 = 5_000;
/// The most fills `userFillsByTime` returns at once.
const FILL_PAGE: usize = 2_000;

/// The first read is immediate. Pace subsequent passes even if a REST
/// error leaves the same order unresolved. Keep handling pings and commands
/// during the wait, and allow one last read at the deadline.
const MAX_POLL: Duration = Duration::from_secs(8);

fn connected_failure(error: ExecutionError) -> SessionEnd {
    SessionEnd::Fatal {
        error,
        connected: true,
    }
}

struct Staged {
    plan: GroupPlan,
    history: Value,
}

impl Session {
    /// Reconnect and settle every open order. An error ends the session.
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_dropped_with(
            VENUE,
            self.orders.open_orders().len() + self.orders.unexpected_oids().count(),
            &reason,
        );
        let lost = self.orders.lose_connection(now_timestamp_ns());
        self.untimed.drain(&self.output);
        self.output.emit_all(lost);
        self.settling_orders = self.orders.has_open_orders() || self.orders.history_required();
        let started = Instant::now();
        let mut episode =
            RecoveryDriver::grouped(VENUE, self.limits, self.dms_enabled).map_err(fatal)?;
        episode.watch(&mut self.output, self.orders.exposure().map_err(fatal)?);
        // A late order can arrive before REST lists it. Cancel by its known
        // venue ID without first waiting for a fresh WebSocket connection.
        let oids: Vec<_> = self.orders.sweep_oids().collect();
        if let Err(error) = self
            .rest
            .cancel_oids(&mut self.orders, &oids, self.limits.poll)
            .await
        {
            crate::events::connection_recovery_failed(VENUE, "cancel", &error);
        }
        loop {
            self.reconnect(episode.deadline()).await?;
            let interrupt = match self.settle(&mut episode).await {
                Ok(()) => break,
                Err(interrupt) => interrupt,
            };
            match interrupt {
                Interrupt::Shutdown => return Err(SessionEnd::Shutdown),
                Interrupt::Failed(error) => return Err(connected_failure(error)),
                Interrupt::Lost(reason) => {
                    crate::events::connection_reconnect_failed(VENUE, &reason);
                    self.orders.lose_connection(now_timestamp_ns());
                    episode.lost().map_err(fatal)?;
                }
            }
        }
        self.orders.finish_recovery();
        self.settling_orders = false;
        debug_assert_eq!(episode.step, None);
        self.last_frame = Instant::now();
        crate::events::connection_restored_at(
            VENUE,
            started.elapsed(),
            &self.orders.position_text(self.orders.position()),
        );
        Ok(())
    }

    fn drain_recovery_commands(&mut self) -> Result<(), Interrupt> {
        loop {
            match self.commands.try_recv() {
                Ok(command) => {
                    self.output.answered_locally(&command);
                    self.on_recovery_command(command);
                }
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => return Ok(()),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                    return Err(Interrupt::Shutdown);
                }
            }
        }
    }

    /// Open a subscribed session and cancel every open order, retrying with
    /// backoff until `deadline`.
    async fn reconnect(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        // Preserve updates even if a later step of the handshake fails.
        let socket = retry_until(deadline, Attempt::Reconnect("Hyperliquid"), async || {
            self.open_and_cancel_all().await
        })
        .await;
        self.apply_handshake_updates().map_err(fatal)?;
        self.socket = socket.map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Hyperliquid could not reconnect: {error}"
            )))
        })?;
        Ok(())
    }

    pub(super) fn apply_handshake_updates(&mut self) -> Result<(), ExecutionError> {
        // A malformed earlier frame must not hide a later open from cleanup.
        let mut result = Ok(());
        for update in std::mem::take(&mut self.handshake_updates) {
            result = result.and(self.apply_update(&update.to_string()));
        }
        result
    }

    async fn open_and_cancel_all(&mut self) -> Result<Socket, String> {
        let updates = &mut self.handshake_updates;
        let mut socket = open_session(
            &self.websocket_url,
            &self.rest.account,
            self.orders.subscribes_to_funding(),
            |v| updates.push(v),
        )
        .await?;
        let mut first_error = None;
        for (id, post, count) in self.orders.cancel_all_posts(now_timestamp_ns())? {
            send_text(&mut socket, post).await?;
            let reply =
                expect_post_reply(&mut socket, id, HANDSHAKE_TIMEOUT, |v| updates.push(v)).await?;
            if let Err(error) = super::check_cancel_reply(&reply, count) {
                // A refusal in one chunk must not strand the next chunk.
                first_error.get_or_insert(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(socket),
        }
    }

    fn stage_history(&mut self, history: &Value) -> Result<GroupPlan, Interrupt> {
        let mut events = Vec::new();
        let result = self
            .orders
            .stage_history(history, now_timestamp_ns(), &mut events);
        self.emit_venue_times();
        self.output.emit_all(events);
        result.map_err(Interrupt::Failed)
    }

    async fn recovery_sweep(&mut self) -> Result<usize, String> {
        self.rest
            .cancel_resting(&mut self.orders, self.limits.poll)
            .await
    }

    async fn invalidate_unknown(
        &mut self,
        schedule: &mut SweepSchedule,
        unknown: &std::collections::HashSet<String>,
        plan: Option<&GroupPlan>,
    ) -> Result<(), Interrupt> {
        for (nonce, keys) in self.orders.take_invalidations(unknown, plan) {
            let body = self
                .orders
                .noop_body(nonce)
                .map_err(|error| Interrupt::Failed(ExecutionError::new(error)))?;
            let rest = self.rest.clone();
            let reply = schedule
                .during(rest.send_exchange_body(body), async || {
                    self.sweep_during_read().await;
                    Ok::<_, Interrupt>(())
                })
                .await?;
            match reply {
                Ok(response) if response == json!({"type":"default"}) => {
                    eprintln!(
                        "Hyperliquid recovery noop accepted nonce={nonce} batch_size={}",
                        keys.len()
                    );
                    self.orders.record_invalidation(keys);
                }
                Ok(_) => crate::events::connection_recovery_failed(
                    VENUE,
                    "nonce invalidation",
                    format_args!("unexpected response for nonce {nonce}"),
                ),
                Err(error) => crate::events::connection_recovery_failed(
                    VENUE,
                    "nonce invalidation",
                    format_args!("nonce {nonce}: {error}"),
                ),
            }
        }
        Ok(())
    }

    async fn sweep_during_read(&mut self) {
        if let Err(error) = self.recovery_sweep().await {
            crate::events::connection_recovery_failed(VENUE, "cancel", &error);
        }
    }

    async fn protected_info(
        &mut self,
        schedule: &mut SweepSchedule,
        request: Value,
    ) -> Result<Value, String> {
        let rest = self.rest.clone();
        schedule
            .during(rest.info(request), async || {
                self.sweep_during_read().await;
                Ok::<_, String>(())
            })
            .await?
    }

    /// One pass through the native order tracker. A group can cover
    /// multiple requests without proving a one-to-one order ID mapping.
    async fn read_orders(&mut self) -> Result<Option<Staged>, Interrupt> {
        // Capture the bound before status reads can retire orders.
        let Some(oldest) = self.orders.begin_history_read() else {
            return Ok(None);
        };
        self.settling_orders = true;
        let since = oldest.saturating_sub(FILL_LOOKBACK_MS);
        let mut schedule = SweepSchedule::new(self.limits.poll);
        let (queries, history) = self.orders.status_queries();
        let history = if history {
            let request = json!({"type":"historicalOrders","user":self.rest.account});
            self.protected_info(&mut schedule, request)
                .await
                .map_err(|error| {
                    crate::events::connection_recovery_failed(VENUE, "order history", &error);
                })
                .ok()
        } else {
            None
        };
        let mut unknown = std::collections::HashSet::new();
        for oid in queries {
            let request = json!({
                "type": "orderStatus", "user": self.rest.account, "oid": oid,
            });
            match self.protected_info(&mut schedule, request).await {
                Ok(reply) if reply["status"] == "unknownOid" && oid.is_string() => {
                    if let Value::String(cloid) = oid {
                        unknown.insert(cloid);
                    }
                }
                Ok(reply) => match self.orders.settle(&reply, now_timestamp_ns()) {
                    Ok(events) => {
                        self.emit_venue_times();
                        self.output.emit_all(events);
                    }
                    Err(error) => return Err(Interrupt::Failed(error)),
                },
                Err(error) => {
                    crate::events::connection_recovery_failed(VENUE, "order query", &error)
                }
            }
        }
        if !unknown.is_empty() {
            crate::events::order_state_unknown(
                VENUE,
                format_args!("unknown placement IDs: {unknown:?}"),
            );
        }
        self.invalidate_unknown(&mut schedule, &unknown, None)
            .await?;
        match self.fills_since(since, &mut schedule).await {
            Ok(fills) => {
                let events = self
                    .orders
                    .apply_fills(&fills, now_timestamp_ns())
                    .map_err(Interrupt::Failed)?;
                self.emit_venue_times();
                self.output.emit_all(events);
                self.orders.finish_history_read();
                // Stage before releasing invalidations. Group trades can only be
                // committed once the independent lost placements are resolved.
                let staged = if let Some(history) = history {
                    let plan = self.stage_history(&history)?;
                    plan.confirmed_by(&self.orders.units().coin, &fills)
                        .then_some(Staged { plan, history })
                } else {
                    None
                };
                if !self.orders.history_required() {
                    let plan = staged.as_ref().map(|group| &group.plan);
                    let rejected = self.orders.release_invalidations(now_timestamp_ns(), plan);
                    self.output.emit_all(rejected);
                    // Evidence covered by this plan may have blocked the first
                    // attempt. A late noop needs a new fill read on the next pass.
                    if let Some(plan) = plan {
                        let missing = self.orders.missing_from_history(plan);
                        if !missing.is_empty() {
                            crate::events::order_state_unknown(
                                VENUE,
                                format_args!("requests missing from history: {missing:?}"),
                            );
                        }
                        unknown.extend(missing);
                        self.invalidate_unknown(&mut schedule, &unknown, Some(plan))
                            .await?;
                    }
                }
                if self.orders.has_open_orders() {
                    return Ok(staged
                        .filter(|group| group.plan.projected_position(&self.orders).is_some()));
                }
            }
            Err(error) => {
                crate::events::connection_recovery_failed(VENUE, "trade history", &error);
            }
        }
        Ok(None)
    }

    /// One settlement invariant for the initial projection and each
    /// subsequent account check. New evidence invalidates the request.
    fn projection(&mut self, staged: Option<&Staged>) -> Result<Option<i128>, Interrupt> {
        let position = match staged {
            Some(group) => group.plan.projected_position(&self.orders),
            None if !self.orders.has_open_orders() => Some(self.orders.position()),
            None => None,
        };
        if position.is_none()
            || self.orders.reconcile_resting(staged.map(|s| &s.plan))
            || self.orders.history_required()
        {
            return Ok(None);
        }
        self.orders
            .check_settled_fills(staged.map(|s| &s.plan))
            .map_err(Interrupt::Failed)?;
        Ok(position)
    }

    /// Socket evidence can invalidate a group without changing net position.
    async fn still_confirmed(
        &mut self,
        episode: &RecoveryDriver,
        staged: Option<&Staged>,
        expected: i128,
    ) -> Result<bool, Interrupt> {
        while let Some(text) =
            crate::live_session::next_ready_text(&mut self.socket, VENUE, episode.deadline())
                .await?
        {
            self.apply_update(&text).map_err(Interrupt::Failed)?;
        }
        if let Some(group) = staged
            && self.stage_history(&group.history)? != group.plan
        {
            return Ok(false);
        }
        Ok(self.projection(staged)? == Some(expected))
    }

    async fn settle(&mut self, episode: &mut RecoveryDriver) -> Result<(), Interrupt> {
        // The initial cancel by cloid is part of the subscribed handshake.
        // A rejected chunk has already forced a handshake retry.
        let actions = episode.reply(Reply::Connected).map_err(Interrupt::Failed)?;
        debug_assert_eq!(actions, [Action::CancelMarket]);
        // The two retry budgets together can outlast the socket idle timeout.
        // Keep the connection alive without rearming scheduleCancel.
        let mut heartbeat = interval_at(
            Instant::now() + self.heartbeat_interval,
            self.heartbeat_interval,
        );
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        while !self.settle_pass(episode, &mut heartbeat).await? {
            self.settling_orders = true;
            episode.invalidate().map_err(Interrupt::Failed)?;
        }
        Ok(())
    }

    /// Return false when a sweep invalidates the projected position.
    async fn settle_pass(
        &mut self,
        episode: &mut RecoveryDriver,
        heartbeat: &mut Interval,
    ) -> Result<bool, Interrupt> {
        let mut delay = self.limits.poll;
        let (staged, expected) = loop {
            // The last in-flight poll can finish after the retry deadline,
            // but the whole pass gets at most one REST timeout of grace.
            let staged = timeout_at(episode.deadline() + HANDSHAKE_TIMEOUT, self.read_orders())
                .await
                .map_err(|_| {
                    Interrupt::Failed(ExecutionError::new("Hyperliquid recovery read timed out"))
                })??;
            let projected = self.projection(staged.as_ref())?;
            let reply = projected.map_or(Reply::Failed, Reply::Projection);
            let actions = episode.reply(reply).map_err(|error| {
                let error = if projected.is_some() {
                    error
                } else if !self.orders.has_open_orders() {
                    ExecutionError::new("Hyperliquid could not verify fill history after cancel-all")
                } else {
                    ExecutionError::new(format!(
                        "Hyperliquid orders still unsettled after cancel-all; reconcile before restart: {}",
                        self.orders.unsettled_orders()
                    ))
                };
                Interrupt::Failed(error)
            })?;
            if let Some(expected) = projected {
                debug_assert_eq!(episode.step, Some(Step::Position));
                break (staged, expected);
            }
            if actions.contains(&Action::CancelMarket)
                && let Err(error) = self.recovery_sweep().await
            {
                crate::events::connection_recovery_failed(VENUE, "cancel", &error);
            }
            self.wait_for_retry(&mut delay, episode.deadline(), heartbeat)
                .await?;
        };
        let mut delay = self.limits.poll;
        loop {
            let request = self.rest.position_request(&self.orders);
            let mut schedule = SweepSchedule::new(self.limits.poll);
            let read = self
                .protected_info(&mut schedule, request)
                .await
                .and_then(|state| super::Rest::parse_position(&self.orders, &state));
            // Sweep even on a failed account read. An intermediate empty
            // book cannot replace this check, including on idle reconnects.
            let book_empty = match self.recovery_sweep().await {
                Ok(0) => true,
                Ok(count) => {
                    eprintln!("Hyperliquid still showed {count} resting orders");
                    false
                }
                Err(error) => {
                    crate::events::connection_recovery_failed(VENUE, "cancel", &error);
                    false
                }
            };
            if !self
                .still_confirmed(episode, staged.as_ref(), expected)
                .await?
            {
                return Ok(false);
            }
            let reply = Reply::Account {
                position: read.as_ref().ok().copied(),
                book_empty,
            };
            if let Err(error) = episode.reply(reply) {
                position_confirmed(VENUE, read, expected, true, |p| {
                    self.orders.position_text(p)
                })
                .map_err(Interrupt::Failed)?;
                return Err(Interrupt::Failed(if book_empty {
                    error
                } else {
                    ExecutionError::new(
                        "Hyperliquid could not confirm empty openOrders after recovery",
                    )
                }));
            }
            if matches!(episode.step, Some(Step::Arm | Step::Drain)) {
                self.drain_recovery_commands()?;
                self.drain_dead_man_refresh().await;
                if episode.step == Some(Step::Arm) {
                    self.rest.schedule_cancel(&mut self.orders, Some(DEAD_MAN_SWITCH_TIMEOUT))
                        .await.map_err(|error| Interrupt::Failed(ExecutionError::new(format!(
                            "Hyperliquid could not re-arm dead-man switch after recovery: {error}"
                        ))))?;
                    episode.reply(Reply::Armed).map_err(Interrupt::Failed)?;
                }
                if !self
                    .still_confirmed(episode, staged.as_ref(), expected)
                    .await?
                {
                    return Ok(false);
                }
                // The socket drain can await a Pong write. Refuse commands
                // queued during it with no further await before resuming.
                self.drain_recovery_commands()?;
                if let Some(group) = &staged {
                    episode
                        .confirmed_group(group.plan.members(&self.orders))
                        .map_err(Interrupt::Failed)?;
                }
                episode.reply(Reply::Drained).map_err(Interrupt::Failed)?;
                if let Some(group) = staged {
                    let events = self.orders.commit_groups(group.plan, now_timestamp_ns());
                    self.output.emit_all(events);
                }
                return Ok(true);
            }
            if let Err(error) = read {
                crate::events::connection_recovery_failed(VENUE, "position", &error);
            }
            self.wait_for_retry(&mut delay, episode.deadline(), heartbeat)
                .await?;
            if !self
                .still_confirmed(episode, staged.as_ref(), expected)
                .await?
            {
                return Ok(false);
            }
        }
    }

    /// The account's fills from `since_ms` on, every page.
    async fn fills_since(
        &mut self,
        since_ms: u64,
        schedule: &mut SweepSchedule,
    ) -> Result<Vec<Value>, String> {
        let mut fills: Vec<Value> = Vec::new();
        let mut start = since_ms;
        loop {
            let request = json!({
                "type": "userFillsByTime", "user": self.rest.account, "startTime": start,
            });
            let reply = self.protected_info(schedule, request).await?;
            let page = reply
                .as_array()
                .ok_or_else(|| format!("Hyperliquid userFillsByTime: unexpected reply {reply}"))?;
            let last = page.iter().filter_map(|fill| fill["time"].as_u64()).max();
            fills.extend(page.iter().cloned());
            // A full page may have more after it; the page's last fill
            // repeats, and counting skips it by trade ID.
            match last {
                Some(last) if page.len() >= FILL_PAGE && last > start => start = last,
                _ => return Ok(fills),
            }
        }
    }

    /// Pace reconciliation reads without delaying protective cancellations.
    async fn wait_for_retry(
        &mut self,
        delay: &mut Duration,
        deadline: Instant,
        heartbeat: &mut Interval,
    ) -> Result<(), Interrupt> {
        let retry_at = (Instant::now() + *delay).min(deadline);
        *delay = delay.saturating_mul(2).min(MAX_POLL);
        let had_orders = self.orders.has_open_orders();
        let until = sleep_until(retry_at);
        let next_sweep = sleep(self.limits.poll);
        tokio::pin!(until, next_sweep);
        loop {
            tokio::select! {
                _ = &mut until => return Ok(()),
                _ = heartbeat.tick() => {
                    send_text(&mut self.socket, r#"{"method":"ping"}"#)
                        .await
                        .map_err(Interrupt::Lost)?;
                }
                _ = &mut next_sweep, if self.settling_orders && next_sweep.deadline() < retry_at => {
                    if Instant::now() >= retry_at {
                        return Ok(());
                    }
                    // An empty intermediate snapshot cannot replace the final
                    // check after position confirmation.
                    if let Err(error) = self.recovery_sweep().await {
                        crate::events::connection_recovery_failed(VENUE, "cancel", &error);
                    }
                    next_sweep.as_mut().reset(Instant::now() + self.limits.poll);
                }
                frame = self.socket.next() => {
                    if let Some(text) = read_frame(&mut self.socket, frame, VENUE)
                        .await
                        .map_err(Interrupt::Lost)?
                    {
                        self.apply_update(&text).map_err(Interrupt::Failed)?;
                        // Only interrupt position confirmation for new exposure.
                        // The last cancellation can be followed by a queued open.
                        if !had_orders && self.orders.has_open_orders() {
                            return Ok(());
                        }
                    }
                }
                command = self.commands.recv() => match command {
                    Some(command) => {
                        // Nothing is sent for it: the cancel-all covers a
                        // cancel, and a placement is refused.
                        self.output.answered_locally(&command);
                        self.on_recovery_command(command);
                    }
                    None => return Err(Interrupt::Shutdown),
                },
            }
        }
    }

    fn on_recovery_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Cancel(request) => match self.orders.cancel(request) {
                CancelAction::Queued | CancelAction::Deferred => {}
                CancelAction::CancelledLocally(ids) => {
                    self.output
                        .emit_all(ids.into_iter().map(|internal_order_id| {
                            OrderEvent::CancelAccepted {
                                timestamp: now,
                                internal_order_id,
                                transaction_hash: None,
                            }
                        }));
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
                    RejectReason::Reconnecting("Hyperliquid is reconnecting".to_owned()),
                ));
            }
        }
    }
}
