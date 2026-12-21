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
use crate::hyperliquid::orders::{CancelAction, GroupPlan};
use crate::live_session::{
    Interrupt, SessionEnd, Socket, fatal, position_confirmed, read_frame, retry_until, send_text,
};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use futures_util::StreamExt;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at, sleep, sleep_until};
/// Fills read back before the oldest open order's submission, for clock skew
/// between this host and the venue.
const FILL_LOOKBACK_MS: u64 = 5_000;
/// The most fills `userFillsByTime` returns at once.
const FILL_PAGE: usize = 2_000;

/// The first read is immediate. Pace subsequent passes even if a REST
/// error leaves the same order unresolved. Keep handling pings and commands
/// during the wait, and allow one last read at the deadline.
const MAX_POLL: Duration = Duration::from_secs(8);

/// Untracked venue IDs have no local submission time. Keep the original
/// lower bound across reconnects and never advance past a failed read.
struct FillWindow {
    start_ms: u64,
    retry: bool,
}

impl Session {
    /// Reconnect and settle every open order. An error ends the session.
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        eprintln!(
            "Hyperliquid connection lost ({reason}); reconnecting to settle {} open orders",
            self.orders.open_orders().len() + self.orders.unexpected_oids().len()
        );
        let lost = self.orders.lose_connection(now_timestamp_ns());
        self.untimed.drain(&self.output);
        self.output.emit_all(lost);
        self.settling_orders = self.orders.has_open_orders();
        let mut fills = FillWindow {
            start_ms: self
                .orders
                .oldest_open_ms()
                .unwrap_or_else(|| now_timestamp_ns() / 1_000_000),
            retry: false,
        };
        let started = Instant::now();
        // A late order can arrive before REST lists it. Cancel by its known
        // venue ID without first waiting for a fresh WebSocket connection.
        if !self.orders.unexpected_oids().is_empty() {
            let oids: Vec<_> = self.orders.unexpected_oids().iter().copied().collect();
            if let Err(error) = self.rest.cancel_oids(&mut self.orders, &oids).await {
                eprintln!("Hyperliquid unexpected order cancel failed: {error}");
            }
        }
        loop {
            self.reconnect(started + self.limits.reconnect).await?;
            let deadline = Instant::now() + self.limits.settle;
            let interrupt = match self.settle(deadline, &mut fills).await {
                Ok(()) => break,
                Err(interrupt) => interrupt,
            };
            match interrupt {
                Interrupt::Shutdown => return Err(SessionEnd::Shutdown),
                Interrupt::Failed(error) => {
                    return Err(SessionEnd::Fatal {
                        error,
                        connected: true,
                    });
                }
                Interrupt::Lost(reason) => {
                    eprintln!("Hyperliquid connection lost again ({reason}); reconnecting");
                    self.orders.lose_connection(now_timestamp_ns());
                }
            }
        }
        self.settling_orders = false;
        // Refuse what queued while reconnecting, as settling refused the rest.
        self.drain_recovery_commands()?;
        self.drain_dead_man_refresh().await;
        if self.dms_enabled
            && let Err(error) = self
                .rest
                .schedule_cancel(&mut self.orders, Some(DEAD_MAN_SWITCH_TIMEOUT))
                .await
        {
            return Err(SessionEnd::Fatal {
                error: ExecutionError::new(format!(
                    "Hyperliquid could not re-arm dead-man switch after recovery: {error}"
                )),
                connected: true,
            });
        }
        // Refuse anything queued while waiting for the dead-man switch refresh
        // or re-arm so stale pre-recovery quotes never reach `trade()`.
        self.drain_recovery_commands()?;
        self.last_frame = Instant::now();
        eprintln!(
            "Hyperliquid reconnected after {:.1}s; position {}",
            started.elapsed().as_secs_f64(),
            self.orders.position_text(self.orders.position())
        );
        Ok(())
    }

    fn drain_recovery_commands(&mut self) -> Result<(), SessionEnd> {
        loop {
            match self.commands.try_recv() {
                Ok(command) => {
                    self.output.answered_locally(&command);
                    self.on_recovery_command(command);
                }
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => return Ok(()),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                    return Err(SessionEnd::Shutdown);
                }
            }
        }
    }

    /// Open a subscribed session and cancel every open order, retrying with
    /// backoff until `deadline`.
    async fn reconnect(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        // Preserve updates even if a later step of the handshake fails.
        let mut updates = Vec::new();
        let socket = retry_until(deadline, "Hyperliquid reconnect", async || {
            self.open_and_cancel_all(&mut updates).await
        })
        .await;
        for update in updates {
            self.apply_update(&update.to_string()).map_err(fatal)?;
        }
        self.socket = socket.map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Hyperliquid could not reconnect: {error}"
            )))
        })?;
        Ok(())
    }

    async fn open_and_cancel_all(&mut self, updates: &mut Vec<Value>) -> Result<Socket, String> {
        let mut socket =
            open_session(&self.websocket_url, &self.rest.account, |v| updates.push(v)).await?;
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

    /// Settle orders by `deadline`, then give position confirmation its own budget.
    async fn settle(
        &mut self,
        deadline: Instant,
        window: &mut FillWindow,
    ) -> Result<(), Interrupt> {
        // The two retry budgets together can outlast the socket idle timeout.
        // Keep the connection alive without rearming scheduleCancel.
        let mut heartbeat = interval_at(
            Instant::now() + self.heartbeat_interval,
            self.heartbeat_interval,
        );
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut delay = self.limits.poll;
        let mut staged = None;
        while self.orders.has_open_orders() || window.retry {
            self.settling_orders = true;
            // Capture the bound before REST status reads can retire orders.
            // Opposing untracked fills can leave the net position unchanged.
            let oldest = if window.retry || !self.orders.unexpected_oids().is_empty() {
                window.start_ms
            } else {
                self.orders.oldest_open_ms().unwrap_or(window.start_ms)
            };
            let since = oldest.saturating_sub(FILL_LOOKBACK_MS);
            let (queries, history) = self.orders.status_queries();
            let history = if history {
                let request = json!({"type":"historicalOrders","user":self.rest.account});
                self.rest
                    .info(request)
                    .await
                    .map_err(|error| {
                        eprintln!("Hyperliquid order history read failed: {error}");
                    })
                    .ok()
            } else {
                None
            };
            for oid in queries {
                let request = json!({
                    "type": "orderStatus", "user": self.rest.account, "oid": oid,
                });
                match self.rest.info(request).await {
                    Ok(reply) => match self.orders.settle(&reply, now_timestamp_ns()) {
                        Ok(events) => {
                            self.emit_venue_times();
                            self.output.emit_all(events);
                        }
                        Err(error) => return Err(Interrupt::Failed(error)),
                    },
                    Err(error) => eprintln!("Hyperliquid order status read failed: {error}"),
                }
            }
            match self.fills_since(since).await {
                Ok(fills) => {
                    let events = self
                        .orders
                        .apply_fills(&fills, now_timestamp_ns())
                        .map_err(Interrupt::Failed)?;
                    self.emit_venue_times();
                    self.output.emit_all(events);
                    window.retry = false;
                    // Compare socket and REST trades in the same poll, even
                    // when the last missing fill arrives at the deadline.
                    if let Some(history) = history {
                        let plan = self.stage_history(&history)?;
                        if self.orders.has_open_orders()
                            && let Some(position) = plan.projected_position(&self.orders)
                            && plan.confirmed_by(&self.orders.units().coin, &fills)
                        {
                            staged = Some((plan, history, position));
                            break;
                        }
                    }
                }
                Err(error) => {
                    window.retry = true;
                    eprintln!("Hyperliquid fill history read failed: {error}");
                }
            }
            if !self.orders.has_open_orders() && !window.retry {
                break;
            }
            if Instant::now() >= deadline {
                if !self.orders.has_open_orders() {
                    return Err(Interrupt::Failed(ExecutionError::new(
                        "Hyperliquid could not verify fill history after cancel-all".to_owned(),
                    )));
                }
                return Err(Interrupt::Failed(ExecutionError::new(format!(
                    "Hyperliquid orders still unsettled after cancel-all; reconcile before restart: {}",
                    self.orders.unsettled_orders()
                ))));
            }
            // A newly resting order may have missed the initial cancel by cloid.
            if let Err(error) = self.rest.cancel_resting(&mut self.orders).await {
                eprintln!("Hyperliquid recovery sweep failed: {error}");
            }
            self.wait_for_retry(&mut delay, deadline, &mut heartbeat)
                .await?;
        }
        self.orders
            .check_settled_fills()
            .map_err(Interrupt::Failed)?;
        // Give transient account read failures a fresh retry budget even
        // when the final order was confirmed on the last settlement poll.
        let deadline = Instant::now() + self.limits.settle;
        let mut delay = self.limits.poll;
        let expected = staged
            .as_ref()
            .map_or_else(|| self.orders.position(), |(_, _, position)| *position);
        loop {
            let read = self.rest.position(&self.orders).await;
            let past_deadline = Instant::now() >= deadline;
            let text = |position| self.orders.position_text(position);
            let confirmed = position_confirmed(VENUE, read, expected, past_deadline, text)
                .map_err(Interrupt::Failed)?;
            if confirmed && !self.settling_orders {
                return Ok(());
            }
            // Keep cancelling even when the first account read fails.
            // An empty book alone cannot resume trading.
            if self.settling_orders {
                match self.rest.cancel_resting(&mut self.orders).await {
                    Ok(0) if confirmed => {
                        if let Some((plan, _, _)) = staged {
                            let events = self.orders.commit_groups(plan, now_timestamp_ns());
                            self.output.emit_all(events);
                        }
                        return Ok(());
                    }
                    Ok(0) => {}
                    Ok(count) => eprintln!("Hyperliquid still showed {count} resting orders"),
                    Err(error) => eprintln!("Hyperliquid recovery sweep failed: {error}"),
                }
                if confirmed && Instant::now() >= deadline {
                    return Err(Interrupt::Failed(ExecutionError::new(
                        "Hyperliquid could not confirm empty openOrders after recovery",
                    )));
                }
            }
            self.wait_for_retry(&mut delay, deadline, &mut heartbeat)
                .await?;
            // Socket updates can arrive during the retry wait.
            if let Some((plan, history, _)) = &staged {
                let refreshed = self.stage_history(history)?;
                if &refreshed != plan
                    || refreshed.projected_position(&self.orders) != Some(expected)
                {
                    return Err(Interrupt::Lost(
                        "orders changed during position check".to_owned(),
                    ));
                }
            } else if self.orders.has_open_orders() {
                return Err(Interrupt::Lost(
                    "unexpected order during position check".to_owned(),
                ));
            }
        }
    }

    /// The account's fills from `since_ms` on, every page.
    async fn fills_since(&self, since_ms: u64) -> Result<Vec<Value>, String> {
        let mut fills: Vec<Value> = Vec::new();
        let mut start = since_ms;
        loop {
            let request = json!({
                "type": "userFillsByTime", "user": self.rest.account, "startTime": start,
            });
            let reply = self.rest.info(request).await?;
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
                    if let Err(error) = self.rest.cancel_resting(&mut self.orders).await {
                        eprintln!("Hyperliquid recovery sweep failed: {error}");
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
