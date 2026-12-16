//! Recovering a lost connection without stopping the strategy.
//!
//! Replies, order updates, and fills sent while the connection was down are
//! gone, so recovery first makes the account's orders final, then reads how
//! each ended:
//!
//! 1. Reconnect, subscribe, and cancel every open order by cloid. After that
//!    no order of ours can fill or change.
//! 2. Settle each open order from `orderStatus` or `historicalOrders`, and count the
//!    fills it missed from `userFillsByTime`, read back to the oldest open
//!    order's submission. Fills already counted are skipped by trade ID. An
//!    order ends once the venue shows it ended and its fills add up to what
//!    the venue says it filled.
//! 3. Check that the account's position is what the counted fills add up
//!    to. A mismatch means something was missed, and is fatal.
//!
//! A placement still queued when the connection dropped never went out, so it
//! is rejected at once. One sent but never acknowledged may or may not have
//! arrived; if `orderStatus` never knows its cloid, it is rejected, and the
//! position check covers the case where it filled after all.
//!
//! While recovering, the session still answers the venue's pings. The
//! strategy's submits are refused rather than queued, so no quote goes out at
//! a stale price, and its cancels are recorded as requested: the cancel-all
//! already covers them.

use super::{
    DEAD_MAN_SWITCH_TIMEOUT, HANDSHAKE_TIMEOUT, Session, VENUE, expect_post_reply, open_session,
};
use crate::hyperliquid::orders::CancelAction;
use crate::live_session::{
    Interrupt, SessionEnd, Socket, fatal, position_confirmed, read_frame, retry_until, send_text,
};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, sleep};
/// Fills read back before the oldest open order's submission, for clock skew
/// between this host and the venue.
const FILL_LOOKBACK_MS: u64 = 5_000;
/// The most fills `userFillsByTime` returns at once.
const FILL_PAGE: usize = 2_000;

impl Session {
    /// Reconnect and settle every open order. An error ends the session.
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        eprintln!(
            "Hyperliquid connection lost ({reason}); reconnecting to settle {} open orders",
            self.orders.open_orders().len()
        );
        let lost = self.orders.lose_connection(now_timestamp_ns());
        self.output.emit_all(lost);
        let started = Instant::now();
        loop {
            self.reconnect(started + self.limits.reconnect).await?;
            let deadline = Instant::now() + self.limits.settle;
            let interrupt = match self.settle(deadline).await {
                Ok(()) => break,
                Err(interrupt) => interrupt,
            };
            match interrupt {
                Interrupt::Shutdown => return Err(SessionEnd::Shutdown),
                Interrupt::Failed(error) => return Err(fatal(error)),
                Interrupt::Lost(reason) => {
                    eprintln!("Hyperliquid connection lost again ({reason}); reconnecting");
                    self.orders.lose_connection(now_timestamp_ns());
                }
            }
        }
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
        self.socket = retry_until(deadline, "Hyperliquid reconnect", async || {
            self.open_and_cancel_all().await
        })
        .await
        .map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Hyperliquid could not reconnect: {error}"
            )))
        })?;
        Ok(())
    }

    async fn open_and_cancel_all(&mut self) -> Result<Socket, String> {
        let mut socket = open_session(&self.websocket_url, &self.rest.account).await?;
        for (id, post) in self.orders.cancel_all_posts(now_timestamp_ns())? {
            send_text(&mut socket, post).await?;
            let reply = expect_post_reply(&mut socket, id, HANDSHAKE_TIMEOUT).await?;
            // A refused action comes back as an `action` reply with status
            // `err`, a malformed one as an `error`. Each cancel's own status
            // may say its order already ended, which is fine.
            if reply["response"]["payload"]["status"] != "ok" {
                return Err(format!("Hyperliquid refused the cancel-all: {reply}"));
            }
        }
        Ok(socket)
    }

    /// Settle the open orders, then confirm the position, reading again each
    /// poll until `deadline`.
    async fn settle(&mut self, deadline: Instant) -> Result<(), Interrupt> {
        let since = self
            .orders
            .oldest_open_ms()
            .map(|ms| ms.saturating_sub(FILL_LOOKBACK_MS));
        let mut read_history = false;
        while self.orders.has_open_orders() {
            let (queries, history) = self.orders.status_queries();
            if history {
                let request = json!({"type":"historicalOrders","user":self.rest.account});
                match self.rest.info(request).await {
                    Ok(reply) => {
                        read_history = true;
                        let events = self
                            .orders
                            .settle_history(&reply, now_timestamp_ns())
                            .map_err(Interrupt::Failed)?;
                        self.emit_venue_times();
                        self.output.emit_all(events);
                    }
                    Err(error) => eprintln!("Hyperliquid order history read failed: {error}"),
                }
            }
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
            if let Some(since) = since {
                match self.fills_since(since).await {
                    Ok(fills) => match self.orders.apply_fills(&fills, now_timestamp_ns()) {
                        Ok(events) => {
                            self.emit_venue_times();
                            self.output.emit_all(events);
                        }
                        Err(error) => return Err(Interrupt::Failed(error)),
                    },
                    Err(error) => eprintln!("Hyperliquid fill history read failed: {error}"),
                }
            }
            if !self.orders.has_open_orders() {
                break;
            }
            if Instant::now() >= deadline {
                if history && !read_history {
                    return Err(Interrupt::Failed(ExecutionError::new(
                        "Hyperliquid could not read order history for unanswered modifies",
                    )));
                }
                for cloid in self.orders.open_orders() {
                    match self.orders.lose(cloid, now_timestamp_ns()) {
                        Ok(rejected) => self.output.emit(rejected),
                        Err(error) => return Err(Interrupt::Failed(error)),
                    }
                }
                break;
            }
            self.idle(self.limits.poll).await?;
        }
        self.orders
            .check_settled_fills()
            .map_err(Interrupt::Failed)?;
        let expected = self.orders.position();
        loop {
            let read = self.rest.position(&self.orders).await;
            let past_deadline = Instant::now() >= deadline;
            let text = |position| self.orders.position_text(position);
            if position_confirmed(VENUE, read, expected, past_deadline, text)
                .map_err(Interrupt::Failed)?
            {
                return Ok(());
            }
            self.idle(self.limits.poll).await?;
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

    /// Wait `duration`, answering pings and the strategy's requests.
    async fn idle(&mut self, duration: Duration) -> Result<(), Interrupt> {
        let until = sleep(duration);
        tokio::pin!(until);
        loop {
            tokio::select! {
                _ = &mut until => return Ok(()),
                // Updates and fills for orders being settled are dropped:
                // order status and the fill history account for them.
                frame = self.socket.next() => {
                    read_frame(&mut self.socket, frame, VENUE)
                        .await
                        .map_err(Interrupt::Lost)?;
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
                    RejectReason::NotSent("Hyperliquid is reconnecting".to_owned()),
                ));
            }
        }
    }
}
