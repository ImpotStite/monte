//! Reconnect and account reconciliation for a lost Bybit session.
//!
//! On a disconnect or silence on either the Private WS or the Trade WS:
//! 1. Rejects queued unsent requests (`NotSent`).
//! 2. Reconnects both sockets with backoff (`retry_until`), refusing new
//!    submits meanwhile.
//! 3. Cancels every open order on `(category, symbol)` over REST.
//! 4. Polls `/v5/execution/list` and `/v5/order/realtime` + `/v5/order/history`
//!    until every open order is settled.
//! 5. Confirms the account's linear position or spot base balance matches
//!    `initial + fills`. A mismatch or unrecoverable state is fatal.

use super::{Session, open_private_ws, open_trade_ws};
use crate::bybit::Category;
use crate::bybit::signing::now_unix_ms;
use crate::events::Attempt;
use crate::live_session::{
    SessionEnd, disconnected, drain_commands_during_recovery, fatal, read_frame,
    reject_command_during_recovery, retry_until_or_shutdown,
};
use crate::recovery::{
    driver::units,
    native::{Book, Recovery},
};
use crate::worker::now_timestamp_ns;
use futures_util::StreamExt;
use monte_execution::ExecutionError;
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

/// Base tolerance for spot base balance reconciliation (scaled with balance
/// magnitude for large-unit spot tokens).
const SPOT_BALANCE_TOLERANCE: f64 = 1e-8;

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_dropped(super::VENUE, &reason);
        let quiet_ms = self.last_private_frame.elapsed().as_millis() as u64;
        self.stream_lost_ms
            .get_or_insert_with(|| now_unix_ms().saturating_sub(quiet_ms));
        let now = now_timestamp_ns();
        let rejected = self.orders.reject_queued(&reason, now);
        self.emit(rejected);
        self.untimed.drain(&self.output);

        let _ = self.trade_ws.close(None).await;
        let _ = self.private_ws.close(None).await;

        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let private_url = self.private_ws_url.clone();
        let trade_url = self.trade_ws_url.clone();
        let signer = self.signer.clone();
        let category = self.category;

        let (private_ws, trade_ws) = retry_until_or_shutdown(
            reconnect_deadline,
            Attempt::Reconnect("Bybit"),
            &mut self.commands,
            &self.output,
            "Bybit",
            async || {
                let private = open_private_ws(&private_url, &signer, category).await?;
                let trade = open_trade_ws(&trade_url, &signer).await?;
                Ok((private, trade))
            },
        )
        .await
        .ok_or(SessionEnd::Shutdown)?
        .map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Bybit reconnect failed: {error}"
            )))
        })?;

        self.private_ws = private_ws;
        self.trade_ws = trade_ws;
        self.last_private_frame = Instant::now();
        self.last_trade_frame = Instant::now();

        self.reject_pending_commands()?;

        // Cancel everything resting on our symbol before settling orders, even
        // if no orders are locally tracked, so any untracked order is cleared.
        let symbol = self.orders.units().symbol.clone();
        let cancel_deadline = Instant::now() + self.limits.settle;
        let rest = &self.rest;
        retry_until_or_shutdown(
            cancel_deadline,
            Attempt::Recover("Bybit", "cancel"),
            &mut self.commands,
            &self.output,
            "Bybit",
            async || rest.cancel_all(category, &symbol).await,
        )
        .await
        .ok_or(SessionEnd::Shutdown)?
        .map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Bybit recovery cancel-all failed: {error}"
            )))
        })?;

        let recovery = self.settle_orders_and_position(cancel_deadline).await?;
        self.read_missed_funding(recovery.deadline()).await?;
        // Refuse anything queued during the final position/balance read so
        // stale pre-recovery orders never enter `trade()`.
        self.reject_pending_commands()?;
        recovery.drained().map_err(fatal)?;
        // Refresh silence timers so a long REST settlement does not trigger
        // an immediate silence disconnect on the first heartbeat back in trade().
        self.last_private_frame = Instant::now();
        self.last_trade_frame = Instant::now();
        crate::events::connection_restored(super::VENUE);
        Ok(())
    }

    async fn settle_orders_and_position(
        &mut self,
        deadline: Instant,
    ) -> Result<Recovery, SessionEnd> {
        let mut recovery = Recovery::new("Bybit", deadline, false).map_err(fatal)?;

        recovery
            .run(
                self,
                |s| &s.orders.ledger,
                Self::read_orders,
                Self::read_account,
                async |s| s.recover_wait(s.limits.poll).await,
                fatal,
            )
            .await?;
        Ok(recovery)
    }

    async fn read_orders(&mut self) -> Result<(), SessionEnd> {
        let category = self.category;
        let symbol = self.orders.units().symbol.clone();
        self.reject_pending_commands()?;
        let now = now_timestamp_ns();

        // Pull fills first so terminal order statuses see all fills.
        // Anchor to the oldest open order (bounded below by started_ms so
        // we never pull prior runs' fills and stay inside Bybit's 7-day
        // startTime window).
        let exec_start_ms = self
            .orders
            .oldest_open_ms()
            .unwrap_or_else(now_unix_ms)
            .saturating_sub(5_000)
            .max(self.started_ms);
        match self
            .rest
            .executions_since(category, &symbol, exec_start_ms)
            .await
        {
            Ok(mut fills) => {
                // Bybit returns newest first; apply oldest first.
                fills.reverse();
                let mut events = Vec::new();
                for fill in &fills {
                    self.orders
                        .apply_execution(fill, now, &mut events)
                        .map_err(fatal)?;
                }
                self.emit(events);
            }
            Err(error) => {
                crate::events::connection_recovery_failed(super::VENUE, "trade history", &error);
                return Ok(());
            }
        }

        let open = self.orders.open_order_link_ids();
        for (internal_id, link_id, _) in open {
            match self
                .rest
                .order_by_link_id(category, &symbol, &link_id)
                .await
            {
                Ok(Some(order_json)) => {
                    let mut events = Vec::new();
                    self.orders
                        .apply_order_update(&order_json, now, &mut events)
                        .map_err(fatal)?;
                    self.emit(events);
                }
                Ok(None) => continue,
                Err(error) => {
                    crate::events::connection_recovery_failed(
                        super::VENUE,
                        "order query",
                        format_args!("{internal_id}: {error}"),
                    );
                }
            }
        }
        Ok(())
    }

    /// Funding settles whether or not an order is open, but `read_orders`
    /// runs only with one open. A read still failing at `deadline` is left to
    /// the next recovery.
    async fn read_missed_funding(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        let Some(lost_ms) = self
            .stream_lost_ms
            .filter(|_| self.category == Category::Linear)
        else {
            return Ok(());
        };
        let start_ms = lost_ms.saturating_sub(5_000).max(self.started_ms);
        let symbol = self.orders.units().symbol.clone();
        loop {
            match self
                .rest
                .executions_since(self.category, &symbol, start_ms)
                .await
            {
                Ok(executions) => {
                    let mut events = Vec::new();
                    for item in executions.iter().rev() {
                        if item["execType"] == "Funding" {
                            self.orders
                                .apply_execution(item, now_timestamp_ns(), &mut events)
                                .map_err(fatal)?;
                        }
                    }
                    self.emit(events);
                    self.stream_lost_ms = None;
                    return Ok(());
                }
                Err(error) => crate::events::connection_recovery_failed(
                    super::VENUE,
                    "funding history",
                    &error,
                ),
            }
            if Instant::now() + self.limits.poll >= deadline {
                return Ok(());
            }
            self.recover_wait(self.limits.poll).await?;
        }
    }

    async fn read_account(&mut self, recovery: &mut Recovery) -> Result<bool, SessionEnd> {
        let deadline = recovery.deadline();
        let symbol = self.orders.units().symbol.clone();
        let base = self.orders.units().base.clone();
        let category = self.category;
        // 2. Confirm account position (linear) or base balance (spot) matches fills.
        let expected = self.orders.expected_position();
        self.reject_pending_commands()?;
        let book = Book::after_sweep(
            "Bybit",
            self.orders.has_open_orders(),
            self.rest.open_on_symbol(category, &symbol).await,
            async |_| self.rest.cancel_all(category, &symbol).await,
        )
        .await;
        match category {
            Category::Linear => {
                let step = self.orders.units().qty_step.value();
                let expected = units(expected, step).map_err(fatal)?;
                let read = self
                    .rest
                    .linear_position(&symbol)
                    .await
                    .and_then(|size| units(size, step).map_err(|error| error.to_string()));
                recovery.position(book, read, expected, Instant::now() >= deadline, |steps| {
                    format!("{:.8}", steps as f64 * step)
                })
            }
            Category::Spot => {
                let tolerance = SPOT_BALANCE_TOLERANCE.max(expected.abs() * 1e-9);
                let read = self.rest.spot_base_balance(&base).await;
                recovery.balance(
                    book,
                    &base,
                    read,
                    expected,
                    tolerance,
                    Instant::now() >= deadline,
                )
            }
        }
        .map_err(fatal)
    }

    /// Wait up to `delay` while keeping the reconnected websockets drained
    /// (answering pings and applying any live updates) and rejecting incoming
    /// commands or exiting immediately on shutdown.
    async fn recover_wait(&mut self, delay: Duration) -> Result<(), SessionEnd> {
        let until = Instant::now() + delay;
        loop {
            tokio::select! {
                _ = sleep_until(until) => return Ok(()),
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return Err(SessionEnd::Shutdown);
                    };
                    reject_command_during_recovery(command, &self.output, "Bybit");
                }
                frame = self.private_ws.next() => {
                    match read_frame(&mut self.private_ws, frame, "Bybit private WS").await {
                        Ok(Some(text)) => {
                            self.last_private_frame = Instant::now();
                            self.handle_private_text(&text)?;
                        }
                        Ok(None) => {
                            self.last_private_frame = Instant::now();
                        }
                        Err(reason) => return Err(disconnected(reason)),
                    }
                }
                frame = self.trade_ws.next() => {
                    match read_frame(&mut self.trade_ws, frame, "Bybit trade WS").await {
                        Ok(Some(text)) => {
                            self.last_trade_frame = Instant::now();
                            self.handle_trade_text(&text)?;
                        }
                        Ok(None) => {
                            self.last_trade_frame = Instant::now();
                        }
                        Err(reason) => return Err(disconnected(reason)),
                    }
                }
            }
        }
    }

    fn reject_pending_commands(&mut self) -> Result<(), SessionEnd> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, "Bybit") {
            return Err(SessionEnd::Shutdown);
        }
        Ok(())
    }
}
