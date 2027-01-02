//! Recovering a lost OKX private WebSocket connection:
//!
//! 1. Reject every unsent queued request as `NotSent` and drain untimed actions.
//! 2. Reconnect, log in, and resubscribe to `orders`, retrying with backoff up
//!    to `limits.reconnect` while rejecting any incoming commands as `Reconnecting`.
//! 3. Cancel every open order via REST `cancel-batch-orders`.
//! 4. Poll `GET /api/v5/trade/order` and `GET /api/v5/trade/fills` for each
//!    open order until all are settled, reconciling `Accepted` and any accepted
//!    amend before the fills that follow it.
//! 5. Confirm the account's position (perps) or base balance (spot) matches
//!    what the counted fills add up to; any mismatch is fatal.
//! 6. Re-arm OKX's `cancel-all-after` dead-man switch before resuming trading.

use super::{DEAD_MAN_SWITCH_TIMEOUT_SECS, Session, VENUE, open_session};
use crate::events::Attempt;
use crate::live_session::{
    SessionEnd, disconnected, drain_commands_during_recovery, fatal as session_fatal, read_frame,
    reject_command_during_recovery, retry_until_or_shutdown,
};
use crate::okx::MarketKind;
use crate::okx::orders::OkxOrders;
use crate::recovery::native::{Book, Recovery};
use crate::worker::now_timestamp_ns;
use futures_util::StreamExt;
use monte_execution::ExecutionError;
use tokio::time::{Instant, sleep};

/// Base tolerance for spot base balance reconciliation (scaled with balance
/// magnitude for large-unit spot tokens).
const SPOT_BALANCE_TOLERANCE: f64 = 1e-8;

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_dropped(VENUE, &reason);
        let disconnected_events = self.orders.clear_queues_on_disconnect(now_timestamp_ns());
        if !disconnected_events.is_empty() {
            self.output.emit_all(disconnected_events);
        }
        self.untimed.drain(&self.output);

        let kind = self.orders.units().kind();
        let inst_id = self.orders.units().inst_id().to_owned();
        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let url = self.websocket_url.clone();
        let creds = self.credentials.clone();

        // Reconnect while rejecting any strategy commands that arrive in the
        // meantime (and timing each rejected command locally).
        let socket = retry_until_or_shutdown(
            reconnect_deadline,
            Attempt::Reconnect("OKX"),
            &mut self.commands,
            &self.output,
            VENUE,
            || async { open_session(&url, &creds, kind, &inst_id).await },
        )
        .await
        .ok_or(SessionEnd::Shutdown)?
        .map_err(|error| {
            session_fatal(ExecutionError::new(format!(
                "OKX reconnect failed: {error}"
            )))
        })?;
        self.socket = socket;
        self.last_frame = Instant::now();

        self.reject_ready_commands()?;

        let settle_deadline = Instant::now() + self.limits.settle;

        let mut recovery = Recovery::new(VENUE, settle_deadline, true).map_err(session_fatal)?;
        recovery
            .run(
                self,
                |s| &s.orders.ledger,
                async |s| s.read_orders(&inst_id).await,
                Self::read_account,
                Self::wait_poll,
                session_fatal,
            )
            .await?;

        self.drain_dead_man_refresh().await;
        if let Err(error) = self
            .rest
            .cancel_all_after(DEAD_MAN_SWITCH_TIMEOUT_SECS)
            .await
        {
            return Err(SessionEnd::Fatal {
                error: ExecutionError::new(format!(
                    "OKX could not re-arm dead-man switch after recovery: {error}"
                )),
                connected: true,
            });
        }

        recovery.armed().map_err(session_fatal)?;
        // Refuse anything queued during settlement, position confirmation, or
        // dead-man switch re-arm so stale pre-recovery orders never enter `trade()`.
        self.reject_ready_commands()?;
        recovery.drained().map_err(session_fatal)?;
        crate::events::connection_restored(VENUE);
        Ok(())
    }

    fn reject_ready_commands(&mut self) -> Result<(), SessionEnd> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
            Err(SessionEnd::Shutdown)
        } else {
            Ok(())
        }
    }

    fn reject_during_recovery(&mut self, command: crate::worker::WorkerCommand) {
        reject_command_during_recovery(command, &self.output, VENUE);
    }

    /// Wait up to `self.limits.poll` between recovery REST polls while still
    /// draining WebSocket frames (keeping the socket alive and detecting
    /// disconnects) and exiting immediately if the strategy drops the venue.
    async fn wait_poll(&mut self) -> Result<(), SessionEnd> {
        let wake = sleep(self.limits.poll);
        tokio::pin!(wake);
        loop {
            tokio::select! {
                biased;
                _ = &mut wake => return Ok(()),
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return Err(SessionEnd::Shutdown);
                    };
                    self.reject_during_recovery(command);
                }
                frame = self.socket.next() => {
                    match read_frame(&mut self.socket, frame, VENUE).await {
                        Ok(text) => {
                            self.last_frame = Instant::now();
                            // REST settles the orders, but only this message
                            // says that the new subscription has ended.
                            if let Some(Ok(message)) = text.map(|text| serde_json::from_str(&text)) {
                                OkxOrders::check_event(&message).map_err(|error| {
                                    SessionEnd::Fatal { error, connected: true }
                                })?;
                            }
                        }
                        Err(reason) => return Err(disconnected(reason)),
                    }
                }
            }
        }
    }

    async fn read_orders(&mut self, inst_id: &str) -> Result<(), SessionEnd> {
        self.reject_ready_commands()?;
        let open = self.orders.open_cl_ord_ids();
        let _ = self.rest.cancel_batch_by_cl_ord_id(inst_id, &open).await;

        for cl_ord_id in open {
            let status = match self.rest.order_status(inst_id, &cl_ord_id).await {
                Ok(status) => status,
                Err(error) => {
                    crate::events::connection_recovery_failed(
                        VENUE,
                        "order query",
                        format_args!("{cl_ord_id}: {error}"),
                    );
                    continue;
                }
            };
            let mut order_events = Vec::new();
            if let Some(ref item) = status {
                let fills = match item["ordId"].as_str().filter(|s| !s.is_empty()) {
                    Some(ord_id) => match self.rest.fills_for_order(inst_id, ord_id).await {
                        Ok(fills) => Some(fills),
                        Err(error) => {
                            crate::events::connection_recovery_failed(
                                VENUE,
                                "trade history",
                                format_args!("{ord_id}: {error}"),
                            );
                            None
                        }
                    },
                    None => None,
                };
                self.orders
                    .settle_order(
                        &cl_ord_id,
                        item,
                        fills.as_deref(),
                        now_timestamp_ns(),
                        &mut order_events,
                    )
                    .map_err(|e| SessionEnd::Fatal {
                        error: e,
                        connected: true,
                    })?;
            }
            if !order_events.is_empty() {
                self.output.emit_all(order_events);
            }
        }
        Ok(())
    }

    async fn recovery_book(&self) -> Book {
        let inst_id = self.orders.units().inst_id();
        Book::after_sweep(
            VENUE,
            self.orders.has_open_orders(),
            self.rest.pending_orders_for(inst_id).await,
            async |ids| self.rest.cancel_batch_by_ord_id(inst_id, &ids).await,
        )
        .await
    }

    async fn read_account(&mut self, recovery: &mut Recovery) -> Result<bool, SessionEnd> {
        self.reject_ready_commands()?;
        let units = self.orders.units().clone();
        let book = self.recovery_book().await;
        let result = match units.kind() {
            MarketKind::Perp => {
                let read = self.rest.position_lots(&units).await;
                recovery.position(
                    book,
                    read,
                    self.orders.position_lots(),
                    Instant::now() >= recovery.deadline(),
                    |lots| units.signed_lots_to_base(lots).to_string(),
                )
            }
            MarketKind::Spot => {
                let expected = self.orders.base_balance();
                let tol = SPOT_BALANCE_TOLERANCE.max(expected.abs() * 1e-9);
                let read = self.rest.base_balance(units.base()).await;
                recovery.balance(
                    book,
                    units.base(),
                    read,
                    expected,
                    tol,
                    Instant::now() >= recovery.deadline(),
                )
            }
        };
        result.map_err(|error| SessionEnd::Fatal {
            error,
            connected: true,
        })
    }
}
