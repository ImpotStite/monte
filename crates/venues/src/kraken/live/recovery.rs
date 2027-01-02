//! Reconnect recovery for Kraken Spot order entry.
//!
//! When the authenticated WebSocket drops or goes silent:
//! 1. Unsent queued orders are rejected locally (`NotSent`); commands arriving
//!    during recovery are refused with `Reconnecting` and timed immediately.
//! 2. A fresh WebSocket token is fetched and the socket reconnects and
//!    re-subscribes to `executions`.
//! 3. Any open orders are cancelled by `cl_ord_id` / REST `OpenOrders` (and
//!    retried in the settlement loop if `QueryOrders` still reports them open).
//! 4. Every tracked order is settled from REST `QueryOrders` (or the order
//!    lists, if Kraken never answered its placement) and `TradesHistory`,
//!    retrying missing rows and stopping if still unresolved.
//! 5. While waiting between polls, recovery keeps servicing the new socket
//!    (detecting a second disconnect) and the command channel (detecting
//!    graceful shutdown immediately).
//! 6. The account's spot base balance is read from REST `Balance` and checked
//!    against `startup_base_balance + net_filled_lots`. An unexplained mismatch
//!    is fatal.

use super::{Session, VENUE, open_session};
use crate::events::Attempt;
use crate::live_session::{
    SessionEnd, disconnected, drain_commands_during_recovery, fatal, read_frame,
    reject_command_during_recovery, retry_until_or_shutdown,
};
use crate::recovery::native::{Book, Recovery};
use crate::worker::now_timestamp_ns;
use futures_util::StreamExt;
use monte_execution::ExecutionError;
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{Instant, sleep};

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_dropped(VENUE, &reason);
        let oldest_open_secs = self.orders.oldest_open_unix_secs().unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
        });
        let now = now_timestamp_ns();
        let (open_orders, unsent_events) = self.orders.begin_recovery(now);
        if !unsent_events.is_empty() {
            self.output.emit_all(unsent_events);
        }
        self.untimed.drain(&self.output);

        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let rest = &self.rest;
        let websocket_url = &self.websocket_url;
        let (token, socket) = retry_until_or_shutdown(
            reconnect_deadline,
            Attempt::Reconnect("Kraken"),
            &mut self.commands,
            &self.output,
            VENUE,
            || async {
                let token = rest.ws_token().await?;
                let socket = open_session(websocket_url, &token).await?;
                Ok((token, socket))
            },
        )
        .await
        .ok_or(SessionEnd::Shutdown)?
        .map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Kraken reconnect failed: {error}"
            )))
        })?;

        self.ws_token = token;
        self.socket = socket;
        self.last_frame = Instant::now();

        self.reject_pending_commands()?;

        // Cancel every tracked order over REST, plus any resting orders on this pair.
        for (cl_ord_id, order_id) in &open_orders {
            let cancel_result = match order_id.as_deref() {
                Some(txid) => self.rest.cancel_order_by_txid(txid).await,
                None => self.rest.cancel_order_by_cl_ord_id(cl_ord_id).await,
            };
            if let Err(error) = cancel_result {
                crate::events::connection_recovery_failed(
                    VENUE,
                    "cancel",
                    format_args!("{cl_ord_id}: {error}"),
                );
            }
        }
        match self.rest.open_orders(self.orders.units(), false).await {
            Ok(resting) => {
                for order in resting {
                    if let Err(error) = self.rest.cancel_order_by_txid(&order.order_id).await {
                        crate::events::connection_recovery_failed(
                            VENUE,
                            "cancel",
                            format_args!("{}: {error}", order.order_id),
                        );
                    }
                }
            }
            Err(error) => crate::events::connection_recovery_failed(
                VENUE,
                "cancel",
                format_args!("open orders: {error}"),
            ),
        }

        // Settle tracked orders from TradesHistory and QueryOrders.
        let settle_deadline = Instant::now() + self.limits.settle;
        let mut recovery = Recovery::new(VENUE, settle_deadline, false).map_err(fatal)?;

        let mut unresolved = open_orders;
        loop {
            self.reject_pending_commands()?;
            let past_deadline = Instant::now() >= settle_deadline;
            let now = now_timestamp_ns();

            if !unresolved.is_empty() {
                let pair = self.orders.units().pair.clone();
                let start = oldest_open_secs.saturating_sub(60);
                let trades = match self.rest.trades_history(&pair, start).await {
                    Ok(trades) => Some(trades),
                    Err(error) if past_deadline => {
                        return Err(fatal(ExecutionError::new(format!(
                            "Kraken recovery TradesHistory failed: {error}"
                        ))));
                    }
                    Err(error) => {
                        crate::events::connection_recovery_failed(VENUE, "trade history", &error);
                        None
                    }
                };

                if let Some(trades) = trades {
                    let mut queried_by_txid = Vec::new();
                    let mut queried_by_cloid = Vec::new();
                    for (cl_ord_id, order_id) in &unresolved {
                        match order_id {
                            Some(txid) => queried_by_txid.push(txid.clone()),
                            None => queried_by_cloid.push(cl_ord_id.clone()),
                        }
                    }

                    let mut infos_by_cloid = HashMap::new();
                    let mut query_failed = false;

                    if !queried_by_txid.is_empty() {
                        match self.rest.query_orders(&queried_by_txid).await {
                            Ok(map) => {
                                for (cl_ord_id, order_id) in &unresolved {
                                    if let Some(txid) = order_id
                                        && let Some(info) = map.get(txid)
                                    {
                                        infos_by_cloid.insert(
                                            cl_ord_id.clone(),
                                            Some((txid.clone(), info.clone())),
                                        );
                                    }
                                }
                            }
                            Err(error) if past_deadline => {
                                return Err(fatal(ExecutionError::new(format!(
                                    "Kraken recovery QueryOrders failed: {error}"
                                ))));
                            }
                            Err(error) => {
                                crate::events::connection_recovery_failed(
                                    VENUE,
                                    "order query",
                                    &error,
                                );
                                query_failed = true;
                            }
                        }
                    }

                    if !query_failed {
                        for cl_ord_id in queried_by_cloid {
                            match self.rest.query_order_by_cl_ord_id(&cl_ord_id).await {
                                Ok(found) => {
                                    infos_by_cloid.insert(cl_ord_id, found);
                                }
                                Err(error) if past_deadline => {
                                    return Err(fatal(ExecutionError::new(format!(
                                        "Kraken recovery order lookup ({cl_ord_id}) failed: {error}"
                                    ))));
                                }
                                Err(error) => {
                                    crate::events::connection_recovery_failed(
                                        VENUE,
                                        "order query",
                                        format_args!("{cl_ord_id}: {error}"),
                                    );
                                    query_failed = true;
                                    break;
                                }
                            }
                        }
                    }

                    if !query_failed {
                        // Bind any newly discovered order_ids before applying trades.
                        for (cl_ord_id, found) in &infos_by_cloid {
                            if let Some((txid, _)) = found {
                                self.orders.bind_order_id(cl_ord_id, txid).map_err(fatal)?;
                            }
                        }

                        for trade in &trades {
                            let events = self.orders.apply_rest_trade(trade, now).map_err(fatal)?;
                            if !events.is_empty() {
                                self.output.emit_all(events);
                            }
                        }

                        let mut next_unresolved = Vec::new();
                        for (cl_ord_id, order_id) in unresolved {
                            let entry = infos_by_cloid.get(&cl_ord_id).and_then(Option::as_ref);
                            let (oid, info) = match entry {
                                Some((txid, info)) => (Some(txid.as_str()), Some(info)),
                                None => (order_id.as_deref(), None),
                            };
                            // If Kraken still reports the order open/pending, retry its cancel.
                            if let Some(info) = info
                                && matches!(info.status.as_str(), "pending" | "open")
                            {
                                let _ = match oid {
                                    Some(txid) => self.rest.cancel_order_by_txid(txid).await,
                                    None => self.rest.cancel_order_by_cl_ord_id(&cl_ord_id).await,
                                };
                            }
                            let (settled, events) = self
                                .orders
                                .settle_from_rest(&cl_ord_id, oid, info, now)
                                .map_err(fatal)?;
                            if !events.is_empty() {
                                self.output.emit_all(events);
                            }
                            if !settled {
                                next_unresolved.push((cl_ord_id, oid.map(str::to_owned)));
                            }
                        }
                        unresolved = next_unresolved;
                    }
                }
            }

            let past_deadline = Instant::now() >= settle_deadline;
            if recovery
                .live_orders_ready(&self.orders.ledger)
                .map_err(fatal)?
            {
                let book = Book::after_sweep(
                    VENUE,
                    self.orders.has_open_orders(),
                    self.rest.open_orders(self.orders.units(), false).await,
                    async |open| {
                        for order in open {
                            self.rest.cancel_order_by_txid(&order.order_id).await?;
                        }
                        Ok(())
                    },
                )
                .await;
                let read = self
                    .rest
                    .balances(&self.orders.units().base, &self.orders.units().quote)
                    .await
                    .and_then(|(base, _)| self.orders.units().signed_quantity_to_lots(base));
                let expected = self.orders.base_balance_lots();
                let units = self.orders.units().clone();
                match recovery.position(book, read, expected, past_deadline, |lots| {
                    units.format_signed_lots(lots)
                }) {
                    Ok(true) => {
                        // Drain any commands that arrived while `balances()` was awaiting
                        // so stale pre-recovery orders never enter `trade()`.
                        self.reject_pending_commands()?;
                        recovery.drained().map_err(fatal)?;
                        crate::events::connection_restored(VENUE);
                        return Ok(());
                    }
                    Ok(false) => {}
                    Err(error) => return Err(fatal(error)),
                }
            }
            self.idle(self.limits.poll).await?;
        }
    }

    /// Wait up to `wait` between recovery polls while servicing the new socket
    /// (answering pings and noticing a second disconnect) and the command
    /// channel (rejecting commands and noticing graceful shutdown immediately).
    async fn idle(&mut self, wait: Duration) -> Result<(), SessionEnd> {
        let until = Instant::now() + wait;
        loop {
            let remaining = until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(());
            }
            tokio::select! {
                _ = sleep(remaining) => return Ok(()),
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return Err(SessionEnd::Shutdown);
                    };
                    reject_command_during_recovery(command, &self.output, VENUE);
                }
                frame = self.socket.next() => {
                    match read_frame(&mut self.socket, frame, VENUE).await {
                        Ok(_) => self.last_frame = Instant::now(),
                        Err(reason) => return Err(disconnected(reason)),
                    }
                }
            }
        }
    }

    fn reject_pending_commands(&mut self) -> Result<(), SessionEnd> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
            Err(SessionEnd::Shutdown)
        } else {
            Ok(())
        }
    }
}
