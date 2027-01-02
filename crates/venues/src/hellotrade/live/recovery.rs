//! Recovering a lost trading connection without stopping the strategy.
//!
//! Execution reports sent while the connection was down are gone: a new
//! session's snapshot lists only the orders still resting, not the fills in
//! between. So recovery first makes the account's orders final, then reads
//! how each ended:
//!
//! 1. Reconnect, authenticate, subscribe, and cancel every order on the
//!    instrument. After that no order of ours can fill or change.
//! 2. Settle each open order from the REST order history, once that shows it
//!    ended: the history lags the venue by seconds, and an order it still
//!    shows live is read again. Fills the reports missed come out as one fill
//!    per order (see [`HelloTradeOrders::settle`]).
//! 3. Check that the account's position is what the reported fills add up
//!    to. A mismatch means something was missed, and is fatal.
//!
//! A placement still queued when the connection dropped never went out, so it
//! is rejected at once. One sent but never acknowledged may or may not have
//! arrived, and the history lags, so not finding it there proves nothing.
//! Recovery sends another cancel-all, signed with the placement's own nonce,
//! which HelloTrade accepts only once per wallet. If it accepts the
//! cancel-all, it never accepted the placement and never can, so the
//! placement is rejected. If it refuses, only the history can resolve the
//! placement, and if it never does, the worker stops.
//!
//! The order history has lagged the venue by up to about 6 s, which the
//! settle window ([`RecoveryLimits::settle`]) allows for.
//!
//! While recovering, the session still answers the venue's pings so the new
//! connection is not dropped as idle. The strategy's submits are refused
//! rather than queued, so no quote goes out at a stale price, and its cancels
//! are recorded as requested: the cancel-all already covers them.

use super::{HANDSHAKE_TIMEOUT, Session, VENUE, cancel_all, open_session};
use crate::events::Attempt;
use crate::hellotrade::orders::{CancelAction, HelloTradeOrders};
#[cfg(doc)]
use crate::live_session::RecoveryLimits;
use crate::live_session::{
    Interrupt, SessionEnd, Socket, fatal, next_json, next_recovery_command, post_json, retry_until,
    send_text,
};
use crate::recovery::native::{Book, Recovery};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use monte_execution::{ExecutionError, RejectReason};
use serde_json::Value;

use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

/// How long to wait for the reply to a cancel-all that reuses a placement's
/// nonce.
const NONCE_REPLY_TIMEOUT: Duration = Duration::from_secs(2);

/// HelloTrade's REST API for one wallet: public reads, and the signed leverage
/// update.
pub(crate) struct Rest {
    client: reqwest::Client,
    api_url: String,
    wallet: String,
}

impl Rest {
    pub(crate) fn new(api_url: &str, wallet: String) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(HANDSHAKE_TIMEOUT)
            .build()
            .map_err(|error| format!("cannot build the HelloTrade REST client: {error}"))?;
        Ok(Self {
            client,
            api_url: api_url.trim_end_matches('/').to_owned(),
            wallet,
        })
    }

    async fn get(&self, path: &str) -> Result<Value, String> {
        let url = format!("{}/{path}", self.api_url);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| format!("HelloTrade {path}: {error}"))?;
        response
            .json()
            .await
            .map_err(|error| format!("HelloTrade {path}: {error}"))
    }

    /// POST `body`; a refusal carries HelloTrade's reason in its body.
    async fn post(&self, path: &str, body: &Value) -> Result<Value, String> {
        let url = format!("{}/{path}", self.api_url);
        post_json(
            &self.client,
            &url,
            &format!("{VENUE} {path}"),
            body.to_string(),
        )
        .await
    }

    /// Set the instrument's cross-margin leverage, and wait until the account
    /// shows it. A flat account lists no leverage, so the update is then
    /// taken as applied once HelloTrade accepts it.
    pub(crate) async fn set_leverage(
        &self,
        orders: &mut HelloTradeOrders,
        leverage: u32,
        poll: Duration,
    ) -> Result<(), String> {
        let body = orders.leverage_update(leverage, now_timestamp_ns())?;
        let instrument = body["instrument"].as_str().unwrap_or_default();
        let reply = self.post("update_leverage", &body).await?;
        if reply["status"] != "Submitted" {
            return Err(format!(
                "HelloTrade update_leverage: unexpected reply {reply}"
            ));
        }
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        loop {
            let summary = self
                .get(&format!("account_summary?wallet={}", self.wallet))
                .await?;
            match orders.summary_leverage(&summary)? {
                None => {
                    eprintln!(
                        "HelloTrade: set {instrument} leverage to {leverage}x; the account has no position to show it"
                    );
                    return Ok(());
                }
                Some(read) if read == f64::from(leverage) => {
                    eprintln!("HelloTrade: {instrument} leverage is {leverage}x");
                    return Ok(());
                }
                Some(read) if Instant::now() >= deadline => {
                    return Err(format!(
                        "HelloTrade {instrument} leverage is still {read}x, not the configured {leverage}x"
                    ));
                }
                Some(_) => sleep(poll).await,
            }
        }
    }

    /// The order history's record of an order, if it has one yet.
    async fn order(&self, trader_order_id: u64) -> Result<Option<Value>, String> {
        let reply = self
            .get(&format!(
                "historic/orders?wallet={}&traderOrderId={trader_order_id}",
                self.wallet
            ))
            .await?;
        let orders = reply["orders"]
            .as_array()
            .ok_or_else(|| format!("HelloTrade historic/orders: unexpected reply {reply}"))?;
        Ok(orders
            .iter()
            .find(|order| order["traderOrderId"].as_u64() == Some(trader_order_id))
            .cloned())
    }

    /// The account's position in the instrument, in quantity units.
    pub(crate) async fn position(&self, orders: &HelloTradeOrders) -> Result<i128, String> {
        let summary = self
            .get(&format!("account_summary?wallet={}", self.wallet))
            .await?;
        orders.summary_position(&summary)
    }
}

impl Session {
    /// Reconnect and settle every open order. An error ends the session.
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        crate::events::connection_dropped_with(VENUE, self.orders.open_orders().len(), &reason);
        // What is still queued never went out: those placements never
        // reached the venue, and the cancel-all covers those cancels.
        let now = now_timestamp_ns();
        for (_, placement_id, _) in std::mem::take(&mut self.outbox) {
            if let Some(id) = placement_id {
                let rejected = self.orders.lose(id, now).map_err(fatal)?;
                self.output.emit(rejected);
            }
        }
        let started = Instant::now();
        let recovery = loop {
            self.reconnect(started + self.limits.reconnect).await?;
            // Each attempt settles over a window of its own: the cancel-all
            // it just sent takes as long to reach the order history as the
            // first one did.
            let deadline = Instant::now() + self.limits.settle;
            let interrupt = match self.settle(deadline).await {
                Ok(recovery) => break recovery,
                Err(interrupt) => interrupt,
            };
            match interrupt {
                Interrupt::Shutdown => return Err(SessionEnd::Shutdown),
                Interrupt::Failed(error) => return Err(fatal(error)),
                Interrupt::Lost(reason) => {
                    crate::events::connection_reconnect_failed(VENUE, &reason);
                }
            }
        };
        // Refuse what queued while reconnecting, as settling refused the rest.
        while let Ok(command) = self.commands.try_recv() {
            self.output.answered_locally(&command);
            self.on_recovery_command(command);
        }
        recovery.drained().map_err(fatal)?;
        self.last_frame = Instant::now();
        crate::events::connection_restored_at(
            VENUE,
            started.elapsed(),
            &self.orders.position_text(self.orders.position()),
        );
        Ok(())
    }

    /// Open a subscribed session and cancel every order on the instrument,
    /// retrying with backoff until `deadline`.
    async fn reconnect(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        self.socket = retry_until(deadline, Attempt::Reconnect("HelloTrade"), async || {
            self.open_and_cancel_all().await
        })
        .await
        .map_err(|error| {
            fatal(ExecutionError::new(format!(
                "HelloTrade could not reconnect: {error}"
            )))
        })?;
        Ok(())
    }

    async fn open_and_cancel_all(&mut self) -> Result<Socket, String> {
        let mut socket = open_session(&self.trading_url, &mut self.orders, true).await?;
        let message = self.orders.cancel_all(now_timestamp_ns())?;
        cancel_all(&mut socket, message).await?;
        Ok(socket)
    }

    /// Settle the open orders from the order history, then confirm the
    /// position, reading again each poll until `deadline`.
    async fn settle(&mut self, deadline: Instant) -> Result<Recovery, Interrupt> {
        let mut recovery = Recovery::new(VENUE, deadline, false).map_err(Interrupt::Failed)?;
        recovery
            .run(
                self,
                |s| &s.orders.ledger,
                Self::read_orders,
                Self::read_account,
                async |s| s.idle(s.limits.poll).await,
                Interrupt::Failed,
            )
            .await?;
        Ok(recovery)
    }
    async fn read_orders(&mut self) -> Result<(), Interrupt> {
        // One nonce a pass: a pass blocks for at most one reply, and many lost
        // placements stay under the venue's rate limit.
        let mut tried_nonce = false;
        for id in self.orders.open_orders() {
            let record = match self.rest.order(id).await {
                Ok(Some(record)) => record,
                Ok(None) => {
                    if tried_nonce {
                        continue;
                    }
                    let Some(cancel_all) = self
                        .orders
                        .nonce_cancel_all(id, now_timestamp_ns())
                        .map_err(|error| Interrupt::Failed(ExecutionError::new(error)))?
                    else {
                        continue;
                    };
                    tried_nonce = true;
                    if self.never_arrived(id, cancel_all).await? {
                        let rejected = self
                            .orders
                            .lose(id, now_timestamp_ns())
                            .map_err(Interrupt::Failed)?;
                        self.output.emit(rejected);
                    }
                    continue;
                }
                Err(error) => {
                    crate::events::connection_recovery_failed(VENUE, "order history", &error);
                    continue;
                }
            };
            match self.orders.settle(id, &record, now_timestamp_ns()) {
                Ok(Some(events)) => self.output.emit_all(events),
                Ok(None) => {}
                Err(error) => return Err(Interrupt::Failed(error)),
            }
        }
        Ok(())
    }

    /// Whether HelloTrade accepts `cancel_all`, signed with the nonce of a
    /// placement the history does not show, which proves the placement can
    /// never be accepted. If the connection drops first, the nonce is kept to
    /// try on the next one.
    async fn never_arrived(
        &mut self,
        trader_order_id: u64,
        cancel_all: String,
    ) -> Result<bool, Interrupt> {
        send_text(&mut self.socket, cancel_all)
            .await
            .map_err(Interrupt::Lost)?;
        // Neither reply names the nonce. Nothing else is outstanding on this
        // connection, so the first one answers this request.
        let reply = timeout(NONCE_REPLY_TIMEOUT, async {
            loop {
                let message = next_json(&mut self.socket, VENUE).await?;
                if matches!(message["type"].as_str(), Some("massCanceled" | "error")) {
                    return Ok(message);
                }
            }
        })
        .await;
        match reply {
            Ok(Ok(message)) if message["type"] == "massCanceled" => Ok(true),
            Ok(Ok(error)) => {
                self.orders.spend_nonce(trader_order_id);
                crate::events::order_state_unknown(
                    VENUE,
                    format_args!(
                        "order {trader_order_id} is not in the order history, and may have arrived: {error}"
                    ),
                );
                Ok(false)
            }
            Ok(Err(reason)) => Err(Interrupt::Lost(reason)),
            // A late reply would be taken for the next request's, so start
            // over on a new connection.
            Err(_) => {
                self.orders.spend_nonce(trader_order_id);
                Err(Interrupt::Lost(format!(
                    "no reply to the cancel-all for order {trader_order_id}"
                )))
            }
        }
    }

    async fn read_account(&mut self, recovery: &mut Recovery) -> Result<bool, Interrupt> {
        let read = self.rest.position(&self.orders).await;
        recovery
            .position(
                Book::swept(self.orders.has_open_orders()),
                read,
                self.orders.position(),
                Instant::now() >= recovery.deadline(),
                |position| self.orders.position_text(position),
            )
            .map_err(Interrupt::Failed)
    }

    /// Wait `duration`, answering pings and the strategy's requests.
    async fn idle(&mut self, duration: Duration) -> Result<(), Interrupt> {
        let until = sleep(duration);
        tokio::pin!(until);
        while let Some(command) =
            next_recovery_command(&mut self.socket, &mut self.commands, VENUE, until.as_mut())
                .await?
        {
            self.output.answered_locally(&command);
            self.on_recovery_command(command);
        }
        Ok(())
    }

    fn on_recovery_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Cancel(request) => match self.orders.cancel(request, now) {
                CancelAction::Send(_) | CancelAction::Deferred => {}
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
                    RejectReason::Reconnecting("HelloTrade is reconnecting".to_owned()),
                ));
            }
        }
    }
}
