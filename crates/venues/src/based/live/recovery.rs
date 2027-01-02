//! Recovering a lost Based User Data Stream, dead-man switch refresh failure,
//! `userStreamResync` (`c=false`), or ambiguous REST order reply:
//!
//! 1. Abort in-flight REST tasks, flush untimed records, and reject queued commands.
//! 2. Re-sync server time, mint a fresh `listenKey`, reconnect the User Data Stream,
//!    and re-arm `countdownCancelAll` (perps).
//! 3. Cancel every open order on the symbol over REST (`DELETE /fapi/v1/allOpenOrders`).
//! 4. Poll `GET /fapi/v1/order` and `GET /fapi/v1/userTrades` (paginated at 500/page)
//!    until every tracked order is terminal.
//! 5. Confirm the account's position (Perp) or base balance (Spot) matches startup + fills.

use super::{DEAD_MAN_HORIZON_MS, Session, open_user_stream};
use crate::based::Category;
use crate::binance_compat::{
    RestOrderStatus,
    sweep::{self, SweepSession},
};
use crate::events::Attempt;
use crate::live_session::{
    Interrupt, drain_commands_during_recovery, retry_until_or_shutdown, wait_poll_commands,
};
use crate::recovery::{Reply, driver::RecoveryDriver};
use crate::worker::now_timestamp_ns;
use monte_core::InternalOrderId;
use monte_execution::ExecutionError;
use tokio::time::Instant;

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), Interrupt> {
        crate::events::connection_dropped(Self::VENUE, &reason);
        self.inflight_rest.abort_all();
        while self.inflight_rest.join_next().await.is_some() {}
        self.untimed.drain(&self.output);
        self.drain()?;

        let mut episode =
            RecoveryDriver::symbol(Self::VENUE, self.limits, self.category == Category::Perp)
                .map_err(Interrupt::Failed)?;
        episode.watch(
            &mut self.output,
            self.orders.exposure().map_err(Interrupt::Failed)?,
        );
        let reconnect_deadline = episode.deadline();
        let _ = self.rest.sync_server_time().await;
        let user_stream_url = self.user_stream_url.clone();
        let category = self.category;
        let rest = &self.rest;
        let (user_stream, listen_key) = retry_until_or_shutdown(
            reconnect_deadline,
            Attempt::Reconnect("Based"),
            &mut self.commands,
            &self.output,
            "Based",
            || async {
                let (ws, listen_key) = open_user_stream(&user_stream_url, rest).await?;
                if category == crate::based::Category::Perp {
                    rest.countdown_cancel_all(DEAD_MAN_HORIZON_MS)
                        .await
                        .map_err(|e| format!("re-arm dead-man switch: {e}"))?;
                }
                Ok((ws, listen_key))
            },
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(|e| {
            Interrupt::Failed(ExecutionError::new(format!("Based reconnect failed: {e}")))
        })?;

        self.user_stream = user_stream;
        self.listen_key = listen_key;
        self.last_user_stream_frame = Instant::now();
        self.user_stream_connected_at = Instant::now();
        self.stream_gap_since = None;
        self.keepalive_needed = false;
        self.keepalive_failures = 0;
        self.keepalive_inflight = false;

        sweep::settle(self, episode).await?;
        self.orders.clear_stream_gap();
        crate::events::connection_restored(Self::VENUE);
        Ok(())
    }
}

impl SweepSession for Session {
    const VENUE: &'static str = "Based";

    fn drain(&mut self) -> Result<(), Interrupt> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, Self::VENUE) {
            Err(Interrupt::Shutdown)
        } else {
            Ok(())
        }
    }

    async fn wait(&mut self) -> Result<(), Interrupt> {
        wait_poll_commands(
            self.limits.poll,
            &mut self.commands,
            &self.output,
            Self::VENUE,
        )
        .await
    }

    async fn cancel_symbol(&self) -> Result<(), String> {
        self.rest.cancel_all_open_orders().await
    }

    fn open_orders(&mut self) -> Vec<(InternalOrderId, String, Option<u64>)> {
        let events = self
            .orders
            .settle_orphaned_modify_children(now_timestamp_ns());
        self.output.emit_all(events);
        self.orders.open_order_client_ids()
    }

    async fn query(&self, client: &str) -> Result<Option<RestOrderStatus>, String> {
        self.rest
            .query_order(client, self.orders.units.step_size())
            .await
    }

    fn resolve(
        &mut self,
        id: &InternalOrderId,
        status: &RestOrderStatus,
    ) -> Result<InternalOrderId, Interrupt> {
        let (owner, events) = self
            .orders
            .resolve_rest_status(id, status, now_timestamp_ns())
            .map_err(Interrupt::Failed)?;
        self.output.emit_all(events);
        Ok(owner)
    }

    fn trade_cursor(&self) -> Option<u64> {
        self.orders.last_trade_id().and_then(|id| id.checked_add(1))
    }

    async fn replay_trades(&mut self, from: Option<u64>) -> Result<bool, Interrupt> {
        let trades = match self.rest.user_trades(self.session_start_ms, from).await {
            Ok(trades) => trades,
            Err(error) => {
                crate::events::connection_recovery_failed(Self::VENUE, "trade history", &error);
                return Ok(false);
            }
        };
        let events = self
            .orders
            .settle_trades(&trades, now_timestamp_ns())
            .map_err(Interrupt::Failed)?;
        self.output.emit_all(events);
        Ok(true)
    }

    fn settle_order(&mut self, id: &InternalOrderId, status: &RestOrderStatus) {
        self.output
            .emit_all(self.orders.settle_order(id, status, now_timestamp_ns()));
    }

    fn projection(&self) -> Option<Reply> {
        if self.orders.has_open_orders() {
            return None;
        }
        Some(match self.category {
            Category::Perp => Reply::Projection(self.orders.expected_perp_position_steps()),
            Category::Spot => Reply::SpotProjection {
                balance: self.orders.expected_spot_base_balance(),
                tolerance: self.orders.units.step_size() * 0.25,
            },
        })
    }

    async fn account(&self) -> Result<Reply, String> {
        let book_empty = self
            .rest
            .open_orders(&[("symbol", self.rest.symbol().to_owned())])
            .await?
            .is_empty();
        Ok(match self.category {
            Category::Perp => Reply::Account {
                position: Some(self.rest.read_perp_position(&self.orders.units).await?),
                book_empty,
            },
            Category::Spot => Reply::SpotAccount {
                balance: self.rest.read_spot_base_balance(&self.orders.base).await?,
                book_empty,
            },
        })
    }

    async fn rearm(&self) -> Result<(), String> {
        self.rest.countdown_cancel_all(DEAD_MAN_HORIZON_MS).await
    }
}
