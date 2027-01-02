//! Recovering a lost Binance WebSocket connection:
//!
//! 1. Reconnect the WebSocket API (and re-subscribe `userDataStream.subscribe.signature`
//!    on Spot, or create a new listenKey + User Data Stream socket on USD-M Perp).
//! 2. Cancel every open order on the symbol over REST.
//! 3. Settle every tracked open order from REST order queries and trade history
//!    since session start, deduplicating fills by trade ID.
//! 4. Confirm the account's position (Perp) or base balance (Spot) matches the
//!    expected value from startup + fills. Any unexplained discrepancy is fatal.

use super::{Session, open_sockets};
use crate::binance::Category;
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
        self.orders.clear_inflight();
        self.untimed.drain(&self.output);
        self.drain()?;

        let mut episode =
            RecoveryDriver::symbol(Self::VENUE, self.limits, false).map_err(Interrupt::Failed)?;
        episode.watch(
            &mut self.output,
            self.orders.exposure().map_err(Interrupt::Failed)?,
        );
        let reconnect_deadline = episode.deadline();
        let _ = self.rest.sync_server_time().await;
        let category = self.category;
        let ws_api_url = self.ws_api_url.clone();
        let usdm_user_stream_url = self.usdm_user_stream_url.clone();
        let rest = &self.rest;
        let signer = &self.orders.signer;
        let (ws_api, user_stream) = retry_until_or_shutdown(
            reconnect_deadline,
            Attempt::Reconnect("Binance"),
            &mut self.commands,
            &self.output,
            "Binance",
            || async {
                open_sockets(
                    category,
                    &ws_api_url,
                    usdm_user_stream_url.as_deref(),
                    rest,
                    signer,
                )
                .await
            },
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(|e| {
            Interrupt::Failed(ExecutionError::new(format!(
                "Binance reconnect failed: {e}"
            )))
        })?;

        self.ws_api = ws_api;
        self.user_stream = user_stream;
        let now = Instant::now();
        self.last_ws_api_frame = now;
        self.last_user_stream_frame = now;

        sweep::settle(self, episode).await?;
        crate::events::connection_restored(Self::VENUE);
        Ok(())
    }
}

impl SweepSession for Session {
    const VENUE: &'static str = "Binance";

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
        unreachable!("Binance does not arm a dead-man switch")
    }
}
