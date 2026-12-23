//! Extended account updates shared by live trading and recovery.
use super::orders::{OrderTracker, WsOrder, WsTrade};
use crate::live_session::{Interrupt, Socket, read_frame};
use crate::worker::{WorkerOutput, now_timestamp_ns};
use futures_util::{FutureExt, StreamExt};
use monte_execution::ExecutionError;
use serde::Deserialize;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

#[derive(Deserialize)]
struct Envelope {
    #[serde(rename = "type", default)]
    msg_type: String,
    #[serde(default)]
    data: Value,
}

#[derive(Default, Deserialize)]
pub(super) struct AccountUpdate {
    orders: Option<Vec<WsOrder>>,
    trades: Option<Vec<WsTrade>>,
}

impl AccountUpdate {
    pub(super) fn parse(text: &str) -> Result<Self, ExecutionError> {
        let env: Envelope = serde_json::from_str(text).map_err(|err| {
            ExecutionError::new(format!("malformed Extended account WS JSON: {err}: {text}"))
        })?;
        if !matches!(env.msg_type.as_str(), "ORDER" | "TRADE") {
            return Ok(Self::default());
        }
        let mut update: Self = serde_json::from_value(env.data).map_err(|err| {
            ExecutionError::new(format!(
                "malformed Extended account WS {} payload: {err}",
                env.msg_type
            ))
        })?;
        if env.msg_type == "ORDER" {
            update.trades = None;
        } else {
            update.orders = None;
        }
        Ok(update)
    }

    pub(super) fn apply(
        self,
        tracker: &mut OrderTracker,
        output: &WorkerOutput,
    ) -> Result<(), ExecutionError> {
        let now = now_timestamp_ns();
        for order in self.orders.iter().flatten() {
            let events = tracker.on_order_update(order, now)?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }
        for trade in self.trades.iter().flatten() {
            let events = tracker.on_trade_update(trade, now)?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }
        Ok(())
    }
}

pub(super) struct Snapshot {
    pub open: Vec<WsOrder>,
    pub trades: Vec<WsTrade>,
}

/// One owner for both streams. Each poll consumes the trades and keeps
/// order reports until their cumulative quantities have been reconciled.
#[derive(Default)]
pub(super) struct RecoveryUpdates {
    orders: Vec<WsOrder>,
    trades: Vec<WsTrade>,
}

impl RecoveryUpdates {
    fn push(&mut self, text: &str) -> Result<(), ExecutionError> {
        let update = AccountUpdate::parse(text)?;
        for order in update.orders.into_iter().flatten() {
            order.check_account_status()?;
            self.orders.push(order);
        }
        for trade in update.trades.into_iter().flatten() {
            trade.check_account_status()?;
            self.trades.push(trade);
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.orders.is_empty() && self.trades.is_empty()
    }

    /// Index order IDs before matching fills. Defer terminal reports until
    /// all fills they imply have been emitted, regardless of the source.
    pub(super) fn reconcile(
        &mut self,
        tracker: &mut OrderTracker,
        snapshot: &mut Snapshot,
        pending: Option<&str>,
        output: &WorkerOutput,
    ) -> Result<bool, ExecutionError> {
        tracker.index_snapshot(&self.orders)?;
        let trades = &mut snapshot.trades;
        trades.append(&mut self.trades);
        trades.sort_by_key(|trade| trade.id);
        let now = now_timestamp_ns();
        for trade in trades.iter() {
            let events = tracker.on_trade_update(trade, now)?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }
        if tracker.needs_fill_replay() {
            return Ok(false);
        }
        let history = tracker.take_history();
        for order in snapshot
            .open
            .iter()
            .chain(history.values())
            .chain(&self.orders)
        {
            let events = tracker.on_order_update(order, now)?;
            if !events.is_empty() {
                output.emit_all(events);
            }
        }
        self.orders.clear();
        Ok(pending.is_none_or(|id| {
            tracker.is_terminal_external_id(id) || snapshot.open.iter().any(|o| o.external_id == id)
        }))
    }

    /// A REST failure can end a session with frames already queued on the
    /// original socket. Account-wide events may never appear in market REST.
    pub(super) fn drain_original(&mut self, mut socket: Socket) -> Result<(), ExecutionError> {
        while let Some(Some(Ok(frame))) = socket.next().now_or_never() {
            match frame {
                Message::Text(text) => self.push(&text)?,
                Message::Binary(bytes) => {
                    if let Ok(text) = std::str::from_utf8(&bytes) {
                        self.push(text)?;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        Ok(())
    }

    /// Service the private stream while a REST read, poll delay or switch
    /// refresh is pending. Fatal account events interrupt the operation.
    pub(super) async fn monitor<T>(
        &mut self,
        socket: &mut Socket,
        settlement: impl Future<Output = Result<T, Interrupt>>,
    ) -> Result<T, Interrupt> {
        tokio::pin!(settlement);
        loop {
            let frame = tokio::select! {
                // Check queued fatal events before accepting a ready re-arm.
                biased;
                frame = socket.next() => frame,
                result = &mut settlement => return result,
            };
            match frame {
                Some(Ok(Message::Binary(bytes))) => {
                    if let Ok(text) = std::str::from_utf8(&bytes) {
                        self.push(text).map_err(Interrupt::Failed)?;
                    }
                }
                other => {
                    if let Some(text) = read_frame(socket, other, "Extended")
                        .await
                        .map_err(Interrupt::Lost)?
                    {
                        self.push(&text).map_err(Interrupt::Failed)?;
                    }
                }
            }
        }
    }
}
