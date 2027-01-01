//! Engine.IO v4 / Socket.IO v4 WebSocket connections for `PENDLELOB`.
//!
//! Pendle's `"order-book"` Socket.IO event carries no market identifier inside
//! the payload, so the recorder opens one dedicated Socket.IO connection per
//! unique `(chain_id, market_address, precision_decimal)` room (shared by
//! paired `PT` and `YT` instruments). Every connection is polled in one event
//! loop via [`AnyConnection`]. One that closes, errors, or stalls past its
//! silence deadline is replaced alone: no other room shares its book.

use crate::recorder_websocket::{
    ConnectionHealth, ConnectionLost, ReceiveClock, RecorderWebSocket, connect_websocket,
};
use anyhow::{Context, Result};
use futures_util::{SinkExt, Stream};
use monte_venues::pendle_lob::VENUE;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use tokio::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::{
    Error as WsError, Message, client::IntoClientRequest, http::HeaderValue,
};

const PENDLE_ORIGIN: &str = "https://app.pendle.finance";

/// Handshake deadline before a newly opened Socket.IO connection must finish
/// connecting to `/pendle-v2` and sending its subscribe packet.
#[cfg(not(test))]
pub(super) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
#[cfg(test)]
pub(super) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);

/// Floor for the read deadline once the server has advertised its ping
/// interval. A configured maximum below this floor is used as-is.
const MIN_SILENCE_MS: u64 = 15_000;

/// Read deadline after the Engine.IO open frame: the server's
/// `pingInterval + pingTimeout`, raised to [`MIN_SILENCE_MS`] and cut at
/// `max` (`PENDLE_LOB_SILENCE_SECONDS`). A `max` below the floor is the
/// deadline itself, so an operator can still ask for a tighter bound.
pub(super) fn silence_after_open(
    ping_interval_ms: u64,
    ping_timeout_ms: u64,
    max: Duration,
) -> Duration {
    let max_ms = u64::try_from(max.as_millis()).unwrap_or(u64::MAX);
    let min_ms = MIN_SILENCE_MS.min(max_ms);
    let total_ms = ping_interval_ms.saturating_add(ping_timeout_ms);
    Duration::from_millis(total_ms.clamp(min_ms, max_ms))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HandshakeState {
    WaitingOpen,
    WaitingNamespace,
    Subscribed { last_book: Instant },
}

/// One dedicated Socket.IO connection subscribed to one Pendle market room.
pub(super) struct MarketConnection {
    /// Its index in `App::rooms`.
    pub(super) room_idx: usize,
    pub(super) label: String,
    pub(super) room: String,
    pub(super) targets: Vec<usize>,
    pub(super) ws: RecorderWebSocket,
    pub(super) clock: ReceiveClock,
    pub(super) state: HandshakeState,
    pub(super) connected_at: Instant,
    pub(super) last_inbound: Instant,
    /// `PENDLE_LOB_SILENCE_SECONDS`, the cap on the read deadline.
    pub(super) max_silence: Duration,
    pub(super) silence_limit: Duration,
    pub(super) health: ConnectionHealth,
    /// It has delivered a book.
    pub(super) has_book: bool,
}

impl MarketConnection {
    pub(super) fn update_silence_from_open(&mut self, ping_interval_ms: u64, ping_timeout_ms: u64) {
        self.silence_limit =
            silence_after_open(ping_interval_ms, ping_timeout_ms, self.max_silence);
    }

    pub(super) async fn send_text(&mut self, payload: String) -> Result<()> {
        self.ws
            .send(Message::Text(payload.into()))
            .await
            .with_context(|| format!("failed to write to {VENUE} websocket ({})", self.label))
    }
}

/// Open one Engine.IO v4 WebSocket connection for `room`.
pub(super) async fn connect(
    ws_url: &str,
    room_idx: usize,
    label: String,
    room: String,
    targets: Vec<usize>,
    max_silence: Duration,
) -> Result<MarketConnection> {
    let mut request = ws_url
        .into_client_request()
        .with_context(|| format!("invalid {VENUE} websocket URL {ws_url}"))?;
    request
        .headers_mut()
        .insert("Origin", HeaderValue::from_static(PENDLE_ORIGIN));
    let (ws, clock) = tokio::time::timeout(HANDSHAKE_TIMEOUT, connect_websocket(request))
        .await
        .map_err(|_| ConnectionLost(format!("{VENUE} ({label}) websocket connection timed out")))?
        .with_context(|| format!("failed to connect {VENUE} websocket {ws_url} ({label})"))?;
    let now = Instant::now();
    Ok(MarketConnection {
        room_idx,
        label,
        room,
        targets,
        ws,
        clock,
        state: HandshakeState::WaitingOpen,
        connected_at: now,
        last_inbound: now,
        max_silence,
        silence_limit: max_silence,
        health: ConnectionHealth::new(),
        has_book: false,
    })
}

#[cfg(test)]
mod silence_tests {
    use super::silence_after_open;
    use std::time::Duration;

    #[test]
    fn silence_tracks_server_pings_and_respects_the_configured_max() {
        let max = Duration::from_secs(60);
        assert_eq!(
            silence_after_open(25_000, 20_000, max),
            Duration::from_millis(45_000)
        );
        assert_eq!(
            silence_after_open(25_000, 20_000, Duration::from_secs(30)),
            Duration::from_secs(30)
        );
        assert_eq!(
            silence_after_open(1_000, 1_000, max),
            Duration::from_millis(15_000),
            "a tiny server ping interval must not kill the socket between heartbeats"
        );
        assert_eq!(
            silence_after_open(25_000, 20_000, Duration::from_secs(10)),
            Duration::from_secs(10),
            "a configured maximum below 15s is used as-is"
        );
    }
}

/// Polls all active [`MarketConnection`]s fairly (round-robin start offset) and
/// yields the next frame together with its connection index.
pub(super) struct AnyConnection<'a> {
    pub(super) connections: &'a mut [MarketConnection],
    pub(super) start: usize,
}

impl Future for AnyConnection<'_> {
    type Output = (usize, Option<Result<Message, WsError>>);

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let count = self.connections.len();
        let start = self.start;
        for offset in 0..count {
            let index = (start + offset) % count;
            if let Poll::Ready(message) = Pin::new(&mut self.connections[index].ws).poll_next(cx) {
                return Poll::Ready((index, message));
            }
        }
        Poll::Pending
    }
}
