//! The websocket every recorder reads its venue from, and the clock that
//! says when each message arrived.
//!
//! A message's receive time is taken as the socket read returns its bytes,
//! beneath TLS and tungstenite, so the time they take (decrypting, framing,
//! and zeroing tungstenite's read buffer) counts toward a message's
//! received-to-published latency instead of hiding before it. When `next`
//! returns a message, its receive time is that of the most recent read: the
//! one that completed it. Messages that arrive in one read share it. Wakeup
//! is still before the stamp: the read runs once the task is woken.
//!
//! Each read also ACKs at once: see [`quick_ack`].
//!
//! A recorder that loses its connection reconnects in process instead of
//! exiting: see [`record_connections`].

use crate::background_avro_writer::WriterQueue;
use crate::events::{ConnectionLog, Retry};
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns};
use futures_util::{FutureExt, Stream, StreamExt};
use std::{
    fmt, io,
    os::fd::{AsRawFd, RawFd},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    task::{Context, Poll},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    time::{Duration, Instant},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{
        Error as WsError, Message, client::IntoClientRequest, error::UrlError,
        protocol::WebSocketConfig,
    },
};

/// Room tungstenite zeroes before each socket read. Its default, 128 KiB,
/// is zeroed in full on every read, even though a read rarely returns more
/// than one 16 KiB TLS record; on a busy feed that `memset` was half of the
/// instructions of the thread that reads the venue and publishes. A frame
/// larger than this still arrives whole: it takes more reads.
const WEBSOCKET_READ_BUFFER_BYTES: usize = 16 * 1024;

/// A recorder's connection to its venue.
pub(crate) type RecorderWebSocket = WebSocketStream<MaybeTlsStream<ReadStamped<TcpStream>>>;

/// When a recorder's socket last returned bytes.
#[derive(Clone)]
pub(crate) struct ReceiveClock {
    last_read_ns: Arc<AtomicI64>,
    /// Set while [`ReadyFrames`] looks for frames: the socket is not read.
    buffered_only: Arc<AtomicBool>,
}

impl ReceiveClock {
    /// Unix nanoseconds of the latest socket read that returned bytes: the
    /// receive time of the message `next` just returned.
    pub(crate) fn last_read_ns(&self) -> i64 {
        self.last_read_ns.load(Ordering::Relaxed)
    }
}

/// A stream that records when each read returns bytes.
pub(crate) struct ReadStamped<S> {
    inner: S,
    last_read_ns: Arc<AtomicI64>,
    buffered_only: Arc<AtomicBool>,
    /// Bytes were read since the last [`quick_ack`].
    unacked: bool,
}

impl<S: AsyncRead + Unpin + AsRawFd> AsyncRead for ReadStamped<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.buffered_only.load(Ordering::Relaxed) {
            // Only frames already read are wanted: no syscall, and no waker
            // to register, as `ReadyFrames` polls once and moves on.
            return Poll::Pending;
        }
        let filled = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if buf.filled().len() > filled {
            self.last_read_ns.store(now_ns(), Ordering::Relaxed);
            self.unacked = true;
        } else if poll.is_pending() && self.unacked {
            // About to wait: ACK now, off the path of the message just read.
            quick_ack(self.inner.as_raw_fd());
            self.unacked = false;
        }
        poll
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ReadStamped<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// ACK what has arrived now rather than on the kernel's delayed-ACK timer,
/// and leave the socket ACKing the next data at once. A recorder sends the
/// venue almost nothing, so without this every ACK waits: a venue that
/// leaves Nagle on then holds each small message until the last one is
/// ACKed, and in a benchmark runs of about 30 messages arrived together, up
/// to a millisecond late. Linux clears the flag as it acts on it, so it is
/// set again each time the socket has been read dry, before the recorder
/// waits for more. Other platforms (macOS, for local builds) have no such
/// option and keep the delayed ACK.
#[cfg(target_os = "linux")]
fn quick_ack(fd: RawFd) {
    let one: libc::c_int = 1;
    // SAFETY: setsockopt on a socket this stream owns, with an int value.
    // A failure only leaves the kernel's delayed ACK in place.
    unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_QUICKACK,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn quick_ack(_fd: RawFd) {}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos().min(i64::MAX as u128) as i64)
}

/// Most frames [`ReadyFrames`] hands out before the recorder goes back to its
/// other work (timers, config refreshes, shutdown) on a feed that never runs
/// dry. The recorder publishes what it has gathered first, so a long burst
/// is published in pieces rather than held.
pub(crate) const MAX_READY_FRAMES: usize = 256;

/// The frames a recorder can take after one it waited for without reading
/// the socket again: the rest of the read that completed it, already in the
/// websocket's and TLS's buffers, so all stamped with that read's time.
///
/// A recorder handles each one, then publishes once none is left, so the
/// frames of one socket read go out as one envelope per market (see
/// `live_publish::LiveBatcher`), as replay merges them into one packet.
/// Looking costs no syscall, so a read of one frame publishes as soon as it
/// did before.
pub(crate) struct ReadyFrames {
    taken: usize,
}

/// A frame [`ReadyFrames`] handed out.
pub(crate) struct ReadyFrame {
    /// What `next` returned for it.
    pub message: Option<Result<Message, WsError>>,
    /// When the read that completed it returned: its receive time.
    pub received_ns: i64,
}

impl ReadyFrames {
    pub(crate) fn new() -> Self {
        Self { taken: 0 }
    }

    /// The next frame of the read, if any is left; `None` once none is, or
    /// after [`MAX_READY_FRAMES`].
    pub(crate) fn next<S>(&mut self, ws: &mut S, clock: &ReceiveClock) -> Option<ReadyFrame>
    where
        S: Stream<Item = Result<Message, WsError>> + Unpin,
    {
        if self.taken >= MAX_READY_FRAMES {
            return None;
        }
        // Polling `next` is cancel safe: a frame not yet complete stays in
        // the stream's buffer for the next poll.
        let message = {
            let _guard = BufferedOnly::set(clock);
            ws.next().now_or_never()?
        };
        self.taken += 1;
        Some(ReadyFrame {
            message,
            received_ns: clock.last_read_ns(),
        })
    }
}

/// Keeps the socket unread while it lives.
struct BufferedOnly<'a>(&'a AtomicBool);

impl<'a> BufferedOnly<'a> {
    fn set(clock: &'a ReceiveClock) -> Self {
        clock.buffered_only.store(true, Ordering::Relaxed);
        Self(&clock.buffered_only)
    }
}

impl Drop for BufferedOnly<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Ask the kernel to busy-poll the NIC briefly before sleeping on the socket,
/// matching `net.core.busy_poll=50` without dedicating a spinning core.
#[cfg(target_os = "linux")]
const BUSY_POLL_USECS: libc::c_int = 50;

#[cfg(target_os = "linux")]
fn set_busy_poll(fd: RawFd) {
    let usecs: libc::c_int = BUSY_POLL_USECS;
    // SAFETY: setsockopt on a socket this stream owns, with an int value.
    // A failure (e.g. kernel without SO_BUSY_POLL) is non-fatal.
    unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            (&usecs as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn set_busy_poll(_fd: RawFd) {}

/// How long a venue may take to answer a recorder's handshake. Longer than the
/// limits some recorders set themselves.
const HANDSHAKE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 5 } else { 60 });

/// Connect a recorder's websocket, with a [`WEBSOCKET_READ_BUFFER_BYTES`]
/// read buffer, and return the clock its messages are stamped with. Every
/// recorder connects through this.
pub(crate) async fn connect_websocket<R>(
    request: R,
) -> Result<(RecorderWebSocket, ReceiveClock), WsError>
where
    R: IntoClientRequest + Unpin,
{
    let request = request.into_client_request()?;
    let uri = request.uri();
    let host = uri
        .host()
        .map(|host| host.trim_start_matches('[').trim_end_matches(']'))
        .ok_or(WsError::Url(UrlError::NoHostName))?;
    let port = uri
        .port_u16()
        .or(match uri.scheme_str() {
            Some("wss") => Some(443),
            Some("ws") => Some(80),
            _ => None,
        })
        .ok_or(WsError::Url(UrlError::UnsupportedUrlScheme))?;
    let socket = TcpStream::connect((host, port)).await?;
    // A recorder writes only subscribes and pongs; send them at once.
    socket.set_nodelay(true)?;
    set_busy_poll(socket.as_raw_fd());
    let last_read_ns = Arc::new(AtomicI64::new(now_ns()));
    let buffered_only = Arc::new(AtomicBool::new(false));
    let stream = ReadStamped {
        inner: socket,
        last_read_ns: Arc::clone(&last_read_ns),
        buffered_only: Arc::clone(&buffered_only),
        unacked: false,
    };
    let config = WebSocketConfig::default().read_buffer_size(WEBSOCKET_READ_BUFFER_BYTES);
    let handshake = client_async_tls_with_config(request, stream, Some(config), None);
    let (ws, _) = tokio::time::timeout(HANDSHAKE_LIMIT, handshake)
        .await
        .map_err(|_| WsError::Io(io::ErrorKind::TimedOut.into()))??;
    Ok((
        ws,
        ReceiveClock {
            last_read_ns,
            buffered_only,
        },
    ))
}

/// Default time a recorder websocket may go without any inbound frame before
/// the recorder gives it up as lost.
pub(crate) const DEFAULT_SILENCE_LIMIT: std::time::Duration =
    std::time::Duration::from_secs(if cfg!(test) { 2 } else { 60 });

/// Build a [`tokio::time::Interval`] whose first tick fires after `period`
/// (never immediately at tick 0) and skips missed ticks instead of bursting.
pub(crate) fn skip_interval(period: std::time::Duration) -> tokio::time::Interval {
    let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer
}

/// A connection the venue closed, said it would close, or let fall silent: a
/// new one may recover from it, as from a websocket error (see `is_lost`).
#[derive(Debug)]
pub(crate) struct ConnectionLost(pub(crate) String);

impl fmt::Display for ConnectionLost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConnectionLost {}

/// A connection given up because the venue's message rate limit is used up, or
/// would be by connecting. A new one waits [`RATE_LIMIT_DELAY`] first.
#[derive(Debug)]
pub(crate) struct RateLimited(pub(crate) String);

impl fmt::Display for RateLimited {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RateLimited {}

/// [`anyhow::bail!`] with a [`ConnectionLost`].
macro_rules! bail_lost {
    ($($message:tt)*) => {
        return Err(anyhow::Error::new($crate::recorder_websocket::ConnectionLost(
            std::fmt::format(format_args!($($message)*)),
        )))
    };
}
pub(crate) use bail_lost;

/// Handle `first_message` and drain every additional frame already buffered in
/// `ws` before returning, answering pings and passing each text/UTF-8-binary
/// payload to `on_text`. A closed or failed connection is a lost one.
pub(crate) async fn drain_ready_frames(
    ws: &mut RecorderWebSocket,
    receive_clock: &ReceiveClock,
    first_message: Option<Result<Message, WsError>>,
    venue: &str,
    mut on_text: impl FnMut(&str, i64) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    use anyhow::Context;
    use futures_util::SinkExt;

    let mut ready = ReadyFrames::new();
    let mut frame = (first_message, receive_clock.last_read_ns());
    loop {
        let (message, received_timestamp_ns) = frame;
        let Some(message) = message else {
            bail_lost!("{venue} websocket closed");
        };
        match message.with_context(|| format!("{venue} websocket error"))? {
            Message::Text(text) => on_text(&text, received_timestamp_ns)?,
            Message::Binary(bytes) => {
                let text = std::str::from_utf8(&bytes)
                    .with_context(|| format!("{venue} websocket binary message is not UTF-8"))?;
                on_text(text, received_timestamp_ns)?;
            }
            Message::Ping(payload) => {
                ws.send(Message::Pong(payload))
                    .await
                    .with_context(|| format!("failed to send {venue} pong"))?;
            }
            Message::Close(frame) => {
                bail_lost!("{venue} websocket closed by the venue: {frame:?}");
            }
            Message::Pong(_) | Message::Frame(_) => {}
        }
        let Some(next) = ready.next(ws, receive_clock) else {
            break;
        };
        frame = (next.message, next.received_ns);
    }
    Ok(())
}

/// Most reconnects in a row, none to a healthy connection, before a recorder
/// gives up and exits; `0` exits on the first lost connection.
pub(crate) const RECONNECT_LIMIT_ENV: &str = "WS_RECONNECT_LIMIT";
const DEFAULT_RECONNECT_LIMIT: u32 = 10;
/// The wait before each reconnect in a row, the last repeating (a 25th of it
/// in tests).
const RECONNECT_DELAYS_MS: [u64; 6] = [250, 500, 1_000, 2_000, 5_000, 10_000];
/// The least wait after [`RateLimited`]: limits count messages by the minute.
const RATE_LIMIT_DELAY: Duration = Duration::from_millis(if cfg!(test) { 500 } else { 60_000 });
/// A connection that still carried market data this long after it opened was
/// healthy: losing it starts the delays over.
pub(crate) const HEALTHY_AFTER: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 30 });
/// Longest a reconnect may take to connect and subscribe.
pub(crate) const RECONNECT_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 15 });

/// Whether a new connection may recover from `error`: a [`ConnectionLost`], a
/// [`RateLimited`], or a websocket error unless the request is at fault (a bad URL, or a
/// handshake refused with a 4xx status other than 408 or 429).
fn is_lost(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| match cause.downcast_ref::<WsError>() {
            Some(WsError::Url(_)) => false,
            Some(WsError::Http(response)) => {
                let status = response.status();
                !status.is_client_error() || matches!(status.as_u16(), 408 | 429)
            }
            Some(_) => true,
            None => cause.is::<ConnectionLost>() || cause.is::<RateLimited>(),
        })
}

/// What a frame a recorder handled carried.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Handled {
    /// A book, a change to one, a top of book or trades.
    MarketData,
    /// Anything else: a ping, a pong, a greeting or an acknowledgement.
    Control,
}

impl Handled {
    /// What a batch of books or trades carried: market data only if it holds
    /// any, so an empty one counts no more than an acknowledgement.
    pub(crate) fn batch_of<T>(records: &[T]) -> Self {
        if records.is_empty() {
            Self::Control
        } else {
            Self::MarketData
        }
    }
}

/// Whether a connection still carried market data [`HEALTHY_AFTER`] after it
/// opened: nothing else counts (pings, acknowledgements, the close that loses it).
pub(crate) struct ConnectionHealth {
    opened: Instant,
    healthy: bool,
}

impl ConnectionHealth {
    fn new() -> Self {
        Self {
            opened: Instant::now(),
            healthy: false,
        }
    }

    /// Note a frame the recorder just handled.
    pub(crate) fn note(&mut self, handled: Handled) {
        self.note_lane(handled, &mut true, true);
    }

    /// Note a frame the recorder just handled on one of two connections it
    /// loses together, which are healthy only once each is: `lane_healthy` is
    /// this one's own health, `other_healthy` the other's (`true` if none).
    pub(crate) fn note_lane(
        &mut self,
        handled: Handled,
        lane_healthy: &mut bool,
        other_healthy: bool,
    ) {
        if handled == Handled::MarketData && self.opened.elapsed() >= HEALTHY_AFTER {
            *lane_healthy = true;
            self.healthy |= other_healthy;
        }
    }
}

/// How many reconnects in a row a recorder has made, and may make.
struct Reconnects {
    limit: u32,
    in_a_row: u32,
}

impl Reconnects {
    fn from_env() -> anyhow::Result<Self> {
        use anyhow::Context;
        let limit = match std::env::var(RECONNECT_LIMIT_ENV) {
            Ok(value) => value
                .trim()
                .parse()
                .with_context(|| format!("invalid {RECONNECT_LIMIT_ENV} {value:?}"))?,
            Err(std::env::VarError::NotPresent) => DEFAULT_RECONNECT_LIMIT,
            Err(error) => return Err(error).context(RECONNECT_LIMIT_ENV),
        };
        Ok(Self { limit, in_a_row: 0 })
    }

    /// The wait before reconnecting after `error` ended a connection (or a
    /// reconnect), `healthy` or not, or the error to stop with.
    fn next_delay(&mut self, error: anyhow::Error, healthy: bool) -> anyhow::Result<Duration> {
        self.in_a_row = if healthy { 0 } else { self.in_a_row };
        let limit = self.limit;
        if !is_lost(&error) || limit == 0 {
            return Err(error);
        }
        if self.in_a_row >= limit {
            return Err(error.context(format!("gave up after {limit} reconnects in a row")));
        }
        let step = (self.in_a_row as usize).min(RECONNECT_DELAYS_MS.len() - 1);
        let delay_ms = RECONNECT_DELAYS_MS[step];
        let mut delay = Duration::from_millis(if cfg!(test) { delay_ms / 25 } else { delay_ms });
        if error.chain().any(|cause| cause.is::<RateLimited>()) {
            delay = delay.max(RATE_LIMIT_DELAY);
        }
        self.in_a_row += 1;
        Ok(delay)
    }

    /// The reconnect [`Self::next_delay`] just allowed, for its log line.
    fn retry(&self, delay: Duration) -> Retry {
        Retry {
            delay,
            attempt: Some((self.in_a_row, self.limit)),
        }
    }
}

/// A recorder's connection, and the clock its frames are stamped with.
pub(crate) type Connection = (RecorderWebSocket, ReceiveClock);
/// The shutdown signal, `RUN_SECONDS`' end, and the connection's health.
pub(crate) type Session<'a> = (
    &'a mut ShutdownSignal,
    Option<Instant>,
    &'a mut ConnectionHealth,
);

/// Record over one connection after another, keeping `state` across them,
/// until a shutdown signal or `run_seconds` stops the recorder, or an error
/// ends it. `connect` opens and subscribes each connection, and `record`
/// records from it until it ends. Once one is lost, `forget_books` empties
/// its books, and reconnects in a row back off from 250 ms to 10 s until the
/// limit, or an error no connection recovers from (see `is_lost`). Each loss,
/// failed reconnect and recovery is logged as an event of `logged`.
pub(crate) async fn record_connections<A, S, C, Connect, Record, Forget>(
    logged: ConnectionLog<'_>,
    run_seconds: Option<Duration>,
    app: &mut A,
    state: S,
    (mut connect, record, forget_books): (Connect, Record, Forget),
) -> anyhow::Result<()>
where
    Connect: AsyncFnMut(&mut A) -> anyhow::Result<C>,
    Record: AsyncFnMut(&mut A, C, &mut S, Session<'_>) -> anyhow::Result<()>,
    Forget: FnMut(&mut A) -> anyhow::Result<Vec<WriterQueue>>,
{
    let connect = async |app: &mut A, _: &mut S, delay: Option<Duration>| match delay {
        None => connect(app).await,
        Some(delay) => reconnect_after(delay, connect(app)).await,
    };
    record_connections_with(
        logged,
        run_seconds,
        app,
        state,
        (connect, record, forget_books),
    )
    .await
}

/// Wait `delay`, then `connect`, which is lost if it takes [`RECONNECT_TIMEOUT`].
pub(crate) async fn reconnect_after<C>(
    delay: Duration,
    connect: impl Future<Output = anyhow::Result<C>>,
) -> anyhow::Result<C> {
    tokio::time::sleep(delay).await;
    match tokio::time::timeout(RECONNECT_TIMEOUT, connect).await {
        Ok(connected) => connected,
        Err(_) => bail_lost!("no connection in {RECONNECT_TIMEOUT:?}"),
    }
}

/// [`record_connections`] for a recorder with other work to do while its
/// connection is replaced. `connect` also gets the state, and the wait before a
/// reconnect (`None` for the first connect), which it must pass to
/// [`reconnect_after`]. A stop drops it at any await.
pub(crate) async fn record_connections_with<A, S, C, Connect, Record, Forget>(
    logged: ConnectionLog<'_>,
    run_seconds: Option<Duration>,
    app: &mut A,
    mut state: S,
    (mut connect, mut record, mut forget_books): (Connect, Record, Forget),
) -> anyhow::Result<()>
where
    Connect: AsyncFnMut(&mut A, &mut S, Option<Duration>) -> anyhow::Result<C>,
    Record: AsyncFnMut(&mut A, C, &mut S, Session<'_>) -> anyhow::Result<()>,
    Forget: FnMut(&mut A) -> anyhow::Result<Vec<WriterQueue>>,
{
    let mut shutdown = ShutdownSignal::new()?;
    let mut reconnects = Reconnects::from_env()?;
    let stop_at = run_seconds.map(|duration| Instant::now() + duration);
    // A stop ends the first connect at once too, as it does a reconnect below.
    let mut connection = tokio::select! {
        biased;
        () = shutdown.recv() => return Ok(()),
        () = tokio::time::sleep_until(stop_at.unwrap_or_else(Instant::now)), if stop_at.is_some() => return Ok(()),
        connection = connect(app, &mut state, None) => connection?,
    };
    loop {
        let mut health = ConnectionHealth::new();
        let session = (&mut shutdown, stop_at, &mut health);
        let Err(error) = record(app, connection, &mut state, session).await else {
            return Ok(());
        };
        // Even the last allowed connection may have seeded fresh books.
        // A zero limit preserves the legacy exit without a marker.
        if reconnects.limit == 0 || !is_lost(&error) {
            return Err(error);
        }
        let writers = forget_books(app)?;
        let cause = format!("{error:#}");
        let mut delay = reconnects.next_delay(error, health.healthy)?;
        logged.dropped(&cause, reconnects.retry(delay));
        // Keep one timer across attempts. Rotation must neither cancel an
        // in-flight handshake nor restart the delay after a failed attempt.
        let rotation = async {
            let mut tick =
                skip_interval(Duration::from_millis(if cfg!(test) { 100 } else { 1_000 }));
            loop {
                tick.tick().await;
                let now_ns = now_timestamp_ns()?;
                for writer in &writers {
                    writer.close_expired(now_ns)?;
                }
            }
        };
        tokio::pin!(rotation);
        connection = loop {
            // A stop ends the wait, or the attempt, at once.
            let error = tokio::select! {
                biased;
                () = shutdown.recv() => return Ok(()),
                () = tokio::time::sleep_until(stop_at.unwrap_or_else(Instant::now)), if stop_at.is_some() => return Ok(()),
                result = &mut rotation => return result,
                attempt = connect(app, &mut state, Some(delay)) => match attempt {
                    Ok(connection) => {
                        logged.restored();
                        break connection;
                    }
                    Err(error) => error,
                },
            };
            let cause = format!("{error:#}");
            delay = reconnects.next_delay(error, false)?;
            logged.reconnect_failed(&cause, reconnects.retry(delay));
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message;

    /// A venue that accepts the connection but never answers must not hold the
    /// recorder.
    #[tokio::test]
    async fn an_unanswered_handshake_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let connected =
            tokio::time::timeout(Duration::from_secs(10), connect_websocket(&url)).await;
        assert!(matches!(
            connected,
            Ok(Err(WsError::Io(error))) if error.kind() == io::ErrorKind::TimedOut
        ));
    }

    /// After a frame it waited for, a recorder takes the rest of that read
    /// without waiting, stamped alike, and stops once it is used up, even
    /// with a later read's bytes waiting on the socket.
    #[tokio::test]
    async fn ready_frames_are_the_rest_of_the_read() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            // One write, so one read takes all three.
            for text in ["one", "two", "three"] {
                socket.feed(Message::Text(text.into())).await.unwrap();
            }
            socket.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            socket.send(Message::Text("four".into())).await.unwrap();
            socket.next().await;
        });
        let (mut ws, clock) = connect_websocket(url).await.unwrap();

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("one".into())
        );
        let one = clock.last_read_ns();
        let mut ready = ReadyFrames::new();
        for text in ["two", "three"] {
            let frame = ready.next(&mut ws, &clock).expect("read with one");
            assert_eq!(frame.message.unwrap().unwrap(), Message::Text(text.into()));
            assert_eq!(frame.received_ns, one);
        }
        assert!(ready.next(&mut ws, &clock).is_none(), "the read is used up");
        // Four arrives in a later read, which `ReadyFrames` leaves to the
        // recorder's wait: it never reads the socket.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            ready.next(&mut ws, &clock).is_none(),
            "four is not read yet"
        );

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("four".into())
        );
        assert!(clock.last_read_ns() > one);
        ws.close(None).await.unwrap();
        server.await.unwrap();
    }

    /// Messages that arrive in one read share its time, however late the
    /// recorder gets to the second; one sent later is stamped later.
    #[tokio::test]
    async fn a_message_is_stamped_when_its_bytes_were_read() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            // One write, so one read takes both.
            socket.feed(Message::Text("one".into())).await.unwrap();
            socket.feed(Message::Text("two".into())).await.unwrap();
            socket.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            socket.send(Message::Text("three".into())).await.unwrap();
            socket.next().await;
        });
        let (mut ws, clock) = connect_websocket(url).await.unwrap();

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("one".into())
        );
        let one = clock.last_read_ns();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("two".into())
        );
        assert_eq!(
            clock.last_read_ns(),
            one,
            "read with one, so stamped with it"
        );

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("three".into())
        );
        let three = clock.last_read_ns();
        assert!(
            three - one >= 90_000_000,
            "sent 100 ms later, stamped later"
        );
        assert!(three <= now_ns());

        ws.close(None).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn drain_ready_frames_coalesces_text_binary_replies_ping_and_errors_on_close() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.feed(Message::Text("alpha".into())).await.unwrap();
            ws.feed(Message::Binary(b"beta".to_vec().into()))
                .await
                .unwrap();
            ws.feed(Message::Ping(b"hi".to_vec().into())).await.unwrap();
            ws.flush().await.unwrap();
            assert_eq!(
                ws.next().await.unwrap().unwrap(),
                Message::Pong(b"hi".to_vec().into())
            );
            ws.send(Message::Close(None)).await.unwrap();
        });

        let (mut ws, clock) = connect_websocket(&format!("ws://{addr}")).await.unwrap();
        let first = ws.next().await;
        let mut seen = Vec::new();
        drain_ready_frames(&mut ws, &clock, first, "TestVenue", |text, ts| {
            seen.push((text.to_string(), ts));
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].0, "alpha");
        assert_eq!(seen[1].0, "beta");
        assert_eq!(seen[0].1, seen[1].1);

        let closed = ws.next().await;
        let err = drain_ready_frames(&mut ws, &clock, closed, "TestVenue", |_, _| Ok(()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("TestVenue"), "{err:#}");
        assert!(is_lost(&err), "a close is a lost connection");
        server.await.unwrap();
    }

    fn lost(message: &str) -> anyhow::Error {
        ConnectionLost(message.into()).into()
    }

    #[test]
    fn a_lost_connection_is_told_apart_from_other_errors() {
        let failed = |error: WsError| is_lost(&anyhow::Error::new(error).context("connect"));
        assert!(failed(WsError::Io(io::ErrorKind::ConnectionReset.into())));
        assert!(!failed(WsError::Url(UrlError::NoHostName)));
        for status in [503, 429, 408, 401, 403] {
            let response = tokio_tungstenite::tungstenite::http::Response::builder().status(status);
            let error = WsError::Http(response.body(None).unwrap());
            assert_eq!(failed(error), !matches!(status, 401 | 403), "{status}");
        }
        let subscribing = lost("closed").context("while subscribing");
        assert!(is_lost(&subscribing) && !is_lost(&anyhow::anyhow!("bad message")));
    }

    #[test]
    fn only_market_data_makes_a_connection_healthy() {
        let mut health = ConnectionHealth::new();
        health.note(Handled::MarketData);
        assert!(!health.healthy, "not before HEALTHY_AFTER");
        health.opened -= HEALTHY_AFTER;
        health.note(Handled::Control);
        assert!(!health.healthy);
        health.note(Handled::MarketData);
        assert!(health.healthy);
        assert_eq!(Handled::batch_of::<u8>(&[]), Handled::Control);
        assert_eq!(Handled::batch_of(&[1]), Handled::MarketData);
    }

    /// Every run of five losses, healthy or not, under limits 0 to 3, against a
    /// model: the reconnects since the last healthy one pick the delay, and the
    /// first past the limit gives up (unchanged under 0). Delays reach a ceiling.
    #[test]
    fn reconnects_count_only_since_the_last_healthy_connection() {
        let delays = [250, 500, 1_000, 2_000, 5_000, 10_000, 10_000, 10_000]
            .map(|ms| Duration::from_millis(ms / 25));
        for limit in 0..=3 {
            for pattern in 0..(1u32 << 5) {
                let mut reconnects = Reconnects { limit, in_a_row: 0 };
                let mut in_a_row = 0;
                for step in 0..5 {
                    let healthy = pattern & (1 << step) != 0;
                    let delay = reconnects.next_delay(lost("closed"), healthy);
                    in_a_row = if healthy { 0 } else { in_a_row };
                    let case = format!("limit {limit}, losses {pattern:05b}, step {step}");
                    if in_a_row >= limit {
                        let gave_up = format!("gave up after {limit} reconnects in a row");
                        let expected = if limit == 0 { "closed" } else { &*gave_up };
                        assert_eq!(delay.expect_err(&case).to_string(), expected, "{case}");
                        break;
                    }
                    assert_eq!(delay.unwrap(), delays[in_a_row as usize], "{case}");
                    in_a_row += 1;
                }
            }
        }
        let limit = 20;
        let mut reconnects = Reconnects { limit, in_a_row: 0 };
        let ladder = delays.map(|_| reconnects.next_delay(lost("refused"), false).unwrap());
        assert_eq!(ladder, delays);
        let error = reconnects.next_delay(anyhow::anyhow!("disk full"), true);
        assert_eq!(error.unwrap_err().to_string(), "disk full", "stops at once");
    }

    #[test]
    fn the_limit_comes_from_the_environment() {
        for (value, limit) in [(None, Some(10)), (Some(" 0 "), Some(0)), (Some("-1"), None)] {
            crate::test_env::with_env(&[(RECONNECT_LIMIT_ENV, value)], || {
                let read = Reconnects::from_env()
                    .ok()
                    .map(|reconnects| reconnects.limit);
                assert_eq!(read, limit, "{value:?}");
            });
        }
    }

    /// [`record_connections`] under `WS_RECONNECT_LIMIT=3` and `run_seconds`, each connect giving
    /// the next of `connects` (then never connecting), each connection lost at once: how it ended,
    /// before a reconnect could time out, and how many connects it began and connections it read.
    async fn drive(
        run_seconds: Option<Duration>,
        connects: Vec<anyhow::Result<()>>,
    ) -> (anyhow::Result<()>, [usize; 2]) {
        let _env = crate::test_env::env_guard(&[(RECONNECT_LIMIT_ENV, Some("3"))]);
        let (mut connects, mut counts) = (connects.into_iter(), [0; 2]);
        let steps = (
            async |counts: &mut [usize; 2]| {
                counts[0] += 1;
                match connects.next() {
                    Some(connected) => connected,
                    None => std::future::pending().await,
                }
            },
            async |counts: &mut [usize; 2], (), _: &mut (), _: Session<'_>| {
                counts[1] += 1;
                Err(lost("closed"))
            },
            |_: &mut [usize; 2]| Ok(Vec::new()),
        );
        let run = record_connections(
            ConnectionLog::new("test"),
            run_seconds,
            &mut counts,
            (),
            steps,
        );
        let ended = tokio::time::timeout(RECONNECT_TIMEOUT / 2, run).await;
        (ended.expect("ended before a reconnect timed out"), counts)
    }

    #[tokio::test]
    async fn record_connections_reconnects_until_it_gives_up_fails_or_stops() {
        let refused = || Err(WsError::Io(io::ErrorKind::ConnectionRefused.into()).into());
        // A failed reconnect counts toward the limit, as a lost connection does.
        let (result, counts) = drive(None, vec![Ok(()), refused(), Ok(()), refused()]).await;
        let error = result.unwrap_err().to_string();
        assert_eq!(
            (error.as_str(), counts),
            ("gave up after 3 reconnects in a row", [4, 2])
        );
        // A reconnect refused for the request's fault, or a failed first connect, ends it.
        let bad_url = Err(WsError::Url(UrlError::NoHostName).into());
        let (result, counts) = drive(None, vec![Ok(()), bad_url]).await;
        assert!(result.unwrap_err().is::<WsError>() && counts == [2, 1]);
        let (result, counts) = drive(None, vec![refused()]).await;
        assert!(result.unwrap_err().is::<WsError>() && counts == [1, 0]);
        // A stop ends at once a connect that never connects: the first, or a reconnect.
        for (connects, counted) in [(vec![], [1, 0]), (vec![Ok(())], [2, 1])] {
            let (result, counts) = drive(Some(Duration::from_millis(200)), connects).await;
            assert!(result.is_ok() && counts == counted, "{result:?} {counts:?}");
        }
    }

    /// One outage is one `dropped`, however many attempts ending it takes, so
    /// that counting drops counts outages.
    #[tokio::test]
    async fn an_outage_is_logged_as_one_drop() {
        let recording = crate::events::recording::Recording::start();
        let refused = || Err(WsError::Io(io::ErrorKind::ConnectionRefused.into()).into());
        // Lost, two attempts refused, restored, lost again: one over the limit.
        let _ = drive(None, vec![Ok(()), refused(), refused(), Ok(())]).await;
        let events = recording.take();
        let logged: Vec<_> = events
            .iter()
            .map(|event| {
                let attempt = event.get("attempt").map_or("", String::as_str);
                (&*event["event"], &*event["venue"], attempt)
            })
            .collect();
        assert_eq!(
            logged,
            [
                ("market_data.feed.dropped", "test", "1"),
                ("market_data.feed.reconnect_failed", "test", "2"),
                ("market_data.feed.reconnect_failed", "test", "3"),
                ("market_data.feed.restored", "test", ""),
            ]
        );
    }

    /// A rate limit frees up by the minute, so quick retries would only use it up.
    #[test]
    fn a_rate_limited_reconnect_waits_longer() {
        let mut reconnects = Reconnects {
            limit: 2,
            in_a_row: 0,
        };
        let limited = || anyhow::Error::new(RateLimited("too many messages".into()));
        assert_eq!(
            reconnects.next_delay(limited(), false).unwrap(),
            RATE_LIMIT_DELAY
        );
        let lost = ConnectionLost("closed".into()).into();
        assert!(reconnects.next_delay(lost, false).unwrap() < RATE_LIMIT_DELAY);
        let error = reconnects.next_delay(limited(), false).unwrap_err();
        assert_eq!(error.to_string(), "gave up after 2 reconnects in a row");
    }

    #[tokio::test]
    async fn skip_interval_waits_full_period_before_first_tick() {
        let period = Duration::from_millis(80);
        let mut timer = skip_interval(period);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), timer.tick())
                .await
                .is_err()
        );
        tokio::time::timeout(Duration::from_millis(250), timer.tick())
            .await
            .unwrap();
    }
}
