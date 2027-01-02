//! What the venues whose order entry runs one websocket session on a worker
//! thread (HelloTrade, Hyperliquid, Kraken, Lighter, OKX, Binance, Bybit,
//! Coinbase) share: starting the worker, the socket and its frames, how a
//! session ends, and the pieces of recovering a lost connection that do not
//! depend on the venue.
//!
//! Each venue keeps its own session loop and recovery: how it pings, batches
//! requests, settles orders, and cancels on a fatal all differ.

use crate::events::Attempt;
use crate::worker::{CommandQueue, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns};
use futures_util::{FutureExt, SinkExt, StreamExt};
use monte_execution::{ExecutionError, RejectReason};
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::{OnceLock, mpsc as std_mpsc};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{self, Message, Utf8Bytes};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

pub type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Opens the websockets of the live venues that share this module, in place
/// of [`open_websocket`]. An application can supply one to control how its
/// connections are made, such as through a proxy or with its own TLS setup.
///
/// The venue still bounds the call with its own timeout, and handles
/// subscriptions, authentication, and reconnecting itself.
pub trait WebsocketConnector: Send + Sync {
    /// Called on the venue's worker thread, inside its Tokio runtime, for each
    /// connection and reconnection. The returned socket must belong to that
    /// runtime.
    fn connect<'a>(
        &'a self,
        url: &'a str,
        config: WebSocketConfig,
    ) -> Pin<Box<dyn Future<Output = Result<Socket, tungstenite::Error>> + Send + 'a>>;
}

static CONNECTOR: OnceLock<Box<dyn WebsocketConnector>> = OnceLock::new();

/// Use `connector` for every later connection in this process. Call it once,
/// before starting a venue. Returns `false`, changing nothing, if one is
/// already set.
pub fn set_websocket_connector(connector: Box<dyn WebsocketConnector>) -> bool {
    CONNECTOR.set(connector).is_ok()
}

/// Open a websocket the default way, with Nagle's algorithm off.
pub async fn open_websocket(
    url: &str,
    config: WebSocketConfig,
) -> Result<Socket, tungstenite::Error> {
    connect_async_with_config(url, Some(config), true)
        .await
        .map(|(socket, _)| socket)
}

/// Bounds opening a websocket.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const FIRST_RETRY: Duration = Duration::from_millis(250);
const LAST_RETRY: Duration = Duration::from_secs(5);

/// Dropping the strategy's queue wakes recovery even if the queue is full
/// or the worker is blocked on I/O. Normal trading still drains the queue
/// through recv(), including any graceful shutdown cancels.
pub(crate) struct RecoveryShutdown(tokio::sync::oneshot::Receiver<()>);

pub(crate) fn recovery_channel(
    capacity: usize,
) -> (
    impl CommandQueue,
    mpsc::Receiver<WorkerCommand>,
    RecoveryShutdown,
) {
    struct Queue {
        _shutdown: tokio::sync::oneshot::Sender<()>,
        commands: mpsc::Sender<WorkerCommand>,
    }

    impl CommandQueue for Queue {
        fn try_push(&self, command: WorkerCommand) -> Result<(), crate::worker::QueueError> {
            self.commands.try_push(command)
        }
    }

    let (commands, rx) = mpsc::channel(capacity);
    let (tx, shutdown) = tokio::sync::oneshot::channel();
    (
        Queue {
            _shutdown: tx,
            commands,
        },
        rx,
        RecoveryShutdown(shutdown),
    )
}

impl RecoveryShutdown {
    /// Only race recovery. Cleanup owns its own network requests and must
    /// still run when a recovery write has an unknown outcome.
    pub(crate) async fn during(
        &mut self,
        recovery: impl Future<Output = Result<(), SessionEnd>>,
    ) -> Result<(), SessionEnd> {
        tokio::select! {
            biased;
            _ = &mut self.0 => Err(SessionEnd::Shutdown),
            result = recovery => result,
        }
    }
}

/// Start the venue's worker thread on a current-thread runtime of its own.
/// `start` runs there first and returns startup metadata `T` alongside the
/// session to run; `(venue, info)` is returned once it succeeds, or its error
/// once it fails or `startup_limit` passes.
pub(crate) fn spawn_session_with<T, F>(
    name: &'static str,
    thread_name: &str,
    commands: impl CommandQueue + 'static,
    startup_limit: Duration,
    start: impl FnOnce(&Runtime, WorkerOutput) -> Result<(T, F), String> + Send + 'static,
) -> Result<(WorkerVenue, T), ExecutionError>
where
    T: Send + 'static,
    F: Future<Output = ()>,
{
    let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
    let venue = WorkerVenue::spawn(name, thread_name, commands, move |output| {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                let _ = ready_tx.send(Err(format!("cannot start the async runtime: {error}")));
                return;
            }
        };
        match start(&runtime, output) {
            Ok((info, session)) => {
                let _ = ready_tx.send(Ok(info));
                runtime.block_on(session);
            }
            Err(error) => {
                let _ = ready_tx.send(Err(error));
            }
        }
    })?;
    match ready_rx.recv_timeout(startup_limit) {
        Ok(Ok(info)) => Ok((venue, info)),
        Ok(Err(error)) => Err(ExecutionError::new(format!("startup failed: {error}"))),
        Err(_) => Err(ExecutionError::new("startup timed out")),
    }
}

/// Start the venue's worker thread on a current-thread runtime of its own.
/// `start` runs there first and returns the session to run; the venue is
/// returned once it succeeds, or its error once it fails or `startup_limit`
/// passes.
pub(crate) fn spawn_session<F>(
    name: &'static str,
    thread_name: &str,
    commands: impl CommandQueue + 'static,
    startup_limit: Duration,
    start: impl FnOnce(&Runtime, WorkerOutput) -> Result<F, String> + Send + 'static,
) -> Result<WorkerVenue, ExecutionError>
where
    F: Future<Output = ()>,
{
    spawn_session_with(
        name,
        thread_name,
        commands,
        startup_limit,
        move |rt, out| start(rt, out).map(|session| ((), session)),
    )
    .map(|(venue, ())| venue)
}

/// Why a trading session ended.
#[derive(Debug)]
pub(crate) enum SessionEnd {
    /// The strategy dropped the venue.
    Shutdown,
    /// The connection was lost or went silent; recovery may resume trading.
    Disconnected(String),
    Fatal {
        error: ExecutionError,
        /// The socket can still carry a cancel-all.
        connected: bool,
    },
}

pub(crate) fn disconnected(message: String) -> SessionEnd {
    SessionEnd::Disconnected(message)
}

/// A fatal error once the connection is gone.
pub(crate) fn fatal(error: ExecutionError) -> SessionEnd {
    SessionEnd::Fatal {
        error,
        connected: false,
    }
}

/// Why settling a lost connection's orders stopped short.
pub(crate) enum Interrupt {
    /// The new connection was lost too.
    Lost(String),
    /// The strategy dropped the venue.
    Shutdown,
    /// The venue's account disagrees with the order state: fatal.
    Failed(ExecutionError),
}

/// How long each phase of recovery may take before the venue gives up.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RecoveryLimits {
    /// Reconnecting, retried with backoff until this runs out.
    pub reconnect: Duration,
    /// Settling the orders and confirming the position, per reconnect.
    pub settle: Duration,
    /// Between reads of the venue's orders and account.
    pub poll: Duration,
}

impl Default for RecoveryLimits {
    fn default() -> Self {
        Self {
            reconnect: Duration::from_secs(60),
            settle: Duration::from_secs(30),
            poll: Duration::from_secs(1),
        }
    }
}

/// Run `attempt` until it succeeds, backing off between failures, while a
/// retry would still start before `deadline`; then its last error.
pub(crate) async fn retry_until<T>(
    deadline: Instant,
    purpose: Attempt<'_>,
    mut attempt: impl AsyncFnMut() -> Result<T, String>,
) -> Result<T, String> {
    let mut retry = FIRST_RETRY;
    loop {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(error) if Instant::now() + retry < deadline => {
                purpose.failed(&error);
                sleep(retry).await;
                retry = (retry * 2).min(LAST_RETRY);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Like [`retry_until`], while rejecting incoming strategy commands as
/// `Reconnecting` and returning `None` immediately if the strategy drops the
/// venue (`commands` closes).
pub(crate) async fn retry_until_or_shutdown<T>(
    deadline: Instant,
    purpose: Attempt<'_>,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
    venue: &str,
    attempt: impl AsyncFnMut() -> Result<T, String>,
) -> Option<Result<T, String>> {
    tokio::select! {
        biased;
        () = async {
            while let Some(command) = commands.recv().await {
                reject_command_during_recovery(command, output, venue);
            }
        } => None,
        result = retry_until(deadline, purpose, attempt) => Some(result),
    }
}

/// Service pings until the next recovery poll or strategy command. Only
/// sessions that reconcile from history can discard incoming order reports.
pub(crate) async fn next_recovery_command(
    socket: &mut Socket,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    venue: &str,
    mut until: std::pin::Pin<&mut tokio::time::Sleep>,
) -> Result<Option<WorkerCommand>, Interrupt> {
    loop {
        tokio::select! {
            _ = &mut until => return Ok(None),
            frame = socket.next() => {
                read_frame(socket, frame, venue).await.map_err(Interrupt::Lost)?;
            }
            command = commands.recv() => return command.map(Some).ok_or(Interrupt::Shutdown),
        }
    }
}

/// Sleep for `duration` between recovery polls while rejecting incoming
/// commands and returning `Err(Interrupt::Shutdown)` if the strategy drops the
/// venue.
pub(crate) async fn wait_poll_commands(
    duration: Duration,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
    venue: &str,
) -> Result<(), Interrupt> {
    let wake = sleep(duration);
    tokio::pin!(wake);
    loop {
        tokio::select! {
            biased;
            _ = &mut wake => return Ok(()),
            command = commands.recv() => {
                let Some(command) = command else {
                    return Err(Interrupt::Shutdown);
                };
                reject_command_during_recovery(command, output, venue);
            }
        }
    }
}

/// One read of the account's position while recovery confirms it: `true`
/// once it is the `expected` position the fills add up to, `false` to read
/// again, and an error once `past_deadline` without a match. `text` writes a
/// position.
pub(crate) fn position_confirmed(
    venue: &str,
    read: Result<i128, String>,
    expected: i128,
    past_deadline: bool,
    text: impl Fn(i128) -> String,
) -> Result<bool, ExecutionError> {
    match read {
        Ok(position) if position == expected => Ok(true),
        Ok(position) if past_deadline => Err(ExecutionError::new(format!(
            "{venue} position is {}, but the fills add up to {}",
            text(position),
            text(expected)
        ))),
        Err(error) if past_deadline => Err(ExecutionError::new(format!(
            "cannot confirm the {venue} position: {error}"
        ))),
        Ok(_) => Ok(false),
        Err(error) => {
            crate::events::connection_recovery_failed(venue, "position", &error);
            Ok(false)
        }
    }
}

/// Floating-point sibling of [`position_confirmed`] for spot base balances:
/// returns `Ok(true)` once `|actual - expected| <= tolerance`, `Ok(false)` to
/// keep polling, and `Err` once `past_deadline` without a match.
pub(crate) fn balance_confirmed(
    venue: &str,
    asset: &str,
    read: Result<f64, String>,
    expected: f64,
    tolerance: f64,
    past_deadline: bool,
) -> Result<bool, ExecutionError> {
    match read {
        Ok(actual)
            if actual.is_finite()
                && expected.is_finite()
                && tolerance.is_finite()
                && (actual - expected).abs() <= tolerance =>
        {
            Ok(true)
        }
        Ok(actual) if past_deadline => Err(ExecutionError::new(format!(
            "{venue} {asset} balance is {actual}, but fills add up to {expected}"
        ))),
        Err(error) if past_deadline => Err(ExecutionError::new(format!(
            "cannot confirm {venue} {asset} balance: {error}"
        ))),
        Ok(_) => Ok(false),
        Err(error) => {
            crate::events::connection_recovery_failed(venue, "position", &error);
            Ok(false)
        }
    }
}

/// POST the JSON text `body` to `url`, labelled `what` in errors. A refusal
/// carries the venue's reason in its body, so it is kept.
pub(crate) async fn post_json(
    client: &reqwest::Client,
    url: &str,
    what: &str,
    body: String,
) -> Result<Value, String> {
    let response = client
        .post(url)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .map_err(|error| format!("{what}: {error}"))?;
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|error| format!("{what}: {error}"))?;
    if !status.is_success() {
        return Err(format!("{what} refused ({status}): {text}"));
    }
    serde_json::from_str(&text).map_err(|error| format!("{what}: {error}: {text}"))
}

/// Room tungstenite zeroes before each socket read. Its 128 KiB default is
/// zeroed in full on every read even though TLS records are at most 16 KiB.
const WEBSOCKET_READ_BUFFER_BYTES: usize = 16 * 1024;

#[cfg(target_os = "linux")]
const BUSY_POLL_USECS: libc::c_int = 50;

#[cfg(target_os = "linux")]
fn tune_tcp_socket(socket: &Socket) {
    use std::os::fd::AsRawFd;
    let fd = match socket.get_ref() {
        MaybeTlsStream::Plain(tcp) => tcp.as_raw_fd(),
        MaybeTlsStream::Rustls(tls) => tls.get_ref().0.as_raw_fd(),
        _ => return,
    };
    let usecs: libc::c_int = BUSY_POLL_USECS;
    let one: libc::c_int = 1;
    // SAFETY: setsockopt on the TCP socket owned by `socket`, with int values.
    // Failures are non-fatal and simply leave kernel defaults in place.
    unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            (&usecs as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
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
fn tune_tcp_socket(_socket: &Socket) {}

pub(crate) async fn connect(url: &str) -> Result<Socket, String> {
    connect_with(CONNECTOR.get().map(Box::as_ref), url).await
}

async fn connect_with(
    connector: Option<&dyn WebsocketConnector>,
    url: &str,
) -> Result<Socket, String> {
    let config = WebSocketConfig::default().read_buffer_size(WEBSOCKET_READ_BUFFER_BYTES);
    let socket = within(CONNECT_TIMEOUT, url, async {
        match connector {
            Some(connector) => connector.connect(url, config).await,
            None => open_websocket(url, config).await,
        }
        .map_err(|error| {
            // A refused upgrade says why in its body, e.g. that trading is
            // not available from this host's region.
            let body = match &error {
                tungstenite::Error::Http(response) => response
                    .body()
                    .as_deref()
                    .map(|body| format!(": {}", String::from_utf8_lossy(body))),
                _ => None,
            };
            format!(
                "cannot connect to {url}: {error}{}",
                body.unwrap_or_default()
            )
        })
    })
    .await?;
    tune_tcp_socket(&socket);
    Ok(socket)
}

/// What one frame `socket` delivered means: its text, nothing (a ping, now
/// answered, or a frame of no interest), or the end of the connection, as
/// why it ended.
pub(crate) async fn read_frame(
    socket: &mut Socket,
    frame: Option<Result<Message, tungstenite::Error>>,
    venue: &str,
) -> Result<Option<Utf8Bytes>, String> {
    match frame {
        Some(Ok(Message::Text(text))) => Ok(Some(text)),
        Some(Ok(Message::Ping(payload))) => socket
            .send(Message::Pong(payload))
            .await
            .map(|()| None)
            .map_err(|error| format!("{venue} pong failed: {error}")),
        Some(Ok(Message::Close(frame))) => Err(format!("{venue} closed the connection: {frame:?}")),
        Some(Ok(_)) => Ok(None),
        Some(Err(error)) => Err(format!("{venue} connection failed: {error}")),
        None => Err(format!("{venue} connection ended")),
    }
}

/// Drain already available recovery evidence before accepting a REST result
/// or resuming. A ping must not hide an account update queued behind it.
pub(crate) async fn next_ready_text(
    socket: &mut Socket,
    venue: &str,
    deadline: Instant,
) -> Result<Option<Utf8Bytes>, Interrupt> {
    while let Some(frame) = socket.next().now_or_never() {
        if Instant::now() >= deadline {
            return Err(Interrupt::Failed(ExecutionError::new(format!(
                "{venue} recovery deadline exceeded"
            ))));
        }
        if let Some(text) = tokio::time::timeout_at(deadline, read_frame(socket, frame, venue))
            .await
            .map_err(|_| Interrupt::Lost(format!("{venue} recovery socket stalled")))?
            .map_err(Interrupt::Lost)?
        {
            return Ok(Some(text));
        }
    }
    Ok(None)
}

/// The next text frame, as JSON.
pub(crate) async fn next_json(socket: &mut Socket, venue: &str) -> Result<Value, String> {
    loop {
        let frame = socket.next().await;
        if let Some(text) = read_frame(socket, frame, venue).await? {
            return serde_json::from_str(&text)
                .map_err(|error| format!("{venue} sent invalid JSON ({error}): {text}"));
        }
    }
}

pub(crate) async fn send_text(
    socket: &mut Socket,
    text: impl Into<Utf8Bytes>,
) -> Result<(), String> {
    socket
        .send(Message::Text(text.into()))
        .await
        .map_err(|error| error.to_string())
}

pub(crate) async fn send_json(socket: &mut Socket, message: &Value) -> Result<(), String> {
    send_text(socket, message.to_string()).await
}

/// `future`, or a timeout error naming `what` once `limit` passes.
pub(crate) async fn within<T>(
    limit: Duration,
    what: &str,
    future: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    timeout(limit, future)
        .await
        .map_err(|_| format!("timed out waiting for {what}"))?
}

/// Reject one command that arrived while the venue is recovering its
/// connection, and time it with default timing.
pub(crate) fn reject_command_during_recovery(
    command: WorkerCommand,
    output: &WorkerOutput,
    venue: &str,
) {
    let now = now_timestamp_ns();
    let reason = RejectReason::Reconnecting(format!("{venue} is recovering its connection"));
    output.emit_all(command.rejected(now, reason));
    output.answered_locally(&command);
}

/// Drain every command currently queued on `commands`, rejecting each with
/// `Reconnecting` and default timing. Returns `true` if the channel closed
/// (the strategy dropped the venue).
pub(crate) fn drain_commands_during_recovery(
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
    venue: &str,
) -> bool {
    loop {
        match commands.try_recv() {
            Ok(command) => reject_command_during_recovery(command, output, venue),
            Err(mpsc::error::TryRecvError::Empty) => return false,
            Err(mpsc::error::TryRecvError::Disconnected) => return true,
        }
    }
}

/// Time every remaining command queued before or after a fatal error so no
/// deferred action record is ever stranded untimed.
pub(crate) async fn drain_commands_after_fatal(
    commands: &mut mpsc::Receiver<WorkerCommand>,
    output: &WorkerOutput,
) {
    while let Some(command) = commands.recv().await {
        output.answered_locally(&command);
    }
}

/// Keep the mock response blocked until the worker joins. A timeout also
/// releases the caller's hold during unwinding, avoiding a stuck test.
#[cfg(test)]
pub(crate) fn drop_during_recovery(venue: WorkerVenue) {
    let (done, stopped) = std_mpsc::channel();
    let worker = std::thread::spawn(move || {
        drop(venue);
        let _ = done.send(());
    });
    stopped
        .recv_timeout(Duration::from_secs(2))
        .expect("shutdown waited for recovery I/O");
    worker.join().unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::WorkerVenue;
    use monte_execution::{CancelOrderRequest, ExecutionVenue, OrderEvent};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn balance_confirmed_checks_tolerance_deadline_and_finiteness() {
        assert!(balance_confirmed("V", "BTC", Ok(1.0001), 1.0, 0.001, false).unwrap());
        assert!(!balance_confirmed("V", "BTC", Ok(1.5), 1.0, 0.001, false).unwrap());
        assert!(balance_confirmed("V", "BTC", Ok(1.5), 1.0, 0.001, true).is_err());
        assert!(!balance_confirmed("V", "BTC", Err("boom".into()), 1.0, 0.001, false).unwrap());
        assert!(balance_confirmed("V", "BTC", Err("boom".into()), 1.0, 0.001, true).is_err());
        // Non-finite tolerance / expected / actual must never falsely confirm.
        assert!(
            !balance_confirmed("V", "BTC", Ok(1.0), f64::INFINITY, f64::INFINITY, false).unwrap()
        );
        assert!(balance_confirmed("V", "BTC", Ok(f64::NAN), 1.0, 0.001, true).is_err());
    }

    /// Accepts websockets and counts them.
    async fn websocket_server() -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/", listener.local_addr().unwrap());
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = accepted.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
                    while let Some(Ok(_)) = socket.next().await {}
                });
            }
        });
        (url, accepted)
    }

    #[tokio::test]
    async fn a_supplied_connector_opens_the_websocket() {
        struct Redirect {
            to: String,
            asked: std::sync::Mutex<Vec<String>>,
        }
        impl WebsocketConnector for Redirect {
            fn connect<'a>(
                &'a self,
                url: &'a str,
                config: WebSocketConfig,
            ) -> Pin<Box<dyn Future<Output = Result<Socket, tungstenite::Error>> + Send + 'a>>
            {
                self.asked.lock().unwrap().push(url.to_owned());
                Box::pin(open_websocket(&self.to, config))
            }
        }
        let (direct, direct_count) = websocket_server().await;
        let (proxy, proxy_count) = websocket_server().await;
        let connector = Redirect {
            to: proxy,
            asked: Default::default(),
        };
        connect_with(Some(&connector), &direct).await.unwrap();
        assert_eq!(connector.asked.lock().unwrap()[0], direct);
        assert_eq!(proxy_count.load(Ordering::SeqCst), 1);
        assert_eq!(direct_count.load(Ordering::SeqCst), 0);

        connect_with(None, &direct).await.unwrap();
        assert_eq!(direct_count.load(Ordering::SeqCst), 1);
        assert_eq!(connector.asked.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_connector_error_names_the_url() {
        struct Refuse;
        impl WebsocketConnector for Refuse {
            fn connect<'a>(
                &'a self,
                _: &'a str,
                _: WebSocketConfig,
            ) -> Pin<Box<dyn Future<Output = Result<Socket, tungstenite::Error>> + Send + 'a>>
            {
                Box::pin(async { Err(tungstenite::Error::ConnectionClosed) })
            }
        }
        let error = connect_with(Some(&Refuse), "ws://venue.test/")
            .await
            .unwrap_err();
        assert!(
            error.starts_with("cannot connect to ws://venue.test/: "),
            "{error}"
        );
    }

    #[tokio::test]
    async fn shutdown_preempts_ready_recovery_with_a_full_queue() {
        let (queue, mut commands, mut shutdown) = recovery_channel(1);
        assert!(queue.try_push(WorkerCommand::CancelAll(vec![])).is_ok());
        assert!(matches!(
            queue.try_push(WorkerCommand::CancelAll(vec![])),
            Err(crate::worker::QueueError::Full)
        ));
        drop(queue);
        let result = shutdown
            .during(async { panic!("resumed after shutdown") })
            .await;
        assert!(matches!(result, Err(SessionEnd::Shutdown)));
        assert!(commands.try_recv().is_ok());
    }

    #[test]
    fn retry_until_or_shutdown_exits_immediately_when_closed() {
        let (tx, mut rx) = mpsc::channel::<WorkerCommand>(4);
        let (dummy_tx, _dummy_rx) = mpsc::channel::<WorkerCommand>(4);
        drop(tx);
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_worker = Arc::clone(&attempts);
        let venue = WorkerVenue::spawn("test", "test-w", dummy_tx, move |output| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let outcome = rt.block_on(retry_until_or_shutdown(
                Instant::now() + Duration::from_secs(10),
                Attempt::Reconnect("Test"),
                &mut rx,
                &output,
                "Test",
                || {
                    let attempts_worker = Arc::clone(&attempts_worker);
                    async move {
                        attempts_worker.fetch_add(1, Ordering::SeqCst);
                        Err::<(), String>("fail".into())
                    }
                },
            ));
            assert!(outcome.is_none());
        })
        .unwrap();
        drop(venue);
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn wait_poll_commands_rejects_commands_and_exits_on_shutdown() {
        let (tx, mut rx) = mpsc::channel::<WorkerCommand>(4);
        let mut venue = WorkerVenue::spawn("test", "test-w2", tx, move |output| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let res = rt.block_on(wait_poll_commands(
                Duration::from_secs(10),
                &mut rx,
                &output,
                "Test",
            ));
            assert!(matches!(res, Err(Interrupt::Shutdown)));
        })
        .unwrap();
        venue
            .cancel(CancelOrderRequest {
                timestamp: 1,
                internal_order_id: "o1".into(),
                venue_order_id: None,
                actor_id: "actor".into(),
                instrument: "TEST.BTCUSD".into(),
                side: monte_core::Side::Buy,
            })
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut rejected = false;
        while !rejected {
            for timed in venue.poll_with_timing() {
                if matches!(timed.event, OrderEvent::CancelRejected { .. }) {
                    rejected = true;
                }
            }
            if !rejected {
                assert!(std::time::Instant::now() < deadline, "no rejection");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        drop(venue);
    }
}
