//! Output envelope schema and non-blocking sinks for `monte_signal_runner`.

use monte_config::{DEFAULT_SIGNAL_NATS_PREFIX, SignalSinkConfig};
use monte_core::SignalId;
use monte_market_data::live_consume::{NatsClient, PermissionDenials};
use monte_signals::SignalValue;
use serde::{Serialize, Serializer};
use std::collections::BTreeMap;
use std::io::{self, BufWriter, ErrorKind, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
#[cfg(unix)]
use std::os::unix::io::{AsRawFd, RawFd};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::SignalRunnerError;

/// Current wire schema version emitted by `monte_signal_runner`.
pub const SIGNAL_ENVELOPE_SCHEMA_VERSION: u32 = 1;

const SINK_QUEUE_CAPACITY: usize = 16_384;
const STREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const STREAM_CONNECT_TIMEOUT: Duration = STREAM_WRITE_TIMEOUT;
const FLUSH_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(not(test))]
const RECONNECT_INITIAL_DELAY: Duration = Duration::from_millis(250);
#[cfg(test)]
const RECONNECT_INITIAL_DELAY: Duration = Duration::from_millis(20);
#[cfg(not(test))]
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(5);
#[cfg(test)]
const RECONNECT_MAX_DELAY: Duration = Duration::from_millis(100);
#[cfg(not(test))]
const NATS_ANSWER_INTERVAL: Duration = Duration::from_secs(1);
#[cfg(test)]
const NATS_ANSWER_INTERVAL: Duration = Duration::from_millis(50);
#[cfg(not(test))]
const STREAM_LIVENESS_INTERVAL: Duration = Duration::from_millis(250);
#[cfg(test)]
const STREAM_LIVENESS_INTERVAL: Duration = Duration::from_millis(50);

type OutputKey = (String, String);

/// Serialized signal value inside [`SignalEnvelope`].
#[derive(Clone, Debug, PartialEq)]
pub enum SignalOutputValue {
    Number(f64),
    Integer(i128),
    Text(String),
}

impl SignalOutputValue {
    /// Convert from `SignalValue`, rejecting non-finite floating-point values.
    pub fn from_signal_value(value: &SignalValue) -> Option<Self> {
        match value {
            SignalValue::Number(v) if v.is_finite() => Some(Self::Number(*v)),
            SignalValue::Number(_) => None,
            SignalValue::Integer(v) => Some(Self::Integer(*v)),
            SignalValue::Text(v) => Some(Self::Text(v.clone())),
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(v) => Some(*v),
            Self::Integer(v) => Some(*v as f64),
            Self::Text(_) => None,
        }
    }
}

impl Serialize for SignalOutputValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Number(v) => serializer.serialize_f64(*v),
            Self::Integer(v) => serializer.serialize_i128(*v),
            Self::Text(v) => serializer.serialize_str(v),
        }
    }
}

/// JSON output envelope emitted for each named signal output.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SignalEnvelope {
    pub schema_version: u32,
    pub session_id: String,
    pub sequence: u64,
    pub group: String,
    pub name: String,
    pub signal_id: SignalId,
    pub value: Option<SignalOutputValue>,
    pub valid: bool,
    pub event_ts_ns: u64,
    pub received_ts_ns: u64,
    pub published_ts_ns: u64,
}

/// Destination receiving [`SignalEnvelope`] values from [`super::SignalRunner`].
pub trait SignalSink {
    /// Deliver or enqueue `envelope`. Returns `true` if accepted/enqueued, or
    /// `false` if dropped synchronously so the caller does not advance its
    /// last-published state.
    fn emit(&mut self, envelope: &SignalEnvelope) -> bool;

    fn flush(&mut self) {}

    fn dropped_count(&self) -> u64 {
        0
    }
}

/// Concrete runtime sink opened from [`SignalSinkConfig`].
pub enum RuntimeSignalSink {
    Nats(NatsSignalSink),
    Stream(LineStreamSignalSink),
    Stdout(StdoutSignalSink),
}

impl RuntimeSignalSink {
    pub(super) fn open(
        sink: &SignalSinkConfig,
        nats_addr: &str,
    ) -> Result<Self, SignalRunnerError> {
        match sink {
            SignalSinkConfig::Nats { subject_prefix } => {
                let prefix = subject_prefix
                    .as_deref()
                    .unwrap_or(DEFAULT_SIGNAL_NATS_PREFIX)
                    .to_owned();
                Ok(Self::Nats(NatsSignalSink::connect(
                    nats_addr.to_owned(),
                    prefix,
                )))
            }
            SignalSinkConfig::Tcp { addr } => Ok(Self::Stream(LineStreamSignalSink::connect(
                StreamEndpoint::Tcp(addr.clone()),
            ))),
            SignalSinkConfig::Unix { path } => {
                #[cfg(unix)]
                {
                    Ok(Self::Stream(LineStreamSignalSink::connect(
                        StreamEndpoint::Unix(PathBuf::from(path)),
                    )))
                }
                #[cfg(not(unix))]
                {
                    let _ = path;
                    Err(SignalRunnerError::Usage(
                        "unix domain socket sink is only supported on Unix platforms".to_owned(),
                    ))
                }
            }
            SignalSinkConfig::Stdout => Ok(Self::Stdout(StdoutSignalSink::new())),
        }
    }
}

impl SignalSink for RuntimeSignalSink {
    fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
        match self {
            Self::Nats(sink) => sink.emit(envelope),
            Self::Stream(sink) => sink.emit(envelope),
            Self::Stdout(sink) => sink.emit(envelope),
        }
    }

    fn flush(&mut self) {
        match self {
            Self::Nats(sink) => sink.flush(),
            Self::Stream(sink) => sink.flush(),
            Self::Stdout(sink) => sink.flush(),
        }
    }

    fn dropped_count(&self) -> u64 {
        match self {
            Self::Nats(sink) => sink.dropped_count(),
            Self::Stream(sink) => sink.dropped_count(),
            Self::Stdout(sink) => sink.dropped_count(),
        }
    }
}

struct LatestNatsPayload {
    sequence: u64,
    subject: String,
    payload: Vec<u8>,
}

enum NatsCommand {
    Publish {
        key: OutputKey,
        sequence: u64,
        subject: String,
        payload: Vec<u8>,
    },
    Flush(SyncSender<()>),
}

pub(super) fn flush_sync_sender<T>(
    sender: &SyncSender<T>,
    make_cmd: impl Fn(SyncSender<()>) -> T,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    let (ack_tx, ack_rx) = mpsc::sync_channel(1);
    let mut cmd = make_cmd(ack_tx);
    loop {
        match sender.try_send(cmd) {
            Ok(()) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if !remaining.is_zero() {
                    let _ = ack_rx.recv_timeout(remaining);
                }
                return;
            }
            Err(TrySendError::Full(returned)) => {
                cmd = returned;
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return;
                }
                thread::sleep(remaining.min(Duration::from_millis(5)));
            }
            Err(TrySendError::Disconnected(_)) => return,
        }
    }
}

/// Best-effort Core NATS signal publisher running on a dedicated background
/// thread so slow or disconnected consumers never stall the market-data loop.
pub struct NatsSignalSink {
    subject_prefix: String,
    sender: Option<SyncSender<NatsCommand>>,
    needs_flush: bool,
    dropped: Arc<AtomicU64>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl NatsSignalSink {
    pub fn connect(nats_addr: String, subject_prefix: String) -> Self {
        let initial_client = match NatsClient::connect_with_timeouts(
            &nats_addr,
            "monte-signal-runner-pub",
            &[],
            STREAM_CONNECT_TIMEOUT,
            STREAM_WRITE_TIMEOUT,
        ) {
            Ok(client) => Some(client),
            Err(error) => {
                eprintln!(
                    "signal runner NATS sink initial connect failed (will retry in background): \
                     {error:#}"
                );
                None
            }
        };
        let (sender, receiver) = mpsc::sync_channel(SINK_QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker_dropped = Arc::clone(&dropped);
        let worker_shutdown = Arc::clone(&shutdown);
        let worker = thread::Builder::new()
            .name("signal-runner-nats-sink".to_owned())
            .spawn(move || {
                nats_sink_loop(
                    nats_addr,
                    initial_client,
                    receiver,
                    worker_dropped,
                    worker_shutdown,
                );
            })
            .expect("signal runner NATS sink thread must spawn");
        Self {
            subject_prefix,
            sender: Some(sender),
            needs_flush: false,
            dropped,
            shutdown,
            worker: Some(worker),
        }
    }
}

impl SignalSink for NatsSignalSink {
    fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
        let Some(sender) = self.sender.as_ref() else {
            return false;
        };
        let subject = format!(
            "{}.{}.{}",
            self.subject_prefix, envelope.group, envelope.name
        );
        if subject.is_empty()
            || subject
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_ascii_control())
            || subject.contains('*')
            || subject.contains('>')
            || subject.split('.').any(str::is_empty)
        {
            eprintln!("signal runner NATS sink rejected invalid publish subject {subject:?}");
            record_drop(&self.dropped, "NATS sink");
            return false;
        }
        let payload = match serde_json::to_vec(envelope) {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!(
                    "signal runner failed to serialize envelope for {}: {error}",
                    envelope.name
                );
                record_drop(&self.dropped, "NATS sink");
                return false;
            }
        };
        let key = (envelope.group.clone(), envelope.name.clone());
        match sender.try_send(NatsCommand::Publish {
            key,
            sequence: envelope.sequence,
            subject,
            payload,
        }) {
            Ok(()) => {
                self.needs_flush = true;
                true
            }
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                record_drop(&self.dropped, "NATS sink");
                false
            }
        }
    }

    fn flush(&mut self) {
        self.needs_flush = false;
        let Some(sender) = self.sender.as_ref() else {
            return;
        };
        flush_sync_sender(sender, NatsCommand::Flush, FLUSH_WAIT_TIMEOUT);
    }

    fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

impl Drop for NatsSignalSink {
    fn drop(&mut self) {
        if self.needs_flush {
            self.flush();
        }
        self.shutdown.store(true, Ordering::Release);
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn try_reconnect_and_resync_nats(
    nats_addr: &str,
    client: &mut Option<NatsClient>,
    latest_by_output: &BTreeMap<OutputKey, LatestNatsPayload>,
    needs_resync: &mut bool,
    reconnect_delay: &mut Duration,
    next_reconnect: &mut Instant,
) -> bool {
    match NatsClient::connect_with_timeouts(
        nats_addr,
        "monte-signal-runner-pub",
        &[],
        STREAM_CONNECT_TIMEOUT,
        STREAM_WRITE_TIMEOUT,
    ) {
        Ok(mut connected) => {
            if *needs_resync {
                let mut entries: Vec<&LatestNatsPayload> = latest_by_output.values().collect();
                entries.sort_by_key(|entry| entry.sequence);
                for entry in entries {
                    if let Err(error) = connected.publish(&entry.subject, &entry.payload) {
                        eprintln!("signal runner NATS sink resync publish failed: {error:#}");
                        *next_reconnect = Instant::now() + *reconnect_delay;
                        *reconnect_delay = (*reconnect_delay * 2).min(RECONNECT_MAX_DELAY);
                        return false;
                    }
                }
                *needs_resync = false;
            }
            *client = Some(connected);
            *reconnect_delay = RECONNECT_INITIAL_DELAY;
            true
        }
        Err(error) => {
            eprintln!("signal runner NATS sink reconnect failed: {error:#}");
            *next_reconnect = Instant::now() + *reconnect_delay;
            *reconnect_delay = (*reconnect_delay * 2).min(RECONNECT_MAX_DELAY);
            false
        }
    }
}

fn nats_sink_loop(
    nats_addr: String,
    mut client: Option<NatsClient>,
    rx: Receiver<NatsCommand>,
    dropped: Arc<AtomicU64>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
) {
    let mut latest_by_output: BTreeMap<OutputKey, LatestNatsPayload> = BTreeMap::new();
    let mut needs_resync = client.is_none();
    let mut answered_at = Instant::now();
    let mut denials = PermissionDenials::default();
    let mut reconnect_delay = RECONNECT_INITIAL_DELAY;
    let mut next_reconnect = Instant::now();

    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        if answered_at.elapsed() >= NATS_ANSWER_INTERVAL {
            answered_at = Instant::now();
            if let Some(nats) = client.as_mut()
                && let Err(error) =
                    nats.answer_server_skipping_denials(&mut denials, "signal runner NATS sink")
            {
                eprintln!("signal runner NATS sink connection lost: {error:#}");
                client = None;
                needs_resync = true;
                next_reconnect = Instant::now();
            }
        }

        if client.is_none()
            && needs_resync
            && !latest_by_output.is_empty()
            && Instant::now() >= next_reconnect
            && try_reconnect_and_resync_nats(
                &nats_addr,
                &mut client,
                &latest_by_output,
                &mut needs_resync,
                &mut reconnect_delay,
                &mut next_reconnect,
            )
        {
            answered_at = Instant::now();
        }

        let wait = if client.is_none() && needs_resync && !latest_by_output.is_empty() {
            next_reconnect
                .saturating_duration_since(Instant::now())
                .min(NATS_ANSWER_INTERVAL)
        } else {
            NATS_ANSWER_INTERVAL
        };
        let command = match rx.recv_timeout(wait) {
            Ok(command) => command,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };

        match command {
            NatsCommand::Flush(ack) => {
                if client.is_none()
                    && needs_resync
                    && !latest_by_output.is_empty()
                    && Instant::now() >= next_reconnect
                    && try_reconnect_and_resync_nats(
                        &nats_addr,
                        &mut client,
                        &latest_by_output,
                        &mut needs_resync,
                        &mut reconnect_delay,
                        &mut next_reconnect,
                    )
                {
                    answered_at = Instant::now();
                }
                let _ = ack.try_send(());
            }
            NatsCommand::Publish {
                key,
                sequence,
                subject,
                payload,
            } => {
                latest_by_output.insert(
                    key,
                    LatestNatsPayload {
                        sequence,
                        subject: subject.clone(),
                        payload: payload.clone(),
                    },
                );
                if client.is_none() {
                    needs_resync = true;
                    if Instant::now() >= next_reconnect
                        && try_reconnect_and_resync_nats(
                            &nats_addr,
                            &mut client,
                            &latest_by_output,
                            &mut needs_resync,
                            &mut reconnect_delay,
                            &mut next_reconnect,
                        )
                    {
                        answered_at = Instant::now();
                    } else {
                        record_drop(&dropped, "NATS sink");
                    }
                    continue;
                }
                let Some(nats) = client.as_mut() else {
                    record_drop(&dropped, "NATS sink");
                    continue;
                };
                if let Err(error) = nats.publish(&subject, &payload) {
                    eprintln!("signal runner NATS sink publish failed: {error:#}");
                    client = None;
                    needs_resync = true;
                    next_reconnect = Instant::now() + reconnect_delay;
                    reconnect_delay = (reconnect_delay * 2).min(RECONNECT_MAX_DELAY);
                    record_drop(&dropped, "NATS sink");
                }
            }
        }
    }
}

enum StreamConn {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl StreamConn {
    fn write_and_flush(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.write_all(bytes).and_then(|()| stream.flush()),
            #[cfg(unix)]
            Self::Unix(stream) => stream.write_all(bytes).and_then(|()| stream.flush()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.flush(),
            #[cfg(unix)]
            Self::Unix(stream) => stream.flush(),
        }
    }

    fn peer_closed(&self) -> bool {
        #[cfg(unix)]
        {
            let fd = match self {
                Self::Tcp(stream) => stream.as_raw_fd(),
                Self::Unix(stream) => stream.as_raw_fd(),
            };
            socket_peer_closed(fd)
        }
        #[cfg(not(unix))]
        {
            let _ = self;
            false
        }
    }
}

#[cfg(unix)]
fn socket_peer_closed(fd: RawFd) -> bool {
    let mut buf = [0_u8; 64];
    // SAFETY: `fd` is a live socket descriptor owned by `StreamConn` and `buf`
    // is a valid writable byte buffer of length `buf.len()`.
    let n = unsafe { libc::recv(fd, buf.as_mut_ptr().cast(), buf.len(), libc::MSG_DONTWAIT) };
    if n == 0 {
        return true;
    }
    if n < 0 {
        let err = io::Error::last_os_error();
        return !matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted);
    }
    false
}

pub(super) fn connect_tcp_with_timeout(addr: &str, timeout: Duration) -> io::Result<TcpStream> {
    let deadline = Instant::now() + timeout;
    let addrs: Vec<SocketAddr> = addr.to_socket_addrs()?.collect();
    if addrs.is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("could not resolve any socket addresses for {addr}"),
        ));
    }
    let mut last_error = None;
    for socket_addr in addrs {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(last_error.unwrap_or_else(|| {
                io::Error::new(
                    ErrorKind::TimedOut,
                    format!("TCP connect to {addr} timed out after {timeout:?}"),
                )
            }));
        }
        match TcpStream::connect_timeout(&socket_addr, remaining) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        io::Error::new(
            ErrorKind::TimedOut,
            format!("TCP connect to {addr} timed out after {timeout:?}"),
        )
    }))
}

#[derive(Clone, Debug)]
enum StreamEndpoint {
    Tcp(String),
    #[cfg(unix)]
    Unix(PathBuf),
}

impl StreamEndpoint {
    fn label(&self) -> String {
        match self {
            Self::Tcp(addr) => format!("TCP sink {addr}"),
            #[cfg(unix)]
            Self::Unix(path) => format!("Unix sink {}", path.display()),
        }
    }

    fn connect(&self) -> io::Result<StreamConn> {
        match self {
            Self::Tcp(addr) => {
                let stream = connect_tcp_with_timeout(addr, STREAM_CONNECT_TIMEOUT)?;
                let _ = stream.set_nodelay(true);
                let _ = stream.set_write_timeout(Some(STREAM_WRITE_TIMEOUT));
                Ok(StreamConn::Tcp(stream))
            }
            #[cfg(unix)]
            Self::Unix(path) => {
                // A full accept queue can block connect indefinitely. Let
                // the worker's reconnect loop retry a busy listener.
                let socket = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
                socket.set_nonblocking(true)?;
                socket.connect(&socket2::SockAddr::unix(path)?)?;
                socket.set_nonblocking(false)?;
                let stream = UnixStream::from(socket);
                stream.set_write_timeout(Some(STREAM_WRITE_TIMEOUT))?;
                Ok(StreamConn::Unix(stream))
            }
        }
    }
}

struct LatestStreamLine {
    sequence: u64,
    line: Vec<u8>,
}

enum StreamCommand {
    Line {
        key: OutputKey,
        sequence: u64,
        line: Vec<u8>,
    },
    Flush(SyncSender<()>),
}

/// Non-blocking newline-delimited JSON sink for TCP and Unix domain sockets.
/// Reconnects automatically on peer disconnects without blocking or panicking
/// the market-data loop, replaying the latest envelope per output in ascending
/// sequence order after reconnect.
pub struct LineStreamSignalSink {
    label: String,
    sender: Option<SyncSender<StreamCommand>>,
    needs_flush: bool,
    dropped: Arc<AtomicU64>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl LineStreamSignalSink {
    fn connect(endpoint: StreamEndpoint) -> Self {
        let label = endpoint.label();
        let initial_writer = match endpoint.connect() {
            Ok(writer) => Some(writer),
            Err(error) => {
                eprintln!(
                    "signal runner {label} initial connect failed (will retry in background): \
                     {error}"
                );
                None
            }
        };
        let (sender, receiver) = mpsc::sync_channel(SINK_QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker_dropped = Arc::clone(&dropped);
        let worker_shutdown = Arc::clone(&shutdown);
        let worker = thread::Builder::new()
            .name("signal-runner-stream-sink".to_owned())
            .spawn(move || {
                stream_sink_loop(
                    endpoint,
                    initial_writer,
                    receiver,
                    worker_dropped,
                    worker_shutdown,
                );
            })
            .expect("signal runner stream sink thread must spawn");
        Self {
            label,
            sender: Some(sender),
            needs_flush: false,
            dropped,
            shutdown,
            worker: Some(worker),
        }
    }
}

impl SignalSink for LineStreamSignalSink {
    fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
        let Some(sender) = self.sender.as_ref() else {
            return false;
        };
        let mut line = match serde_json::to_vec(envelope) {
            Ok(bytes) => bytes,
            Err(error) => {
                eprintln!(
                    "signal runner failed to serialize envelope for {}: {error}",
                    envelope.name
                );
                record_drop(&self.dropped, &self.label);
                return false;
            }
        };
        line.push(b'\n');
        let key = (envelope.group.clone(), envelope.name.clone());
        match sender.try_send(StreamCommand::Line {
            key,
            sequence: envelope.sequence,
            line,
        }) {
            Ok(()) => {
                self.needs_flush = true;
                true
            }
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                record_drop(&self.dropped, &self.label);
                false
            }
        }
    }

    fn flush(&mut self) {
        self.needs_flush = false;
        let Some(sender) = self.sender.as_ref() else {
            return;
        };
        flush_sync_sender(sender, StreamCommand::Flush, FLUSH_WAIT_TIMEOUT);
    }

    fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

impl Drop for LineStreamSignalSink {
    fn drop(&mut self) {
        if self.needs_flush {
            self.flush();
        }
        self.shutdown.store(true, Ordering::Release);
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn try_reconnect_and_resync_stream(
    endpoint: &StreamEndpoint,
    label: &str,
    writer: &mut Option<StreamConn>,
    latest_by_output: &BTreeMap<OutputKey, LatestStreamLine>,
    needs_resync: &mut bool,
    reconnect_delay: &mut Duration,
    next_reconnect: &mut Instant,
) -> bool {
    match endpoint.connect() {
        Ok(mut connected) => {
            if *needs_resync {
                let mut entries: Vec<&LatestStreamLine> = latest_by_output.values().collect();
                entries.sort_by_key(|entry| entry.sequence);
                for entry in entries {
                    if let Err(error) = connected.write_and_flush(&entry.line) {
                        eprintln!("signal runner {label} resync write failed: {error}");
                        *next_reconnect = Instant::now() + *reconnect_delay;
                        *reconnect_delay = (*reconnect_delay * 2).min(RECONNECT_MAX_DELAY);
                        return false;
                    }
                }
                *needs_resync = false;
            }
            *writer = Some(connected);
            *reconnect_delay = RECONNECT_INITIAL_DELAY;
            true
        }
        Err(error) => {
            eprintln!("signal runner {label} reconnect failed: {error}");
            *next_reconnect = Instant::now() + *reconnect_delay;
            *reconnect_delay = (*reconnect_delay * 2).min(RECONNECT_MAX_DELAY);
            false
        }
    }
}

fn stream_sink_loop(
    endpoint: StreamEndpoint,
    mut writer: Option<StreamConn>,
    rx: Receiver<StreamCommand>,
    dropped: Arc<AtomicU64>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
) {
    let label = endpoint.label();
    let mut latest_by_output: BTreeMap<OutputKey, LatestStreamLine> = BTreeMap::new();
    let mut needs_resync = writer.is_none();
    let mut reconnect_delay = RECONNECT_INITIAL_DELAY;
    let mut next_reconnect = Instant::now();

    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        if writer.as_ref().is_some_and(StreamConn::peer_closed) {
            eprintln!("signal runner {label} peer disconnected");
            writer = None;
            needs_resync = true;
            next_reconnect = Instant::now();
        }

        if writer.is_none()
            && needs_resync
            && !latest_by_output.is_empty()
            && Instant::now() >= next_reconnect
        {
            let _ = try_reconnect_and_resync_stream(
                &endpoint,
                &label,
                &mut writer,
                &latest_by_output,
                &mut needs_resync,
                &mut reconnect_delay,
                &mut next_reconnect,
            );
        }

        let wait = if writer.is_none() && needs_resync && !latest_by_output.is_empty() {
            next_reconnect.saturating_duration_since(Instant::now())
        } else {
            STREAM_LIVENESS_INTERVAL
        };
        let command = match rx.recv_timeout(wait) {
            Ok(command) => command,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };

        match command {
            StreamCommand::Flush(ack) => {
                if writer.as_ref().is_some_and(StreamConn::peer_closed) {
                    writer = None;
                    needs_resync = true;
                    next_reconnect = Instant::now();
                }
                if writer.is_none()
                    && needs_resync
                    && !latest_by_output.is_empty()
                    && Instant::now() >= next_reconnect
                {
                    let _ = try_reconnect_and_resync_stream(
                        &endpoint,
                        &label,
                        &mut writer,
                        &latest_by_output,
                        &mut needs_resync,
                        &mut reconnect_delay,
                        &mut next_reconnect,
                    );
                }
                if let Some(stream) = writer.as_mut()
                    && let Err(error) = stream.flush()
                {
                    eprintln!("signal runner {label} flush failed: {error}");
                    writer = None;
                    needs_resync = true;
                    next_reconnect = Instant::now() + reconnect_delay;
                    reconnect_delay = (reconnect_delay * 2).min(RECONNECT_MAX_DELAY);
                }
                let _ = ack.try_send(());
            }
            StreamCommand::Line {
                key,
                sequence,
                line,
            } => {
                latest_by_output.insert(
                    key,
                    LatestStreamLine {
                        sequence,
                        line: line.clone(),
                    },
                );
                if writer.as_ref().is_some_and(StreamConn::peer_closed) {
                    eprintln!("signal runner {label} peer disconnected");
                    writer = None;
                    needs_resync = true;
                    next_reconnect = Instant::now();
                }
                if writer.is_none() {
                    needs_resync = true;
                    if Instant::now() >= next_reconnect {
                        if !try_reconnect_and_resync_stream(
                            &endpoint,
                            &label,
                            &mut writer,
                            &latest_by_output,
                            &mut needs_resync,
                            &mut reconnect_delay,
                            &mut next_reconnect,
                        ) {
                            record_drop(&dropped, &label);
                        }
                    } else {
                        record_drop(&dropped, &label);
                    }
                    continue;
                }
                let Some(stream) = writer.as_mut() else {
                    record_drop(&dropped, &label);
                    continue;
                };
                if let Err(error) = stream.write_and_flush(&line) {
                    eprintln!("signal runner {label} write failed: {error}");
                    writer = None;
                    needs_resync = true;
                    next_reconnect = Instant::now() + reconnect_delay;
                    reconnect_delay = (reconnect_delay * 2).min(RECONNECT_MAX_DELAY);
                    record_drop(&dropped, &label);
                }
            }
        }
    }
    if let Some(stream) = writer.as_mut() {
        let _ = stream.flush();
    }
}

/// Newline-delimited JSON sink writing to standard output without panicking on
/// broken pipes.
pub struct StdoutSignalSink {
    writer: BufWriter<io::Stdout>,
    closed: bool,
    dropped: u64,
}

impl StdoutSignalSink {
    pub fn new() -> Self {
        Self {
            writer: BufWriter::new(io::stdout()),
            closed: false,
            dropped: 0,
        }
    }
}

impl Default for StdoutSignalSink {
    fn default() -> Self {
        Self::new()
    }
}

impl SignalSink for StdoutSignalSink {
    fn emit(&mut self, envelope: &SignalEnvelope) -> bool {
        if self.closed {
            self.dropped = self.dropped.saturating_add(1);
            return false;
        }
        let Ok(mut line) = serde_json::to_vec(envelope) else {
            self.dropped = self.dropped.saturating_add(1);
            return false;
        };
        line.push(b'\n');
        if let Err(error) = self
            .writer
            .write_all(&line)
            .and_then(|()| self.writer.flush())
        {
            self.dropped = self.dropped.saturating_add(1);
            if error.kind() == ErrorKind::BrokenPipe {
                eprintln!("signal runner stdout sink closed (broken pipe)");
                self.closed = true;
            } else if self.dropped == 1 || self.dropped.is_power_of_two() {
                eprintln!("signal runner stdout sink write failed: {error}");
            }
            return false;
        }
        true
    }

    fn flush(&mut self) {
        if !self.closed {
            let _ = self.writer.flush();
        }
    }

    fn dropped_count(&self) -> u64 {
        self.dropped
    }
}

fn record_drop(counter: &AtomicU64, label: &str) {
    let dropped = counter.fetch_add(1, Ordering::Relaxed) + 1;
    if dropped == 1 || dropped.is_power_of_two() {
        eprintln!("signal runner {label} dropped {dropped} signal envelope(s)");
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn full_unix_accept_queue_returns_would_block() {
    let path = std::env::temp_dir().join(format!("monte-full-{}.sock", std::process::id()));
    let listener = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None).unwrap();
    listener.bind(&socket2::SockAddr::unix(&path).unwrap()).unwrap();
    listener.listen(0).unwrap();
    let _queued = UnixStream::connect(&path).unwrap();
    let (tx, rx) = mpsc::channel();
    let endpoint = StreamEndpoint::Unix(path.clone());
    thread::spawn(move || {
        let _ = tx.send(endpoint.connect().err().map(|e| e.kind()));
    });
    let result = rx.recv_timeout(Duration::from_secs(2));
    std::fs::remove_file(path).unwrap();
    assert_eq!(result.unwrap(), Some(ErrorKind::WouldBlock));
}
