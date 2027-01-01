use crate::live_publish::market_data_subject;
use crate::nats_auth;
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate, SourceExchange};
use monte_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate, ScalarUpdate, TradeUpdate};
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::Value as JsonValue;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::fd::AsRawFd;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod bitget;
mod canonical;
#[cfg(test)]
mod canonical_tests;
mod direct;
#[cfg(test)]
mod one_pass_tests;
#[cfg(test)]
mod parse_bench;
mod permissions;
pub mod subjects;
mod wire;
pub use direct::{DirectClient, DirectRead, NotListening};
pub use permissions::{PermissionDenials, PermissionsViolation};
pub use subjects::{
    FeedSubjectOverride, ResolvedSubjects, SubjectCheckPolicy, check_configured_subjects,
    default_subject_for_instrument, resolve_subjects,
};
use wire::{FlatLevel, FlatUpdate, OnePassUpdate, WireEnvelope, WireUpdate};

/// How long the rest of a message may take once its `MSG` line has been read.
/// The idle timeout only bounds waiting for a message to start, so a payload
/// split across slow reads must not fail halfway through. The default is short
/// because a caller that polls between messages, such as the live bot loop,
/// cannot do its other work until the payload lands; a client on a slow link
/// raises it with `set_payload_read_timeout`.
const DEFAULT_PAYLOAD_READ_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a busy-polling read waits once bytes have arrived. Bytes that
/// complete a message return at once; this only bounds the wait when they
/// were a protocol line such as `PING`, or part of a line, so the poll goes
/// back to spinning instead of sleeping in the kernel.
const BUSY_POLL_READ_TIMEOUT: Duration = Duration::from_micros(1);

/// How long a server may take to accept or reject credentials.
const CONNECT_ACCEPT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct ParsedEnvelope {
    pub meta: EnvelopeMeta,
    pub packet: Option<MarketDataPacket>,
}

impl ParsedEnvelope {
    pub fn as_feed_health_ref(&self) -> monte_engine::live_feed_health::FeedEnvelopeRef<'_> {
        self.meta.as_feed_health_ref()
    }
}

#[derive(Clone, Debug)]
pub struct EnvelopeMeta {
    pub feed_id: String,
    pub exchange: String,
    pub instrument: InstrumentId,
    pub channel: String,
    pub market_type: Option<String>,
    /// Exchange sequence on the wire envelope, independent of publisher sequencing.
    pub source_sequence: Option<u64>,
    pub publisher_sequence: Option<u64>,
    pub publisher_session_id: Option<String>,
    pub event_ts_ns: Option<u64>,
    pub received_ts_ns: Option<u64>,
    pub normalized_ts_ns: Option<u64>,
    pub published_ts_ns: Option<u64>,
}

impl EnvelopeMeta {
    pub fn as_feed_health_ref(&self) -> monte_engine::live_feed_health::FeedEnvelopeRef<'_> {
        monte_engine::live_feed_health::FeedEnvelopeRef {
            instrument: &self.instrument,
            publisher_sequence: self.publisher_sequence,
            publisher_session_id: self.publisher_session_id.as_deref(),
            event_ts_ns: self.event_ts_ns,
        }
    }

    /// Use the canonical instrument prefix for both live triggers and archive
    /// partitions. The wire exchange can still carry an older venue name.
    pub(crate) fn canonical_exchange_and_symbol(&self) -> (String, &str) {
        let instrument = self.instrument.as_str();
        let (exchange, symbol) = instrument
            .split_once('.')
            .filter(|(exchange, symbol)| !exchange.is_empty() && !symbol.is_empty())
            .unwrap_or((self.exchange.as_str(), instrument));
        (exchange.to_ascii_uppercase(), symbol)
    }

    /// Build the identity shared by actions from this envelope.
    pub fn market_data_trigger(&self) -> monte_core::MarketDataTrigger {
        monte_core::MarketDataTrigger {
            exchange: self.canonical_exchange_and_symbol().0,
            instrument: self.instrument.clone(),
            channel: Some(self.channel.clone()),
            publisher_session_id: self.publisher_session_id.clone(),
            publisher_sequence: self.publisher_sequence,
            source_sequence: self.source_sequence,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NatsMessage {
    pub subscription_id: u64,
    pub subject: String,
    pub reply: Option<String>,
    pub payload: Vec<u8>,
}

pub struct NatsClient {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    pending_line: String,
    payload_read_timeout: Duration,
    current_read_timeout: Option<Option<Duration>>,
}

fn validate_nats_subject(subject: &str, label: &str) -> Result<()> {
    anyhow::ensure!(
        !subject.is_empty()
            && !subject
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_ascii_control())
            && subject.split('.').all(|token| !token.is_empty()),
        "invalid NATS {label}: {subject:?}"
    );
    Ok(())
}

fn validate_nats_publish_subject(subject: &str, label: &str) -> Result<()> {
    validate_nats_subject(subject, label)?;
    anyhow::ensure!(
        !subject.contains('*') && !subject.contains('>'),
        "invalid NATS {label} (wildcards not allowed on publish): {subject:?}"
    );
    Ok(())
}

impl NatsClient {
    /// Connect to `addr`, `host:port` or `user:pass@host:port` /
    /// `token@host:port` as [`crate::live_publish::nats_addr_from_url`]
    /// returns it, and subscribe to `subjects`. Credentials go only in
    /// `CONNECT`. With credentials, or a server that says it requires them,
    /// this waits for the server to accept the client, so a rejected identity
    /// fails here rather than on the first read.
    pub fn connect(addr: &str, client_name: &str, subjects: &[String]) -> Result<Self> {
        Self::connect_inner(addr, client_name, subjects, None, None)
    }

    /// Like [`Self::connect`], but bounds total TCP connect time, initial
    /// `INFO`/auth handshake, `answer_server` reads, and socket writes with
    /// explicit timeouts.
    pub fn connect_with_timeouts(
        addr: &str,
        client_name: &str,
        subjects: &[String],
        connect_timeout: Duration,
        io_timeout: Duration,
    ) -> Result<Self> {
        Self::connect_inner(
            addr,
            client_name,
            subjects,
            Some(connect_timeout),
            Some(io_timeout),
        )
    }

    fn connect_inner(
        addr: &str,
        client_name: &str,
        subjects: &[String],
        connect_timeout: Option<Duration>,
        io_timeout: Option<Duration>,
    ) -> Result<Self> {
        for subject in subjects {
            validate_nats_subject(subject, "subject")?;
        }
        let (auth, host) = nats_auth::split_nats_addr(addr).map_err(|error| anyhow!(error))?;
        let stream = match connect_timeout {
            Some(timeout) => {
                use std::net::ToSocketAddrs;
                let deadline = Instant::now() + timeout;
                let mut last_err = None;
                let mut connected = None;
                for sock_addr in host
                    .to_socket_addrs()
                    .with_context(|| format!("failed to resolve {host}"))?
                {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        last_err = Some(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!("timed out after {timeout:?} connecting to {host}"),
                        ));
                        break;
                    }
                    match TcpStream::connect_timeout(&sock_addr, remaining) {
                        Ok(stream) => {
                            connected = Some(stream);
                            break;
                        }
                        Err(err) => last_err = Some(err),
                    }
                }
                match connected {
                    Some(stream) => stream,
                    None => {
                        return Err(last_err.map(anyhow::Error::from).unwrap_or_else(|| {
                            anyhow!("resolved no socket addresses for {host}")
                        }))
                        .with_context(|| format!("failed to connect {host}"));
                    }
                }
            }
            None => {
                TcpStream::connect(host).with_context(|| format!("failed to connect {host}"))?
            }
        };
        stream
            .set_nodelay(true)
            .context("failed to set TCP_NODELAY")?;
        disable_loopback_busy_poll(&stream);
        let writer = stream
            .try_clone()
            .context("failed to clone NATS TCP stream")?;
        if let Some(timeout) = io_timeout {
            writer
                .set_write_timeout(Some(timeout))
                .context("failed to set NATS write timeout")?;
        }
        let mut client = Self {
            reader: BufReader::new(stream),
            writer,
            pending_line: String::new(),
            payload_read_timeout: DEFAULT_PAYLOAD_READ_TIMEOUT,
            current_read_timeout: None,
        };
        if let Some(timeout) = io_timeout {
            client.set_read_timeout(Some(timeout))?;
        }
        let info = client.read_info_line()?;
        let server = nats_auth::read_server_info(&info).map_err(|error| anyhow!(error))?;
        client.write_line(&nats_auth::connect_line(client_name, auth.as_ref()))?;
        if auth.is_some() || server.auth_required {
            client.await_connect_accepted(io_timeout)?;
        }
        for (index, subject) in subjects.iter().enumerate() {
            client.write_line(&format!("SUB {subject} {}", index + 1))?;
        }
        client.write_line("PING")?;
        client.flush()?;
        Ok(client)
    }

    /// Ping after `CONNECT` and wait for the `PONG`: a server that rejects
    /// the credentials answers `-ERR` instead and closes the connection.
    fn await_connect_accepted(&mut self, io_timeout: Option<Duration>) -> Result<()> {
        self.write_line("PING")?;
        self.flush()?;
        self.set_read_timeout(Some(io_timeout.unwrap_or(CONNECT_ACCEPT_TIMEOUT)))?;
        nats_auth::await_connect_accepted(&mut self.reader, &mut self.writer)
            .map_err(|error| anyhow!(error))?;
        self.set_read_timeout(io_timeout)
    }

    /// Add or remove a subscription without interrupting other instruments.
    pub fn subscribe(&mut self, subject: &str, sid: u64) -> Result<()> {
        validate_nats_subject(subject, "subject")?;
        self.write_line(&format!("SUB {subject} {sid}"))?;
        self.flush()
    }

    pub fn unsubscribe(&mut self, sid: u64) -> Result<()> {
        self.write_line(&format!("UNSUB {sid}"))?;
        self.flush()
    }

    /// Raise the bound on a payload that arrives in pieces, for a client
    /// reading over a slow link. A caller that polls between messages waits
    /// this long before a connection that stalls mid-message is an error, so
    /// leave it alone unless the link needs it.
    pub fn set_payload_read_timeout(&mut self, timeout: Duration) {
        self.payload_read_timeout = timeout;
    }

    pub fn next_message(&mut self) -> Result<NatsMessage> {
        self.next_message_inner(None)
            .map(|message| message.expect("blocking NATS read cannot idle-timeout"))
    }

    pub fn next_message_timeout(&mut self, timeout: Duration) -> Result<Option<NatsMessage>> {
        self.next_message_inner(Some(timeout))
    }

    /// Wait for the next message until `deadline` by spinning on the socket
    /// instead of sleeping in the kernel, so the thread stays on its core with
    /// a warm cache and sees a message as soon as it lands. Costs a whole core
    /// while it waits. Returns `None` once `deadline` passes with no message.
    pub fn next_message_busy_poll(&mut self, deadline: Instant) -> Result<Option<NatsMessage>> {
        self.next_message_busy_poll_until(deadline, || false)
    }

    /// As [`Self::next_message_busy_poll`], but also returning `None` as soon
    /// as `stop` holds, such as when another thread has work for the caller.
    pub fn next_message_busy_poll_until(
        &mut self,
        deadline: Instant,
        mut stop: impl FnMut() -> bool,
    ) -> Result<Option<NatsMessage>> {
        loop {
            if self.has_pending_data()?
                && let Some(message) = self.next_message_timeout(BUSY_POLL_READ_TIMEOUT)?
            {
                return Ok(Some(message));
            }
            if stop() || Instant::now() >= deadline {
                return Ok(None);
            }
            std::hint::spin_loop();
        }
    }

    /// Sleep until bytes wait on the connection, `other` is readable, or
    /// `timeout` passes, without reading anything. A caller with work from
    /// another thread waits on that work's fd here rather than inside a read,
    /// so the work need not wait for the next message. When both are ready it
    /// answers [`Readiness::Other`], so that work goes first. A signal ends
    /// the wait as a timeout.
    #[cfg(target_os = "linux")]
    pub fn wait_readable_or(
        &mut self,
        other: std::os::fd::RawFd,
        timeout: Duration,
    ) -> Result<Readiness> {
        let mut fds = [
            libc::pollfd {
                fd: self.reader.get_ref().as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: other,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        if !self.reader.buffer().is_empty() {
            // Buffered bytes are ready now; only ask whether `other` is too.
            fds[0].fd = -1;
            let ready = poll_fds(&mut fds, Duration::ZERO)?;
            return Ok(if ready && fds[1].revents != 0 {
                Readiness::Other
            } else {
                Readiness::Connection
            });
        }
        if !poll_fds(&mut fds, timeout)? {
            return Ok(Readiness::Timeout);
        }
        Ok(if fds[1].revents != 0 {
            Readiness::Other
        } else {
            // Readable, closed, or failed: the read that follows says which.
            Readiness::Connection
        })
    }

    /// Whether bytes have arrived that are not read yet, buffered or on the
    /// socket, without blocking. The live loop asks before it fires a clock
    /// tick, so a packet that has already arrived always goes first. The bytes
    /// may be a protocol line such as `PING` rather than a message, which only
    /// costs the caller a read that finds nothing.
    pub fn has_pending_data(&mut self) -> Result<bool> {
        has_pending(&self.reader).context("failed to peek the NATS socket")
    }

    /// Answer what the server has sent, without blocking, on a connection
    /// that only publishes and so never reads a message. See
    /// [`answer_server`].
    pub fn answer_server(&mut self) -> Result<()> {
        answer_server(&mut self.reader, &mut self.writer).context("NATS connection failed")
    }

    /// [`Self::answer_server`] for a long-lived publisher that carries on
    /// past a [`PermissionsViolation`]: each is counted in `denials`, logged
    /// as it says, and skipped. Any other error is the connection's end.
    pub fn answer_server_skipping_denials(
        &mut self,
        denials: &mut PermissionDenials,
        prefix: &str,
    ) -> Result<()> {
        answer_server_skipping_denials(&mut self.reader, &mut self.writer, denials, prefix)
            .context("NATS connection failed")
    }

    fn next_message_inner(
        &mut self,
        idle_timeout: Option<Duration>,
    ) -> Result<Option<NatsMessage>> {
        loop {
            if !self.reader.buffer().contains(&b'\n') {
                self.set_read_timeout(idle_timeout)?;
            }
            let bytes = match self.reader.read_line(&mut self.pending_line) {
                Ok(bytes) => bytes,
                Err(error) if idle_timeout.is_some() && is_timeout_error(&error) => {
                    return Ok(None);
                }
                Err(error) => return Err(error).context("failed to read NATS protocol line"),
            };
            if bytes == 0 {
                bail!("NATS connection closed");
            }
            let line = self.pending_line.trim_end_matches(['\r', '\n']);
            if line == "PING" {
                self.pending_line.clear();
                self.write_line("PONG")?;
                self.flush()?;
                continue;
            }
            if line == "PONG" || line == "+OK" || line.starts_with("INFO ") {
                self.pending_line.clear();
                continue;
            }
            match parse_msg_header(line) {
                Ok(Some(header)) => {
                    self.pending_line.clear();
                    return self
                        .read_message_payload(header, idle_timeout.is_some())
                        .map(Some);
                }
                Ok(None) => {}
                Err(error) => {
                    self.pending_line.clear();
                    return Err(error);
                }
            }
            if line.starts_with("-ERR") {
                // The server refused one publish or subscription and kept
                // the connection; the caller decides what that means for it.
                let error = match PermissionsViolation::from_err_line(line) {
                    Some(violation) => anyhow::Error::new(violation),
                    None => anyhow!(nats_auth::server_error_message(line)),
                };
                self.pending_line.clear();
                return Err(error);
            }
            self.pending_line.clear();
        }
    }

    pub fn publish(&mut self, subject: &str, payload: &[u8]) -> Result<()> {
        self.publish_with_reply(subject, None, payload)
    }

    pub fn publish_with_reply(
        &mut self,
        subject: &str,
        reply: Option<&str>,
        payload: &[u8],
    ) -> Result<()> {
        validate_nats_publish_subject(subject, "subject")?;
        if let Some(reply) = reply {
            validate_nats_publish_subject(reply, "reply subject")?;
        }
        match reply {
            Some(reply) => self.write_line(&format!("PUB {subject} {reply} {}", payload.len()))?,
            None => self.write_line(&format!("PUB {subject} {}", payload.len()))?,
        }
        self.writer
            .write_all(payload)
            .context("failed to write NATS payload")?;
        self.writer
            .write_all(b"\r\n")
            .context("failed to write NATS payload terminator")?;
        self.flush()
    }

    pub fn set_read_timeout(&mut self, timeout: Option<Duration>) -> Result<()> {
        if self.current_read_timeout == Some(timeout) {
            return Ok(());
        }
        self.reader
            .get_ref()
            .set_read_timeout(timeout)
            .context("failed to set NATS read timeout")?;
        self.current_read_timeout = Some(timeout);
        Ok(())
    }

    fn read_info_line(&mut self) -> Result<String> {
        let mut line = String::new();
        self.reader
            .read_line(&mut line)
            .context("failed to read NATS INFO line")?;
        if !line.starts_with("INFO ") {
            bail!("expected NATS INFO line, received {}", line.trim_end());
        }
        Ok(line)
    }

    fn write_line(&mut self, line: &str) -> Result<()> {
        self.writer
            .write_all(line.as_bytes())
            .context("failed to write NATS command")?;
        self.writer
            .write_all(b"\r\n")
            .context("failed to write NATS command terminator")?;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.writer.flush().context("failed to flush NATS client")
    }

    fn read_message_payload(
        &mut self,
        header: MsgHeader,
        allow_idle_timeout: bool,
    ) -> Result<NatsMessage> {
        if self.reader.buffer().len() < header.size.saturating_add(2) {
            self.set_read_timeout(allow_idle_timeout.then_some(self.payload_read_timeout))?;
        }
        let mut payload = vec![0_u8; header.size];
        self.reader
            .read_exact(&mut payload)
            .context("failed to read NATS payload")?;
        let mut terminator = [0_u8; 2];
        self.reader
            .read_exact(&mut terminator)
            .context("failed to read NATS payload terminator")?;
        if terminator != *b"\r\n" {
            bail!("invalid NATS payload terminator");
        }
        Ok(NatsMessage {
            subscription_id: header.subscription_id,
            subject: header.subject,
            reply: header.reply,
            payload,
        })
    }
}

struct MsgHeader {
    subject: String,
    subscription_id: u64,
    reply: Option<String>,
    size: usize,
}

fn parse_msg_header(line: &str) -> Result<Option<MsgHeader>> {
    let mut parts = line.split_whitespace();
    if parts.next() != Some("MSG") {
        return Ok(None);
    }
    let (Some(subject), Some(sid_str), Some(third)) = (parts.next(), parts.next(), parts.next())
    else {
        bail!("invalid NATS MSG line: {line}");
    };
    let (reply, size_str) = match (parts.next(), parts.next()) {
        (None, _) => (None, third),
        (Some(size_str), None) => (Some(third.to_owned()), size_str),
        (Some(_), Some(_)) => bail!("invalid NATS MSG line: {line}"),
    };
    let size = size_str
        .parse::<usize>()
        .with_context(|| format!("invalid NATS message size in {line}"))?;
    let subscription_id = sid_str
        .parse::<u64>()
        .context("invalid NATS subscription ID")?;
    Ok(Some(MsgHeader {
        subject: subject.to_owned(),
        subscription_id,
        reply,
        size,
    }))
}

impl AsRawFd for NatsClient {
    /// The connection's socket. Bytes already buffered do not show on it: ask
    /// [`NatsClient::has_pending_data`] before sleeping on it.
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.reader.get_ref().as_raw_fd()
    }
}

/// Whether bytes have arrived that are not read yet, buffered or on the
/// socket, without blocking. A closed connection counts: the next read
/// reports it. One `recv(MSG_PEEK | MSG_DONTWAIT)`, leaving the socket
/// blocking, since a busy-polling loop calls this millions of times a second.
/// What ended a [`NatsClient::wait_readable_or`] wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    /// The connection has bytes to read, or has closed or failed.
    Connection,
    /// The other fd is readable.
    Other,
    /// Neither, within the timeout, or a signal ended the wait.
    Timeout,
}

/// Sleep until any of `fds` is readable or has closed, or `timeout` passes, for
/// a caller waiting on several sources at once. Returns whether one is; a
/// signal ends the wait as a timeout.
pub fn wait_readable(fds: &[std::os::fd::RawFd], timeout: Duration) -> Result<bool> {
    let mut fds: Vec<_> = fds
        .iter()
        .map(|fd| libc::pollfd {
            fd: *fd,
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    poll_fds(&mut fds, timeout)
}

/// `ppoll` `fds` for up to `timeout`, at nanosecond resolution. Returns whether
/// any is ready; an interrupted wait is not.
#[cfg(target_os = "linux")]
fn poll_fds(fds: &mut [libc::pollfd], timeout: Duration) -> Result<bool> {
    let timeout = libc::timespec {
        tv_sec: timeout.as_secs().min(i64::MAX as u64) as libc::time_t,
        tv_nsec: timeout.subsec_nanos() as libc::c_long,
    };
    // SAFETY: `fds` is a live slice of pollfd for the call, and `timeout` a
    // live timespec; no signal mask is passed.
    let ready = unsafe {
        libc::ppoll(
            fds.as_mut_ptr(),
            fds.len() as libc::nfds_t,
            &raw const timeout,
            std::ptr::null(),
        )
    };
    if ready >= 0 {
        return Ok(ready > 0);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::Interrupted {
        return Ok(false);
    }
    Err(error).context("failed to wait for market data")
}

/// As on Linux, at millisecond resolution.
#[cfg(not(target_os = "linux"))]
fn poll_fds(fds: &mut [libc::pollfd], timeout: Duration) -> Result<bool> {
    let millis = timeout
        .as_micros()
        .div_ceil(1_000)
        .min(libc::c_int::MAX as u128) as libc::c_int;
    // SAFETY: `fds` is a live slice of pollfd for the call.
    let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, millis) };
    if ready >= 0 {
        return Ok(ready > 0);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::Interrupted {
        return Ok(false);
    }
    Err(error).context("failed to wait for market data")
}

fn has_pending(reader: &BufReader<TcpStream>) -> std::io::Result<bool> {
    if !reader.buffer().is_empty() {
        return Ok(true);
    }
    let mut byte = 0_u8;
    // SAFETY: the fd is the open socket `reader` owns, and the buffer is one
    // writable byte that outlives the call.
    let peeked = unsafe {
        libc::recv(
            reader.get_ref().as_raw_fd(),
            (&raw mut byte).cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    if peeked >= 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    match error.kind() {
        std::io::ErrorKind::WouldBlock => Ok(false),
        std::io::ErrorKind::Interrupted => has_pending(reader),
        _ => Err(error),
    }
}

/// Answer everything the server has sent on a connection that only
/// publishes, sending a `PONG` for each `PING`. Never wait for a line to
/// start. A partial line can wait for the socket read timeout or, on a
/// nonblocking publisher, up to `ANSWER_SERVER_READ_TIMEOUT`.
///
/// The server pings every client, about once an hour even one that is
/// publishing constantly, and closes one that leaves two pings unanswered as
/// stale. A publisher that never reads is dropped about every two hours, and
/// what it wrote as the connection closed is lost, which a consumer sees as a
/// gap in `publisher_sequence`. Call this at least every minute or so,
/// including while there is nothing to publish.
///
/// An error means the connection is unusable: the server closed it, reported
/// an error, or sent a message, which a connection with no subscriptions
/// never gets. The exception is a [`PermissionsViolation`], returned as the
/// error's inner value with the connection still up and the lines after it
/// unread; [`answer_server_skipping_denials`] carries on past it.
pub(crate) fn answer_server(
    reader: &mut BufReader<TcpStream>,
    writer: &mut impl Write,
) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind};
    while has_pending(reader)? {
        let line = read_line_waiting(reader, ANSWER_SERVER_READ_TIMEOUT)?;
        let line = line.trim_end_matches(['\r', '\n']);
        if line == "PING" {
            writer.write_all(b"PONG\r\n")?;
        } else if line.starts_with("-ERR") {
            if let Some(violation) = PermissionsViolation::from_err_line(line) {
                return Err(Error::other(violation));
            }
            return Err(Error::other(nats_auth::server_error_message(line)));
        } else if !(line == "PONG" || line == "+OK" || line.starts_with("INFO ")) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("unexpected line on a publish-only NATS connection: {line}"),
            ));
        }
    }
    Ok(())
}

const ANSWER_SERVER_READ_TIMEOUT: Duration = Duration::from_secs(2);

fn read_line_waiting(
    reader: &mut BufReader<TcpStream>,
    timeout: Duration,
) -> std::io::Result<String> {
    use std::io::{Error, ErrorKind};
    let deadline = Instant::now() + timeout;
    // A nonblocking read can stop inside a UTF-8 character. Decode only
    // after collecting the entire line so no partial character is lost.
    let mut line = Vec::new();
    loop {
        match reader.read_until(b'\n', &mut line) {
            Ok(_) if !line.ends_with(b"\n") => {
                return Err(Error::new(
                    ErrorKind::UnexpectedEof,
                    "NATS server closed the connection",
                ));
            }
            Ok(_) => {
                return String::from_utf8(line).map_err(|e| Error::new(ErrorKind::InvalidData, e));
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                // Unix also reports an expired blocking read timeout as
                // WouldBlock. Respect the timeout set by the client.
                if reader.get_ref().read_timeout()?.is_some() {
                    return Err(error);
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "timed out waiting for NATS server line",
                    ));
                }
                let timeout_ms =
                    remaining.as_millis().clamp(1, libc::c_int::MAX as u128) as libc::c_int;
                let mut fds = [libc::pollfd {
                    fd: reader.get_ref().as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                }];
                // SAFETY: `fds` points to one live `pollfd` covering `reader`'s open fd.
                let rc = unsafe { libc::poll(fds.as_mut_ptr(), 1, timeout_ms) };
                if rc < 0 {
                    let poll_err = std::io::Error::last_os_error();
                    if poll_err.kind() != std::io::ErrorKind::Interrupted {
                        return Err(poll_err);
                    }
                }
            }
            Err(error) => return Err(error),
        }
    }
}

/// [`answer_server`] for a long-lived publisher: a [`PermissionsViolation`]
/// is counted in `denials`, logged as it says, and skipped, and the rest of
/// what the server sent is still answered. Costs nothing unless the server
/// sent a `-ERR`.
pub(crate) fn answer_server_skipping_denials(
    reader: &mut BufReader<TcpStream>,
    writer: &mut impl Write,
    denials: &mut PermissionDenials,
    prefix: &str,
) -> std::io::Result<()> {
    loop {
        match answer_server(reader, writer) {
            Ok(()) => return Ok(()),
            Err(error) => match PermissionsViolation::find_io(&error) {
                Some(violation) => denials.log(prefix, violation),
                None => return Err(error),
            },
        }
    }
}

fn is_timeout_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
    )
}

/// The live stream channel every recorder publishes on.
pub const DEFAULT_CHANNEL: &str = "default";
/// The channel an on-chain recorder also publishes proposed blocks on.
pub const PROPOSED_CHANNEL: &str = "proposed";

/// Every live stream channel `instrument`'s recorder publishes on. Each
/// carries the whole feed under its own publisher session, so a consumer
/// reads one of them per instrument.
pub fn live_channels(instrument: &InstrumentId) -> &'static [&'static str] {
    match SourceExchange::from_instrument(instrument).is_onchain() {
        true => &[DEFAULT_CHANNEL, PROPOSED_CHANNEL],
        false => &[DEFAULT_CHANNEL],
    }
}

/// Whether NATS delivers `subject` to a subscription on `pattern`: `*`
/// matches one token, and a final `>` one or more.
pub fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut subject = subject.split('.');
    for token in pattern.split('.') {
        match (token, subject.next()) {
            (">", Some(_)) => return true,
            ("*", Some(_)) => {}
            (token, Some(value)) if token == value => {}
            _ => return false,
        }
    }
    subject.next().is_none()
}

pub fn market_data_subject_for_instrument(instrument: &InstrumentId, channel: &str) -> String {
    let raw = instrument.as_str();
    match raw.split_once('.') {
        // A renamed venue's recorder still publishes under its old name.
        Some((exchange, symbol)) => {
            market_data_subject(monte_core::persisted_venue(exchange), symbol, channel)
        }
        None => market_data_subject("unknown", raw, channel),
    }
}

/// One decoder per subscription loop. A feed's overlapping depths must
/// survive between envelopes, without leaking into another consumer.
#[derive(Default)]
pub struct MarketDataParser {
    bitget: std::collections::HashMap<(InstrumentId, String), bitget::Stream>,
}

impl MarketDataParser {
    pub fn parse(&mut self, payload: &[u8]) -> Result<Option<ParsedEnvelope>> {
        scale_envelope(parse_stream(payload, Some(self))?)
    }

    pub(crate) fn parse_unscaled(&mut self, payload: &[u8]) -> Result<Option<ParsedEnvelope>> {
        validate_unscaled(parse_stream(payload, Some(self))?)
    }
}

/// For independent envelopes. Use a persistent [MarketDataParser] for live streams.
pub fn parse_market_data_envelope(payload: &[u8]) -> Result<Option<ParsedEnvelope>> {
    scale_envelope(parse_venue_envelope(payload)?)
}

/// A validated single Binance recorder image for feed health checks only.
/// Contains one level per side. If the filter keeps this packet, decode the
/// original payload with parse_market_data_envelope before applying it.
pub fn recorder_image_preview(payload: &[u8]) -> Option<ParsedEnvelope> {
    if payload.len() < 32 * 1024 {
        return None;
    }
    let wire = canonical::preview(payload)?;
    if wire.exchange.as_deref() != Some("BINANCE") || wire.received_ts_ns.is_none() {
        return None;
    }
    let envelope = scale_envelope(venue_envelope(wire, None).ok()?).ok()??;
    let packet = envelope.packet.as_ref()?;
    (packet.instrument() == &envelope.meta.instrument
        && packet.updates().len() == 1
        && packet.updates()[0].is_recorder_book_snapshot())
    .then_some(envelope)
}

fn scale_envelope(parsed: Option<ParsedEnvelope>) -> Result<Option<ParsedEnvelope>> {
    let Some(mut envelope) = parsed else {
        return Ok(None);
    };
    if let Some(packet) = envelope.packet.take() {
        let multiplier = crate::instrument_metadata::InstrumentMetadataCatalog::configured()?
            .quantity_multiplier(envelope.meta.instrument.as_str())?;
        envelope.packet = Some(crate::quantity_scaling::scale_packet(packet, multiplier));
    }
    Ok(Some(envelope))
}

/// Parse a live envelope into normalized updates without applying consumer
/// quantity scaling. Used by archivers so on-disk archives retain venue units
/// and replay applies scaling exactly once.
#[cfg(test)]
pub(crate) fn parse_unscaled_market_data_envelope(
    payload: &[u8],
) -> Result<Option<ParsedEnvelope>> {
    validate_unscaled(parse_venue_envelope(payload)?)
}

fn validate_unscaled(envelope: Option<ParsedEnvelope>) -> Result<Option<ParsedEnvelope>> {
    if let Some(ParsedEnvelope {
        meta,
        packet: Some(packet),
    }) = &envelope
    {
        validate_archive_instrument(packet.updates(), &meta.instrument)?;
    }
    Ok(envelope)
}

// A native publisher may use a venue symbol as its envelope instrument.
// External partitions, however, are keyed by the canonical instrument.
fn validate_archive_instrument(
    updates: &[MarketDataUpdate],
    instrument: &InstrumentId,
) -> Result<()> {
    ensure!(
        updates.iter().all(|u| u.instrument() == instrument),
        "market data envelope for {instrument} contains updates for another instrument"
    );
    Ok(())
}

/// The instrument an envelope is for, read from its header alone, or `None`
/// for a heartbeat. It builds no packet, so it names the instrument of an
/// envelope whose updates would not parse or scale.
pub fn envelope_instrument(payload: &[u8]) -> Result<Option<InstrumentId>> {
    let envelope: WireEnvelope<IgnoredAny> =
        serde_json::from_slice(payload).context("invalid market data envelope")?;
    if envelope.is_heartbeat() {
        return Ok(None);
    }
    let exchange = required_header(envelope.exchange, "exchange")?;
    let raw_instrument = required_header(envelope.instrument, "instrument")?;
    Ok(Some(InstrumentId::from(
        canonical_instrument(&exchange, &raw_instrument).as_str(),
    )))
}

fn required_header(value: Option<String>, name: &str) -> Result<String> {
    value.ok_or_else(|| anyhow!("missing string field {name}"))
}

fn parse_venue_envelope(payload: &[u8]) -> Result<Option<ParsedEnvelope>> {
    parse_stream(payload, None)
}

fn parse_stream(
    payload: &[u8],
    parser: Option<&mut MarketDataParser>,
) -> Result<Option<ParsedEnvelope>> {
    // An exchange recorder's envelope is read by hand, nearly every other
    // envelope parses in one pass, and one that does neither, for any reason,
    // gets the parse that reads every shape and reports the error.
    if let Some(envelope) = canonical::parse_envelope(payload) {
        return venue_envelope(envelope, parser);
    }
    let envelope = match serde_json::from_slice::<WireEnvelope<Vec<OnePassUpdate>>>(payload) {
        Ok(envelope) => {
            envelope.map_updates(|updates| updates.into_iter().map(|update| update.0).collect())
        }
        Err(_) => serde_json::from_slice(payload).context("invalid market data envelope")?,
    };
    canonical::report_unexpected_fallback(&envelope, payload);
    venue_envelope(envelope, parser)
}

/// [`parse_venue_envelope`] without the one-pass parse, which must always
/// give the same result.
#[cfg(test)]
fn parse_venue_envelope_in_two_passes(payload: &[u8]) -> Result<Option<ParsedEnvelope>> {
    venue_envelope(
        serde_json::from_slice(payload).context("invalid market data envelope")?,
        None,
    )
}

fn venue_envelope(
    envelope: WireEnvelope<Vec<WireUpdate>>,
    parser: Option<&mut MarketDataParser>,
) -> Result<Option<ParsedEnvelope>> {
    if envelope.is_heartbeat() {
        return Ok(None);
    }

    let exchange = required_header(envelope.exchange, "exchange")?;
    let raw_instrument = required_header(envelope.instrument, "instrument")?;
    let instrument = canonical_instrument(&exchange, &raw_instrument);
    let channel = envelope.channel.unwrap_or_else(|| "default".to_owned());
    let feed_id = envelope
        .feed_id
        .unwrap_or_else(|| format!("{instrument}.{channel}"));
    let event_ts_ns = envelope.event_ts_ns;
    let received_ts_ns = envelope.received_ts_ns;
    let normalized_ts_ns = envelope.normalized_ts_ns;
    let published_ts_ns = envelope.published_ts_ns;
    // Live and replay have to run on the same clock, or a strategy sees one
    // ordering in production and another in research: the recorder's receive
    // time, for an on-chain venue too, whose recorder also archives it on each
    // row (see `replay::receive_time`). Block time is the fallback.
    let envelope_source_sequence = envelope
        .source
        .as_ref()
        .and_then(|source| source.source_sequence);
    // Match `replay::venue_time`: a recorder writes `received_ts_ns` as
    // `event_ts_ns` when the venue sent no timestamp (e.g. unseed snapshots).
    let venue_ts_ns = event_ts_ns.filter(|ts| Some(*ts) != received_ts_ns);
    let timestamp_ns = received_ts_ns
        .or(normalized_ts_ns)
        .or(event_ts_ns)
        .or(published_ts_ns)
        .unwrap_or_else(|| unix_time_ms().saturating_mul(1_000_000));
    let mut updates = envelope
        .updates
        .ok_or_else(|| anyhow!("market data envelope must contain an updates array"))?;

    // Strategies use the final normalized event's time, which can differ
    // from the last raw row when the exchange sends newest first.
    let instrument = InstrumentId::from(instrument.as_str());
    let ordered_ts_ns = order_raw_trade_batches(&instrument, &mut updates);
    let event_ts_ns = ordered_ts_ns.or(event_ts_ns);
    let normalized_ts_ns = ordered_ts_ns.or(normalized_ts_ns);
    let mut meta = EnvelopeMeta {
        feed_id,
        exchange,
        instrument,
        channel,
        market_type: envelope.market_type,
        source_sequence: envelope_source_sequence,
        publisher_sequence: envelope.publisher_sequence,
        publisher_session_id: envelope.publisher_session_id,
        event_ts_ns,
        received_ts_ns,
        normalized_ts_ns,
        published_ts_ns,
    };

    if meta.exchange.eq_ignore_ascii_case("BITGET") {
        let rows = envelope.source.map(|s| s.book_rows).unwrap_or_default();
        if let Some(parser) = parser {
            let stream = parser
                .bitget
                .entry((meta.instrument.clone(), meta.feed_id.clone()))
                .or_default();
            if stream.already_seen(&meta) {
                return Ok(None);
            }
            if let Err(error) = stream.apply(&mut meta, timestamp_ns, rows, &mut updates) {
                // A partially applied message is no longer a safe seed.
                *stream = Default::default();
                return Err(error);
            }
        } else {
            ensure!(
                !rows.iter().any(|r| r.book_mode.is_some()),
                "Bitget depth rows require a persistent MarketDataParser"
            );
        }
    }
    if updates.is_empty() {
        return Ok(Some(ParsedEnvelope { meta, packet: None }));
    }

    let parsed_updates = decode_wire_update_list(
        updates,
        &meta.instrument,
        timestamp_ns,
        envelope_source_sequence,
        venue_ts_ns,
    )?;
    let packet = if let Some(first) = parsed_updates.first() {
        let first_ts = first.timestamp();
        anyhow::ensure!(
            parsed_updates
                .iter()
                .all(|update| update.timestamp() == first_ts),
            "market data envelope for {} mixes update timestamps",
            meta.instrument
        );
        Some(MarketDataPacket::new(parsed_updates))
    } else {
        None
    };
    Ok(Some(ParsedEnvelope { meta, packet }))
}

/// Decode a canonical `schema_version: 1` wire `updates` JSON array into
/// unscaled domain updates using the exact same parser and delta-batching rules
/// as live NATS consumption. Used by `GenericHistoricalSource` on replay.
pub(crate) fn decode_wire_updates(
    updates_json: &str,
    instrument: &InstrumentId,
    timestamp_ns: Timestamp,
) -> Result<Vec<MarketDataUpdate>> {
    let exact_levels = instrument.as_str().starts_with("PENDLELOB.");
    let mut updates =
        if let Some(updates) = canonical::parse_updates(updates_json.as_bytes(), exact_levels) {
            updates
        } else {
            match serde_json::from_str::<Vec<OnePassUpdate>>(updates_json) {
                Ok(updates) => updates.into_iter().map(|update| update.0).collect(),
                Err(_) => serde_json::from_str::<Vec<WireUpdate>>(updates_json)
                    .context("invalid canonical wire updates JSON")?,
            }
        };
    order_raw_trade_batches(instrument, &mut updates);
    let decoded = decode_wire_update_list(updates, instrument, timestamp_ns, None, None)?;
    validate_archive_instrument(&decoded, instrument)?;
    Ok(decoded)
}

fn order_raw_trade_batches(instrument: &InstrumentId, updates: &mut [WireUpdate]) -> Option<u64> {
    let source = SourceExchange::from_instrument(instrument);
    if !crate::trade_order::uses_raw_batches(&source) {
        return None;
    }
    // Only new publishers send a leading boundary and per-trade execution
    // times. A book boundary or an already normalized archive is not a batch.
    let mut last_ts = None;
    for rows in updates
        .split_mut(|row| matches!(row, WireUpdate::Flat(FlatUpdate::RowBoundary)))
        .skip(1)
    {
        // Bitget sends its trades whole, each with its own venue time.
        let count = rows
            .iter()
            .take_while(|row| match row {
                WireUpdate::Flat(FlatUpdate::Trade { trade_ts_ns, .. }) => trade_ts_ns.is_some(),
                WireUpdate::Update(update) => update.as_trade_update().is_some(),
                _ => false,
            })
            .count();
        fn key(row: &WireUpdate) -> (i64, Option<&crate::trade_order::TradeText>) {
            match row {
                WireUpdate::Flat(FlatUpdate::Trade {
                    parsed_trade_id,
                    trade_ts_ns: Some(ts),
                    ..
                }) => (*ts, parsed_trade_id.as_ref()),
                WireUpdate::Update(update) => {
                    let header = &update.header;
                    let ts = header.venue_timestamp_ns.unwrap_or(header.timestamp_ns);
                    (ts as i64, None)
                }
                _ => unreachable!("timed trade prefix"),
            }
        }
        crate::trade_order::order_batch(&source, &mut rows[..count], key);
        // Only Crypto.com needs its time inferred from the ordered prints.
        // Bitget and Extended include filtered trades in the envelope time.
        last_ts = if source == SourceExchange::Cdc && count == rows.len() {
            rows.last().and_then(|row| u64::try_from(key(row).0).ok())
        } else {
            None
        };
    }
    last_ts
}

fn decode_wire_update_list(
    updates: Vec<WireUpdate>,
    instrument: &InstrumentId,
    timestamp_ns: Timestamp,
    envelope_source_sequence: Option<u64>,
    venue_ts_ns: Option<Timestamp>,
) -> Result<Vec<MarketDataUpdate>> {
    let source = SourceExchange::from_instrument(instrument);
    let lighter = source == SourceExchange::Lighter;
    let mut batch_start = 0;
    let seq_gated = source.trades_lead_the_book_by_sequence();
    let onchain = source.is_onchain();
    let mut parsed_updates = Vec::with_capacity(updates.len());
    let mut pending_book_updates = Vec::new();
    for update in updates {
        let mut normalized = match update {
            WireUpdate::Update(update) => vec![*update],
            WireUpdate::Flat(FlatUpdate::BookDelta {
                side,
                price,
                qty_before,
                qty_after,
                level,
            }) => {
                let mut update = BookUpdate::new(
                    timestamp_ns,
                    side,
                    price,
                    qty_before.unwrap_or(0.0),
                    qty_after,
                );
                if let Some(level) = level {
                    update = update.with_level(level as usize);
                }
                pending_book_updates.push(update);
                continue;
            }
            WireUpdate::Flat(FlatUpdate::Trade {
                side,
                price,
                quantity,
                parsed_trade_id,
                trade_ts_ns,
            }) => {
                let mut u = MarketDataUpdate::trade_update(
                    instrument.clone(),
                    TradeUpdate::new(timestamp_ns, side, price, quantity),
                );
                // As `replay::venue_time`: a time equal to the receive time is
                // a recorder's stand-in for one the venue did not send.
                u.header.venue_timestamp_ns = trade_ts_ns
                    .and_then(|ts| Timestamp::try_from(ts).ok())
                    .filter(|ts| *ts != timestamp_ns);
                if seq_gated {
                    u.header.source_sequence = parsed_trade_id
                        .as_ref()
                        .and_then(|id| crate::atlas::parse_trade_core_seq(id.as_str()))
                        .or(envelope_source_sequence);
                    u.header.venue_timestamp_ns = venue_ts_ns;
                }
                vec![u]
            }
            WireUpdate::Flat(FlatUpdate::BookSnapshot { bids, asks }) => {
                let mut u = MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp_ns,
                    instrument.clone(),
                    flat_levels(bids),
                    flat_levels(asks),
                ));
                if seq_gated {
                    u.header.source_sequence = envelope_source_sequence;
                    u.header.venue_timestamp_ns = venue_ts_ns;
                }
                vec![u]
            }
            WireUpdate::Flat(FlatUpdate::Scalar { key, value }) => {
                vec![MarketDataUpdate::scalar_update(ScalarUpdate::new(
                    timestamp_ns,
                    instrument.clone(),
                    key,
                    value,
                ))]
            }
            WireUpdate::Flat(FlatUpdate::Status | FlatUpdate::RowBoundary) => Vec::new(),
            WireUpdate::Legacy(value) => {
                if update_type(&value)? == "bookdelta" {
                    pending_book_updates.push(book_update_from_value(&value, timestamp_ns)?);
                    continue;
                }
                let mut legacy = parse_normalized_update(&value, instrument.clone(), timestamp_ns)?;
                if seq_gated {
                    let trade_seq = value
                        .get("trade_id")
                        .and_then(JsonValue::as_str)
                        .and_then(crate::atlas::parse_trade_core_seq);
                    for u in &mut legacy {
                        if u.header.source_sequence.is_none() {
                            u.header.source_sequence = trade_seq.or(envelope_source_sequence);
                        }
                        if u.header.venue_timestamp_ns.is_none() {
                            u.header.venue_timestamp_ns = venue_ts_ns;
                        }
                    }
                }
                legacy
            }
        };
        flush_pending_book_updates(
            &mut parsed_updates,
            &mut pending_book_updates,
            instrument.clone(),
            timestamp_ns,
            seq_gated.then_some((envelope_source_sequence, venue_ts_ns)),
        );
        if onchain {
            // An on-chain recorder publishes whole updates stamped with block
            // time; move them onto the envelope's.
            for update in &mut normalized {
                update.set_timestamp(timestamp_ns);
            }
        }
        // RowBoundary and status markers disappear during normalization.
        // Finish their preceding message before losing that boundary.
        if lighter && normalized.is_empty() {
            order_lighter_trades(&mut parsed_updates[batch_start..]);
            batch_start = parsed_updates.len();
        }
        parsed_updates.extend(normalized);
    }
    flush_pending_book_updates(
        &mut parsed_updates,
        &mut pending_book_updates,
        instrument.clone(),
        timestamp_ns,
        seq_gated.then_some((envelope_source_sequence, venue_ts_ns)),
    );
    if lighter {
        order_lighter_trades(&mut parsed_updates[batch_start..]);
    }
    Ok(parsed_updates)
}

fn order_lighter_trades(updates: &mut [MarketDataUpdate]) {
    crate::level_events::order_lighter_trades(updates, |update| match &update.payload {
        monte_feed::MarketDataUpdatePayload::PublicTrade(
            monte_feed::PublicTradeUpdate::Lighter(trade),
        ) => trade.trade_id,
        _ => None,
    });
}

fn flat_levels(levels: Vec<FlatLevel>) -> Vec<FeedBookLevel> {
    levels
        .into_iter()
        .map(|level| {
            // `FlatUpdate` only takes an `order_count` that fits.
            let order_count = level.order_count.map(|count| count as u32);
            FeedBookLevel::aggregate(level.price, level.quantity).with_order_count(order_count)
        })
        .collect()
}

fn flush_pending_book_updates(
    parsed_updates: &mut Vec<MarketDataUpdate>,
    pending_book_updates: &mut Vec<BookUpdate>,
    instrument: InstrumentId,
    timestamp_ns: Timestamp,
    seq_meta: Option<(Option<u64>, Option<Timestamp>)>,
) {
    if pending_book_updates.is_empty() {
        return;
    }
    let mut update = MarketDataUpdate::multi_level_book_update(
        instrument,
        MultiLevelBookUpdate::new(timestamp_ns, std::mem::take(pending_book_updates)),
    );
    if let Some((source_sequence, venue_timestamp_ns)) = seq_meta {
        update.header.source_sequence = source_sequence;
        update.header.venue_timestamp_ns = venue_timestamp_ns;
    }
    parsed_updates.push(update);
}

fn parse_normalized_update(
    value: &JsonValue,
    instrument: InstrumentId,
    timestamp_ns: Timestamp,
) -> Result<Vec<MarketDataUpdate>> {
    let update_type = update_type(value)?;
    match update_type.as_str() {
        "marketdataupdate" => {
            let update = field(value, &["update"])
                .ok_or_else(|| anyhow!("MarketDataUpdate is missing its update"))?;
            Ok(vec![
                MarketDataUpdate::deserialize(update).context("invalid MarketDataUpdate")?,
            ])
        }
        "booksnapshot" => {
            let bids = book_levels(value, &["bids"])?;
            let asks = book_levels(value, &["asks"])?;
            Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                timestamp_ns,
                instrument,
                bids,
                asks,
            ))])
        }
        "bookdelta" => {
            let update = book_update_from_value(value, timestamp_ns)?;
            Ok(vec![MarketDataUpdate::book_update(instrument, update)])
        }
        "trade" => {
            let update = TradeUpdate::new(
                timestamp_ns,
                side_from_value(value, &["side", "trade_side", "tradeSide"])?,
                required_f64(value, &["price"])?,
                required_f64(value, &["quantity", "qty", "size"])?,
            );
            Ok(vec![MarketDataUpdate::trade_update(instrument, update)])
        }
        "scalar" => {
            let key = required_string(value, &["key"])?;
            let scalar_value = match value.get("value") {
                None | Some(JsonValue::Null) => None,
                Some(_) => optional_f64(value, &["value"])?.filter(|v| v.is_finite()),
            };
            Ok(vec![MarketDataUpdate::scalar_update(ScalarUpdate::new(
                timestamp_ns,
                instrument,
                key,
                scalar_value,
            ))])
        }
        "status" | "rowboundary" => Ok(Vec::new()),
        other => bail!("unsupported normalized update type {other}"),
    }
}

fn update_type(value: &JsonValue) -> Result<String> {
    let raw = string_field(value, &["type", "kind", "update_type", "packet_type"])
        .ok_or_else(|| anyhow!("normalized update is missing type"))?;
    Ok(normalized_token(&raw))
}

fn normalized_token(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn book_update_from_value(value: &JsonValue, timestamp_ns: Timestamp) -> Result<BookUpdate> {
    let qty_before = optional_f64(value, &["qty_before", "qtyBefore"])?.unwrap_or(0.0);
    ensure!(
        qty_before.is_finite(),
        "numeric field qty_before/qtyBefore must be finite"
    );
    let mut update = BookUpdate::new(
        timestamp_ns,
        side_from_value(value, &["side"])?,
        required_f64(value, &["price"])?,
        qty_before,
        required_f64(value, &["qty_after", "qtyAfter", "quantity", "qty", "size"])?,
    );
    if let Some(level) = optional_u64(value, &["level"])? {
        update = update.with_level(level as usize);
    }
    Ok(update)
}

fn book_levels(value: &JsonValue, keys: &[&str]) -> Result<Vec<FeedBookLevel>> {
    let levels = field(value, keys)
        .and_then(JsonValue::as_array)
        .ok_or_else(|| anyhow!("book snapshot is missing {} levels", keys.join("/")))?;
    levels
        .iter()
        .map(|level| {
            let price = required_f64(level, &["price", "px"])?;
            let quantity = required_f64(level, &["quantity", "qty", "size"])?;
            if let Some(orders) = level.get("orders").and_then(JsonValue::as_array) {
                let orders = orders
                    .iter()
                    .map(|o| {
                        let mut order = monte_feed::BookOrder::new(
                            required_string(o, &["order_id"])?,
                            required_f64(o, &["quantity"])?,
                        );
                        order.queue_sequence = o.get("queue_sequence").and_then(JsonValue::as_u64);
                        Ok(order)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(FeedBookLevel::new(price, orders))
            } else {
                let order_count = level
                    .get("order_count")
                    .and_then(JsonValue::as_u64)
                    .map(u32::try_from)
                    .transpose()
                    .context("book level order_count out of range")?;
                Ok(FeedBookLevel::aggregate(price, quantity).with_order_count(order_count))
            }
        })
        .collect()
}

pub(crate) fn canonical_instrument(exchange: &str, instrument: &str) -> String {
    let id = crate::live_publish::envelope_instrument_id(exchange, instrument);
    monte_core::canonical_id(&id).into_owned()
}

fn required_string(value: &JsonValue, keys: &[&str]) -> Result<String> {
    string_field(value, keys).ok_or_else(|| anyhow!("missing string field {}", keys.join("/")))
}

fn string_field(value: &JsonValue, keys: &[&str]) -> Option<String> {
    field(value, keys).and_then(|item| match item {
        JsonValue::String(value) => Some(value.clone()),
        JsonValue::Number(value) => Some(value.to_string()),
        _ => None,
    })
}

fn required_f64(value: &JsonValue, keys: &[&str]) -> Result<f64> {
    let parsed = optional_f64(value, keys)?
        .ok_or_else(|| anyhow!("missing numeric field {}", keys.join("/")))?;
    ensure!(
        parsed.is_finite(),
        "numeric field {} must be finite",
        keys.join("/")
    );
    Ok(parsed)
}

fn optional_f64(value: &JsonValue, keys: &[&str]) -> Result<Option<f64>> {
    field(value, keys)
        .map(|item| match item {
            JsonValue::Number(value) => value
                .as_f64()
                .ok_or_else(|| anyhow!("numeric field {} is not an f64", keys.join("/"))),
            JsonValue::String(value) => value
                .parse::<f64>()
                .with_context(|| format!("invalid numeric field {}={value}", keys.join("/"))),
            _ => bail!("field {} must be numeric", keys.join("/")),
        })
        .transpose()
}

fn optional_u64(value: &JsonValue, keys: &[&str]) -> Result<Option<u64>> {
    field(value, keys)
        .map(|item| match item {
            JsonValue::Number(value) => value
                .as_u64()
                .ok_or_else(|| anyhow!("numeric field {} is not a u64", keys.join("/"))),
            JsonValue::String(value) => value
                .parse::<u64>()
                .with_context(|| format!("invalid u64 field {}={value}", keys.join("/"))),
            _ => bail!("field {} must be an unsigned integer", keys.join("/")),
        })
        .transpose()
}

fn side_from_value(value: &JsonValue, keys: &[&str]) -> Result<Side> {
    optional_side(value, keys)?.ok_or_else(|| anyhow!("missing side field {}", keys.join("/")))
}

fn optional_side(value: &JsonValue, keys: &[&str]) -> Result<Option<Side>> {
    string_field(value, keys)
        .map(|side| match normalized_token(&side).as_str() {
            "buy" | "bid" | "b" => Ok(Side::Buy),
            "sell" | "ask" | "a" => Ok(Side::Sell),
            _ => bail!("invalid side {side}"),
        })
        .transpose()
}

fn field<'a>(value: &'a JsonValue, keys: &[&str]) -> Option<&'a JsonValue> {
    keys.iter().find_map(|key| value.get(*key))
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

/// On Linux hosts with global `net.core.busy_poll` / `net.core.busy_read`,
/// every new TCP socket inherits that busy-poll budget. Loopback sockets have
/// no NIC RX NAPI queue, so `poll()` just spins in kernel `do_poll` doing
/// nothing and starves co-pinned worker threads (such as order-entry workers).
/// Explicitly clearing `SO_BUSY_POLL` to `0` on loopback sockets avoids that
/// wasted spin while leaving non-loopback sockets untouched.
#[cfg(target_os = "linux")]
pub(crate) fn disable_loopback_busy_poll(stream: &TcpStream) {
    use std::os::fd::AsRawFd;

    if !stream.peer_addr().is_ok_and(|addr| addr.ip().is_loopback()) {
        return;
    }
    let zero: libc::c_int = 0;
    // SAFETY: `setsockopt` with a valid `c_int` value on the socket owned by
    // `stream`. Failures are non-fatal and leave kernel defaults in place.
    unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            (&zero as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn disable_loopback_busy_poll(_stream: &TcpStream) {}

#[cfg(test)]
mod answer_server_tests {
    use super::*;
    use std::net::TcpListener;

    fn connected() -> (BufReader<TcpStream>, TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let writer = client.try_clone().unwrap();
        (BufReader::new(client), writer, server)
    }

    fn settle() {
        std::thread::sleep(Duration::from_millis(50));
    }

    #[test]
    fn each_ping_gets_a_pong_and_nothing_blocks() {
        let (mut reader, mut writer, mut server) = connected();
        // Nothing sent: returns at once.
        answer_server(&mut reader, &mut writer).unwrap();

        server
            .write_all(b"INFO {}\r\nPONG\r\n+OK\r\nPING\r\nPING\r\n")
            .unwrap();
        settle();
        answer_server(&mut reader, &mut writer).unwrap();
        let mut answers = [0_u8; 12];
        server.read_exact(&mut answers).unwrap();
        assert_eq!(&answers, b"PONG\r\nPONG\r\n");
    }

    /// A publisher denied a subject gets a violation per publish. Skipping
    /// them answers everything else the server sent, pings included, and
    /// keeps the connection; any other error still ends it.
    #[test]
    fn a_publisher_skips_denials_and_still_answers_pings() {
        let (mut reader, mut writer, mut server) = connected();
        let mut burst = Vec::new();
        for _ in 0..50 {
            burst.extend_from_slice(
                b"-ERR 'Permissions Violation for Publish to \"md.okx.x.default\"'\r\n",
            );
        }
        burst.extend_from_slice(b"PING\r\n");
        server.write_all(&burst).unwrap();
        settle();
        let mut denials = PermissionDenials::default();
        answer_server_skipping_denials(&mut reader, &mut writer, &mut denials, "test").unwrap();
        let mut reply = [0_u8; 6];
        server.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"PONG\r\n");

        server
            .write_all(b"-ERR 'Authorization Violation'\r\n")
            .unwrap();
        settle();
        assert!(
            answer_server_skipping_denials(&mut reader, &mut writer, &mut denials, "test").is_err()
        );
    }

    #[test]
    fn a_server_error_or_close_is_an_error() {
        let (mut reader, mut writer, mut server) = connected();
        server.write_all(b"-ERR 'Stale Connection'\r\n").unwrap();
        settle();
        let error = answer_server(&mut reader, &mut writer).unwrap_err();
        assert!(error.to_string().contains("Stale Connection"), "{error}");

        let (mut reader, mut writer, server) = connected();
        drop(server);
        settle();
        let error = answer_server(&mut reader, &mut writer).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    fn with_split_line(
        prefix: &[u8],
        suffix: &[u8],
        check: impl FnOnce(&mut BufReader<TcpStream>),
    ) {
        let (mut reader, _, mut server) = connected();
        server.write_all(prefix).unwrap();
        reader.fill_buf().unwrap();
        reader.get_ref().set_nonblocking(true).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(20));
                server.write_all(suffix).unwrap();
            });
            check(&mut reader);
        });
    }

    #[test]
    fn answer_server_handles_split_ping_on_nonblocking_socket() {
        with_split_line(b"PI", b"NG\r\n", |reader| {
            let mut replies = Vec::new();
            answer_server(reader, &mut replies).unwrap();
            assert_eq!(replies, b"PONG\r\n");
        });
    }

    #[test]
    fn nonblocking_line_preserves_split_utf8() {
        with_split_line(
            b"INFO {\"server_name\":\"caf\xc3",
            b"\xa9\"}\r\n",
            |reader| {
                let line = read_line_waiting(reader, ANSWER_SERVER_READ_TIMEOUT).unwrap();
                assert_eq!(line, "INFO {\"server_name\":\"café\"}\r\n");
            },
        );
    }

    #[test]
    fn stalled_nonblocking_line_times_out() {
        let (mut reader, _, mut server) = connected();
        server.write_all(b"PI").unwrap();
        reader.fill_buf().unwrap();
        reader.get_ref().set_nonblocking(true).unwrap();
        let error = read_line_waiting(&mut reader, Duration::from_millis(20)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    }

    #[test]
    fn blocking_read_timeout_is_not_retried() {
        let (mut reader, _, mut server) = connected();
        server.write_all(b"PI").unwrap();
        reader.fill_buf().unwrap();
        reader
            .get_ref()
            .set_read_timeout(Some(Duration::from_millis(20)))
            .unwrap();
        let start = Instant::now();
        let error = answer_server(&mut reader, &mut Vec::new()).unwrap_err();
        assert!(is_timeout_error(&error));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn disable_loopback_busy_poll_clears_socket_option() {
        use std::os::fd::AsRawFd;

        let (_reader, writer, _server) = connected();
        disable_loopback_busy_poll(&writer);
        let mut val: libc::c_int = -1;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: `getsockopt` writes a single `c_int` into `val`.
        let rc = unsafe {
            libc::getsockopt(
                writer.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_BUSY_POLL,
                (&mut val as *mut libc::c_int).cast(),
                &mut len,
            )
        };
        if rc == 0 {
            assert_eq!(val, 0);
        }
    }
}

#[cfg(test)]
mod busy_poll_tests {
    use super::*;
    use std::net::TcpListener;

    fn connected() -> (NatsClient, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let client = NatsClient {
            reader: BufReader::new(stream.try_clone().unwrap()),
            writer: stream,
            pending_line: String::new(),
            payload_read_timeout: DEFAULT_PAYLOAD_READ_TIMEOUT,
            current_read_timeout: None,
        };
        (client, server)
    }

    fn poll(client: &mut NatsClient) -> Result<Option<NatsMessage>> {
        client.next_message_busy_poll(Instant::now() + Duration::from_secs(5))
    }

    /// An eventfd standing in for another thread's work.
    #[cfg(target_os = "linux")]
    struct EventFd(std::os::fd::RawFd);

    #[cfg(target_os = "linux")]
    impl EventFd {
        fn new() -> Self {
            // SAFETY: no pointers; the fd is closed on drop.
            Self(unsafe { libc::eventfd(0, libc::EFD_NONBLOCK) })
        }
        fn signal(&self) {
            let one: u64 = 1;
            // SAFETY: writes a live u64 to the eventfd this value owns.
            unsafe { libc::write(self.0, (&raw const one).cast(), 8) };
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for EventFd {
        fn drop(&mut self) {
            // SAFETY: closes the fd this value owns, once.
            unsafe { libc::close(self.0) };
        }
    }

    /// Another thread's work ends the wait at once, before any message, and
    /// goes first when a message is waiting too.
    #[cfg(target_os = "linux")]
    #[test]
    fn waiting_ends_for_other_work_without_a_message() {
        let (mut client, mut server) = connected();
        let other = EventFd::new();
        let start = Instant::now();
        assert_eq!(
            client
                .wait_readable_or(other.0, Duration::from_millis(20))
                .unwrap(),
            Readiness::Timeout
        );
        assert!(start.elapsed() >= Duration::from_millis(20));

        let signal = EventFd(other.0);
        let waker = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            signal.signal();
            std::mem::forget(signal);
        });
        let start = Instant::now();
        assert_eq!(
            client
                .wait_readable_or(other.0, Duration::from_secs(5))
                .unwrap(),
            Readiness::Other
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        waker.join().unwrap();

        server.write_all(b"MSG md.a 1 5\r\nhello\r\n").unwrap();
        // Both ready: the other work first.
        assert_eq!(
            client
                .wait_readable_or(other.0, Duration::from_secs(5))
                .unwrap(),
            Readiness::Other
        );
    }

    /// A message arriving ends the wait, and one already buffered is ready
    /// without touching the socket.
    #[cfg(target_os = "linux")]
    #[test]
    fn waiting_ends_for_a_message() {
        let (mut client, mut server) = connected();
        let other = EventFd::new();
        server
            .write_all(b"MSG md.a 1 5\r\nhello\r\nMSG md.b 1 5\r\nworld\r\n")
            .unwrap();
        assert_eq!(
            client
                .wait_readable_or(other.0, Duration::from_secs(5))
                .unwrap(),
            Readiness::Connection
        );
        let first = client
            .next_message_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert_eq!(first.subject, "md.a");
        // The second message is already in the client's buffer.
        assert_eq!(
            client
                .wait_readable_or(other.0, Duration::from_secs(5))
                .unwrap(),
            Readiness::Connection
        );
        let second = client
            .next_message_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert_eq!(second.subject, "md.b");
    }

    /// Spinning stops as soon as other work turns up.
    #[test]
    fn busy_polling_stops_for_other_work() {
        let (mut client, _server) = connected();
        let start = Instant::now();
        let mut checks = 0;
        let message = client
            .next_message_busy_poll_until(start + Duration::from_secs(5), || {
                checks += 1;
                checks > 3
            })
            .unwrap();
        assert_eq!(message, None);
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn nothing_sent_returns_none_at_the_deadline() {
        let (mut client, _server) = connected();
        let start = Instant::now();
        let message = client
            .next_message_busy_poll(start + Duration::from_millis(20))
            .unwrap();
        assert_eq!(message, None);
        assert!(start.elapsed() >= Duration::from_millis(20));
    }

    #[test]
    fn a_ping_is_answered_and_the_next_message_returned() {
        let (mut client, mut server) = connected();
        server.write_all(b"PING\r\n").unwrap();
        let sender = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            server.write_all(b"MSG md.a 1 5\r\nhello\r\n").unwrap();
            let mut pong = [0_u8; 6];
            server.read_exact(&mut pong).unwrap();
            pong
        });
        let message = poll(&mut client).unwrap().unwrap();
        assert_eq!(message.subject, "md.a");
        assert_eq!(message.payload, b"hello");
        assert_eq!(&sender.join().unwrap(), b"PONG\r\n");
    }

    #[test]
    fn a_message_split_across_writes_arrives_whole() {
        let (mut client, mut server) = connected();
        server.write_all(b"MSG md.a 1 11\r\nhel").unwrap();
        let sender = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            server.write_all(b"lo world\r\n").unwrap();
            server
        });
        let message = poll(&mut client).unwrap().unwrap();
        assert_eq!(message.payload, b"hello world");
        drop(sender.join().unwrap());

        let (mut client, mut server) = connected();
        server.write_all(b"MSG md.a").unwrap();
        let sender = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            server.write_all(b" 1 2\r\nok\r\n").unwrap();
            server
        });
        let message = poll(&mut client).unwrap().unwrap();
        assert_eq!(message.payload, b"ok");
        drop(sender.join().unwrap());
    }

    #[test]
    fn a_closed_connection_is_an_error() {
        let (mut client, server) = connected();
        drop(server);
        let error = poll(&mut client).unwrap_err();
        assert!(error.to_string().contains("closed"), "{error:#}");
    }

    /// A permissions violation comes back as its own typed error, naming the
    /// subject, with the connection still readable after it; any other
    /// server error stays a plain one.
    #[test]
    fn a_permissions_violation_is_a_typed_error_and_the_connection_reads_on() {
        let (mut client, mut server) = connected();
        server
            .write_all(
                b"-ERR 'Permissions Violation for Subscription to \"md.okx.x.default\"'\r\n\
                  MSG md.a 1 2\r\nhi\r\n",
            )
            .unwrap();
        let error = poll(&mut client).unwrap_err();
        let violation = PermissionsViolation::find(&error).expect("typed");
        assert_eq!(violation.subject(), Some("md.okx.x.default"));
        assert_eq!(poll(&mut client).unwrap().unwrap().payload, b"hi");

        server.write_all(b"-ERR 'Stale Connection'\r\n").unwrap();
        let error = poll(&mut client).unwrap_err();
        assert!(PermissionsViolation::find(&error).is_none());
        assert!(error.to_string().contains("Stale Connection"), "{error:#}");
    }

    #[test]
    fn buffered_messages_avoid_timeout_switches_and_reuse_line_buffer() {
        let (mut client, mut server) = connected();
        let idle = Duration::from_millis(50);
        // Send two complete messages together so both land in BufReader's buffer.
        server
            .write_all(b"MSG md.a 1 5\r\nhello\r\nMSG md.b 2 _INBOX.1 5\r\nworld\r\n")
            .unwrap();

        let first = client.next_message_timeout(idle).unwrap().unwrap();
        assert_eq!(first.subject, "md.a");
        assert_eq!(first.subscription_id, 1);
        assert_eq!(first.reply, None);
        assert_eq!(first.payload, b"hello");
        // Both payload and terminator were already buffered, so timeout stayed at `idle`.
        assert_eq!(client.current_read_timeout, Some(Some(idle)));
        let cap_after_first = client.pending_line.capacity();
        assert!(cap_after_first > 0);

        let second = client.next_message_timeout(idle).unwrap().unwrap();
        assert_eq!(second.subject, "md.b");
        assert_eq!(second.subscription_id, 2);
        assert_eq!(second.reply.as_deref(), Some("_INBOX.1"));
        assert_eq!(second.payload, b"world");
        assert_eq!(client.current_read_timeout, Some(Some(idle)));
        assert!(client.pending_line.capacity() >= cap_after_first);
        assert!(client.pending_line.is_empty());

        // A split payload switches to payload_read_timeout, then switches back
        // once the buffer is drained.
        server.write_all(b"MSG md.c 3 6\r\nab").unwrap();
        let sender = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            server.write_all(b"cdef\r\n").unwrap();
            server
        });
        let third = client
            .next_message_timeout(BUSY_POLL_READ_TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(third.payload, b"abcdef");
        assert_eq!(
            client.current_read_timeout,
            Some(Some(client.payload_read_timeout))
        );
        let _server = sender.join().unwrap();

        // Next read with an empty buffer switches back to the requested idle timeout.
        let none = client
            .next_message_timeout(Duration::from_millis(5))
            .unwrap();
        assert_eq!(none, None);
        assert_eq!(
            client.current_read_timeout,
            Some(Some(Duration::from_millis(5)))
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A symbol may hold a dot: a Hyperliquid builder-dex perp's envelope
    /// names `XYZ.ANTUSDCP` under `HYPERLIQUID`, and must not be taken for a
    /// full instrument ID.
    #[test]
    fn a_dotted_symbol_gets_its_venue() {
        for (exchange, instrument, id) in [
            ("HYPERLIQUID", "XYZ.ANTUSDCP", "HYPERLIQUID.XYZ.ANTUSDCP"),
            (
                "HYPERLIQUID",
                "HYPERLIQUID.XYZ.ANTUSDCP",
                "HYPERLIQUID.XYZ.ANTUSDCP",
            ),
            ("hyperliquid", "MONUSDCP", "HYPERLIQUID.MONUSDCP"),
            ("OKX", "OKX.BTCUSDT", "OKX.BTCUSDT"),
            ("KURU", "MONUSDC", "KURU1.MONUSDC"),
        ] {
            assert_eq!(
                canonical_instrument(exchange, instrument),
                id,
                "{instrument}"
            );
        }
        let payload = json!({
            "schema_version": 1, "exchange": "HYPERLIQUID", "instrument": "XYZ.ANTUSDCP",
            "channel": "default", "publisher_sequence": 1, "publisher_session_id": "s",
            "packet_type": "Data", "event_ts_ns": 1_u64, "received_ts_ns": 1_u64, "updates": []
        });
        assert_eq!(
            envelope_instrument(payload.to_string().as_bytes()).unwrap(),
            Some(InstrumentId::from("HYPERLIQUID.XYZ.ANTUSDCP"))
        );
    }

    /// Flat book deltas, trades, and book snapshots in exactly the shape the
    /// exchange recorders send, and spellings next to it that only the
    /// field-by-field parser takes.
    const FLAT_AND_NEAR_FLAT_UPDATES: &[&str] = &[
        r#"{"price":60338.51,"qty_after":0.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"type":"BookDelta","side":"SELL","price":1,"qty_after":2,"qty_before":3,"level":4}"#,
        r#"{"price":1.5,"qty_after":2.5,"side":"b","type":"bookdelta"}"#,
        r#"{"price":60275.05,"quantity":0.00335135,"side":"sell","trade_id":"1142120281","type":"Trade"}"#,
        r#"{"price":2.0,"quantity":1e-05,"side":"Bid","type":"TRADE"}"#,
        r#"{"asks":[{"price":1.02,"quantity":11.0}],"bids":[{"price":1.01,"quantity":10.0,"order_count":3}],"type":"BookSnapshot"}"#,
        r#"{"asks":[],"bids":[{"price":1.01,"quantity":10.0}],"type":"BookSnapshot"}"#,
        // A repeated key keeps its last value on either path.
        r#"{"price":1.0,"price":3.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","side":"sell","type":"BookDelta"}"#,
        // Field-by-field only:
        r#"{"price":1.0,"qtyAfter":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":"1.0","qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"qty_before":null,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"level":"3","side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"level":1.5,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"quantity":9.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"book_delta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"B-U-Y","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"hold","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","kind":"Trade","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","venue":"x","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#,
        r#"{"price":1.0,"qty":2.0,"side":"buy","type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"trade_side":"buy","type":"Trade"}"#,
        r#"{"price":1.0,"quantity":2.0,"side":"buy","level":1,"type":"Trade"}"#,
        r#"{"price":1.0,"quantity":null,"side":"buy","type":"Trade"}"#,
        r#"{"asks":[{"px":1.02,"quantity":11.0}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"price":1.02,"quantity":11.0,"order_count":null}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"price":1.02,"quantity":11.0,"order_count":"2"}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"price":1.02,"quantity":11.0,"order_count":4294967296}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[{"price":1.02,"quantity":11.0,"orders":[{"order_id":"o","quantity":11.0}]}],"bids":[],"type":"BookSnapshot"}"#,
        r#"{"asks":[],"bids":[],"recorder":true,"type":"BookSnapshot"}"#,
        r#"{"asks":[],"bids":[],"recorder":"yes","type":"BookSnapshot"}"#,
        r#"{"asks":[],"type":"BookSnapshot"}"#,
        r#"{"type":"Status"}"#,
        r#"{"type":"RowBoundary"}"#,
        r#"{"type":"row_boundary"}"#,
    ];

    fn envelope_with_updates(updates: &[String]) -> String {
        format!(
            r#"{{"exchange":"OKX","instrument":"BTCUSDT","publisher_sequence":1,"received_ts_ns":5,"updates":[{}]}}"#,
            updates.join(",")
        )
    }

    /// The same update with a field no shape allows, which sends it down the
    /// field-by-field path; that parser ignores the field.
    fn forced_field_by_field(update: &str) -> String {
        format!(r#"{{"zz_force_field_by_field":0,{}"#, &update[1..])
    }

    /// The typed flat path and the field-by-field parser agree on every
    /// update, alone and mixed into one envelope: the same packet, or both an
    /// error.
    #[test]
    fn flat_updates_parse_as_the_field_by_field_parser_does() {
        let mut parsed_together = Vec::new();
        for update in FLAT_AND_NEAR_FLAT_UPDATES {
            let direct =
                parse_market_data_envelope(envelope_with_updates(&[update.to_string()]).as_bytes());
            let forced = parse_market_data_envelope(
                envelope_with_updates(&[forced_field_by_field(update)]).as_bytes(),
            );
            match (direct, forced) {
                (Ok(direct), Ok(forced)) => {
                    let (direct, forced) = (direct.unwrap(), forced.unwrap());
                    assert_eq!(direct.packet, forced.packet, "{update}");
                    if direct.packet.is_some() {
                        parsed_together.push(update.to_string());
                    }
                }
                (Err(_), Err(_)) => {}
                (direct, forced) => panic!(
                    "{update}: flat path {:?}, field-by-field {:?}",
                    direct.map(|parsed| parsed.map(|parsed| parsed.packet)),
                    forced.map(|parsed| parsed.map(|parsed| parsed.packet)),
                ),
            }
        }
        assert!(parsed_together.len() > 20, "{}", parsed_together.len());
        let forced: Vec<_> = parsed_together
            .iter()
            .map(|update| forced_field_by_field(update))
            .collect();
        let direct = parse_market_data_envelope(envelope_with_updates(&parsed_together).as_bytes())
            .unwrap()
            .unwrap();
        let forced = parse_market_data_envelope(envelope_with_updates(&forced).as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(direct.packet, forced.packet);
    }

    /// Consecutive flat deltas merge into one update, around a snapshot and a
    /// trade.
    #[test]
    fn flat_updates_merge_deltas() {
        let updates = [
            r#"{"price":1.0,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#.to_owned(),
            r#"{"price":1.1,"qty_after":3.0,"side":"sell","type":"BookDelta"}"#.to_owned(),
            r#"{"asks":[],"bids":[{"price":1.0,"quantity":2.0}],"type":"BookSnapshot"}"#.to_owned(),
            r#"{"price":1.0,"quantity":0.5,"side":"sell","trade_id":"7","type":"Trade"}"#
                .to_owned(),
        ];
        let packet = parse_market_data_envelope(envelope_with_updates(&updates).as_bytes())
            .unwrap()
            .unwrap()
            .packet
            .unwrap();
        let updates = packet.updates();
        assert_eq!(updates.len(), 3);
        assert!(updates[1].as_book_snapshot().is_some());
        assert_eq!(packet.instrument().as_str(), "OKX.BTCUSDT");
    }

    fn trade_update_value() -> JsonValue {
        serde_json::to_value(MarketDataUpdate::trade_update(
            "OKX.BTCUSDT",
            TradeUpdate::new(5, Side::Buy, 100.0, 2.0),
        ))
        .unwrap()
    }

    /// The typed header takes integers as decimal strings too.
    #[test]
    fn parses_a_header_with_string_integers() {
        let payload = json!({
            "exchange": "OKX", "instrument": "BTCUSDT", "feed_id": "feed",
            "publisher_sequence": "9", "publisher_session_id": "s",
            "received_ts_ns": "1780000000000000100", "event_ts_ns": 1780000000000000000_u64,
            "updates": [{"type": "MarketDataUpdate", "update": trade_update_value()}]
        });
        let parsed = parse_venue_envelope(payload.to_string().as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(parsed.meta.feed_id, "feed");
        assert_eq!(parsed.meta.channel, "default");
        assert_eq!(parsed.meta.publisher_sequence, Some(9));
        assert_eq!(parsed.meta.publisher_session_id.as_deref(), Some("s"));
        assert_eq!(parsed.meta.received_ts_ns, Some(1780000000000000100));
        assert_eq!(parsed.meta.event_ts_ns, Some(1780000000000000000));
        assert_eq!(parsed.packet.unwrap().len(), 1);
    }

    /// A `MarketDataUpdate` whose `type` is not its first key misses the fast
    /// path but must parse the same through the legacy one, and either way
    /// keeps its place among the envelope's other updates.
    #[test]
    fn a_market_data_update_parses_whatever_its_key_order() {
        let fast = json!({"type": "MarketDataUpdate", "update": trade_update_value()});
        let reordered = format!(
            r#"{{"update":{},"type":"MarketDataUpdate"}}"#,
            trade_update_value()
        );
        let payload = format!(
            r#"{{"exchange":"OKX","instrument":"BTCUSDT","received_ts_ns":5,"updates":[{fast},{{"type":"BookDelta","side":"buy","price":1.0,"qty_after":2.0}},{reordered}]}}"#
        );
        let packet = parse_venue_envelope(payload.as_bytes())
            .unwrap()
            .unwrap()
            .packet
            .unwrap();
        let updates = packet.updates();
        assert_eq!(updates.len(), 3);
        assert_eq!(updates[0], updates[2]);
        assert!(updates[1].as_trade_update().is_none());
    }

    #[test]
    fn rejects_mixed_time_updates_before_building_packets() {
        let payload = json!({
            "exchange": "OKX", "instrument": "BTCUSDT", "received_ts_ns": 6,
            "updates": [
                {"type": "MarketDataUpdate", "update": trade_update_value()},
                {"type": "BookDelta", "side": "buy", "price": 1.0, "qty_after": 2.0}
            ]
        });
        assert!(parse_venue_envelope(payload.to_string().as_bytes()).is_err());
    }

    #[test]
    fn a_heartbeat_needs_no_header() {
        for payload in [
            r#"{"packet_type":"Heartbeat"}"#,
            r#"{"packet_type":"heartbeat"}"#,
        ] {
            assert!(parse_venue_envelope(payload.as_bytes()).unwrap().is_none());
            assert!(envelope_instrument(payload.as_bytes()).unwrap().is_none());
        }
    }

    #[test]
    fn rejects_malformed_envelopes() {
        for payload in [
            r#"{"exchange":"OKX","instrument":"BTCUSDT"}"#,
            r#"{"instrument":"BTCUSDT","updates":[]}"#,
            r#"{"exchange":"OKX","instrument":"BTCUSDT","received_ts_ns":null,"updates":[]}"#,
            r#"{"exchange":"OKX","instrument":"BTCUSDT","received_ts_ns":-1,"updates":[]}"#,
            r#"{"exchange":"OKX","instrument":"BTCUSDT","updates":[{"type":"MarketDataUpdate"}]}"#,
            r#"{"exchange":"OKX","instrument":"BTCUSDT","updates":[{"type":"Nope"}]}"#,
            r#"{"exchange":"OKX","instrument":"BTCUSDT","updates":[1]}"#,
            "not json",
        ] {
            assert!(
                parse_venue_envelope(payload.as_bytes()).is_err(),
                "{payload}"
            );
        }
    }

    #[test]
    fn subject_matches_follows_nats_wildcards() {
        let subject = "md.kuru2.monusdc.proposed";
        for pattern in [subject, "md.*.*.*", "md.kuru2.*.proposed", "md.>", ">"] {
            assert!(subject_matches(pattern, subject), "{pattern}");
        }
        for pattern in [
            "md.kuru2.monusdc.default",
            "md.*.*",
            "md.*.*.*.*",
            "md.kuru2.monusdc.proposed.>",
            "md.kuru.*.*",
        ] {
            assert!(!subject_matches(pattern, subject), "{pattern}");
        }
    }

    #[test]
    fn only_onchain_instruments_publish_proposed() {
        assert_eq!(
            live_channels(&InstrumentId::from("KURU2.MONUSDC")),
            [DEFAULT_CHANNEL, PROPOSED_CHANNEL]
        );
        assert_eq!(
            live_channels(&InstrumentId::from("BINANCE.BTCUSDTP")),
            [DEFAULT_CHANNEL]
        );
    }

    #[test]
    fn builds_subject_from_strategy_instrument() {
        assert_eq!(
            market_data_subject_for_instrument(&InstrumentId::from("OKX.XAUUSDTP"), "default"),
            "md.okx.xauusdtp.default"
        );
    }

    #[test]
    fn parses_nats_msg_headers() {
        let four = parse_msg_header("MSG md.binance.btcusdtp.default 7 128")
            .unwrap()
            .unwrap();
        assert_eq!(four.subject, "md.binance.btcusdtp.default");
        assert_eq!(four.subscription_id, 7);
        assert_eq!(four.reply, None);
        assert_eq!(four.size, 128);

        let five = parse_msg_header("MSG md.a 2 _INBOX.9 42").unwrap().unwrap();
        assert_eq!(five.subject, "md.a");
        assert_eq!(five.subscription_id, 2);
        assert_eq!(five.reply.as_deref(), Some("_INBOX.9"));
        assert_eq!(five.size, 42);

        assert!(parse_msg_header("PING").unwrap().is_none());
        assert!(parse_msg_header("MSGX a 1 2").unwrap().is_none());

        for bad in [
            "MSG",
            "MSG md.a 1",
            "MSG md.a 1 reply 5 extra",
            "MSG md.a notanumber 5",
            "MSG md.a 1 notanumber",
        ] {
            assert!(parse_msg_header(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn canonical_rejects_malformed_unknown_header_values_and_duplicate_keys_after_null() {
        let malformed = br#"{"schema_version":nope,"exchange":"BINANCE","instrument":"BTCUSDT","channel":"default","publisher_sequence":1,"publisher_session_id":"s","event_ts_ns":10,"received_ts_ns":10,"normalized_ts_ns":10,"published_ts_ns":10,"updates":[{"type":"RowBoundary"}]}"#;
        assert!(canonical::parse_envelope(malformed).is_none());
        assert!(parse_market_data_envelope(malformed).is_err());

        let dup_after_null = br#"{"exchange":"BINANCE","instrument":null,"instrument":"BTCUSDT","channel":"default","publisher_sequence":1,"publisher_session_id":"s","event_ts_ns":10,"received_ts_ns":10,"normalized_ts_ns":10,"published_ts_ns":10,"updates":[{"type":"RowBoundary"}]}"#;
        assert!(canonical::parse_envelope(dup_after_null).is_none());
        assert!(parse_market_data_envelope(dup_after_null).is_err());
    }

    #[test]
    fn connect_with_timeouts_allows_blocking_next_message_past_io_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .write_all(b"INFO {\"server_id\":\"test\"}\r\n")
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            // Read CONNECT, SUB, PING and reply PONG.
            loop {
                line.clear();
                let n = reader.read_line(&mut line).unwrap();
                if n == 0 {
                    return;
                }
                if line.starts_with("PING") {
                    stream.write_all(b"PONG\r\n").unwrap();
                    stream.flush().unwrap();
                    break;
                }
            }
            // Wait longer than client's 50ms io_timeout before sending a message.
            std::thread::sleep(Duration::from_millis(120));
            stream.write_all(b"MSG md.test 1 2\r\nok\r\n").unwrap();
            stream.flush().unwrap();
        });

        let mut client = NatsClient::connect_with_timeouts(
            &format!("nats://{addr}"),
            "test-client",
            &["md.test".to_owned()],
            Duration::from_secs(2),
            Duration::from_millis(50),
        )
        .unwrap();
        let msg = client.next_message().unwrap();
        assert_eq!(msg.subject, "md.test");
        assert_eq!(msg.payload, b"ok");
        server.join().unwrap();
    }

    #[test]
    fn rejects_non_finite_string_floats_except_scalar_coercion() {
        let trade_nan = serde_json::json!({
            "type": "trade",
            "side": "buy",
            "price": "NaN",
            "quantity": "1.0"
        });
        assert!(
            parse_normalized_update(&trade_nan, InstrumentId::from("EXT_TEST.BTC"), 100).is_err()
        );

        let delta_inf = serde_json::json!({
            "type": "book_delta",
            "side": "bid",
            "price": "100.0",
            "qty_before": "inf",
            "qty_after": "2.0"
        });
        assert!(
            parse_normalized_update(&delta_inf, InstrumentId::from("EXT_TEST.BTC"), 100).is_err()
        );

        let scalar_nan = serde_json::json!({
            "type": "scalar",
            "key": "alpha",
            "value": "NaN"
        });
        let updates =
            parse_normalized_update(&scalar_nan, InstrumentId::from("EXT_TEST.BTC"), 100).unwrap();
        assert_eq!(updates.len(), 1);
        let scalar = updates[0]
            .as_scalar_update()
            .expect("expected scalar update");
        assert_eq!(scalar.value, None);
    }

    fn auth_server(
        listener: std::net::TcpListener,
        info: &'static str,
        no_auth_user: bool,
    ) -> std::thread::JoinHandle<String> {
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut writer = stream.try_clone().unwrap();
            let mut reader = BufReader::new(stream);
            writer.write_all(info.as_bytes()).unwrap();
            let mut connect = String::new();
            if reader.read_line(&mut connect).unwrap_or(0) == 0 {
                return connect;
            }
            let anonymous = !connect.contains(r#""user""#) && !connect.contains("auth_token");
            if connect.contains(r#""user":"bot","pass":"pw""#) || (anonymous && no_auth_user) {
                writer.write_all(b"PONG\r\n").unwrap();
            } else {
                writer
                    .write_all(b"-ERR 'Authorization Violation'\r\n")
                    .unwrap();
            }
            let mut rest = String::new();
            while reader.read_line(&mut rest).is_ok_and(|read| read > 0) {}
            connect
        })
    }

    const AUTH_INFO: &str = "INFO {\"auth_required\":true}\r\n";

    fn fake_auth_server(
        info: &'static str,
        no_auth_user: bool,
    ) -> (String, std::thread::JoinHandle<String>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let host = listener.local_addr().unwrap().to_string();
        (host, auth_server(listener, info, no_auth_user))
    }

    #[test]
    fn a_client_authenticates_with_the_credentials_in_its_url() {
        let (host, server) = fake_auth_server(AUTH_INFO, false);
        let addr =
            crate::live_publish::nats_addr_from_url(&format!("nats://bot:pw@{host}")).unwrap();
        NatsClient::connect(&addr, "test", &[]).unwrap();
        let connect = server.join().unwrap();
        assert!(connect.contains(r#""user":"bot","pass":"pw""#), "{connect}");
    }

    #[test]
    fn wrong_credentials_fail_to_connect_without_printing_them() {
        let (host, server) = fake_auth_server(AUTH_INFO, false);
        let error = NatsClient::connect(&format!("bot:wrong-secret@{host}"), "t", &[])
            .err()
            .expect("rejected credentials fail the connect");
        let message = format!("{error:#}");
        assert!(
            message.contains("rejected this client's authentication"),
            "{message}"
        );
        assert!(!message.contains("wrong-secret"), "{message}");
        server.join().unwrap();
    }

    #[test]
    fn a_server_that_requires_auth_fails_a_client_without_credentials() {
        let (host, server) = fake_auth_server(AUTH_INFO, false);
        let error = NatsClient::connect(&host, "t", &[])
            .err()
            .expect("no credentials fail the connect");
        assert!(format!("{error:#}").contains("requires credentials"));
        drop(error);
        assert!(server.join().unwrap().starts_with("CONNECT "));
    }

    #[test]
    fn a_no_auth_user_server_accepts_a_client_without_credentials() {
        let (host, server) = fake_auth_server(AUTH_INFO, true);
        NatsClient::connect(&host, "t", &[]).unwrap();
        let connect = server.join().unwrap();
        assert!(!connect.contains("pass"), "{connect}");
    }

    #[test]
    fn a_server_that_requires_tls_gets_no_credentials() {
        let (host, server) = fake_auth_server("INFO {\"tls_required\":true}\r\n", false);
        let error = NatsClient::connect(&format!("bot:pw-secret@{host}"), "t", &[])
            .err()
            .expect("a TLS server is refused");
        let message = format!("{error:#}");
        assert!(message.contains("requires TLS"), "{message}");
        drop(error);
        assert_eq!(server.join().unwrap(), "", "the client sent nothing");
    }
}
