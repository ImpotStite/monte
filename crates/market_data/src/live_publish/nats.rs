//! The NATS transport behind [`BestEffortNatsPublisher`]: each envelope is
//! written to the socket from the publishing thread, without blocking.
use super::{EnvelopeBody, now_unix_nanos};
use crate::instrument_list::{
    INSTRUMENT_LIST_INTERVAL, ListedMarket, encode_instrument_list, instrument_list_subject,
};
use crate::nats_auth;
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, ErrorKind, Write},
    net::{TcpStream, ToSocketAddrs},
    os::fd::AsRawFd,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

/// How often the publisher answers the server's pings, busy or idle. The
/// server pings at most every two minutes and gives up after two unanswered.
#[cfg(not(test))]
const ANSWER_SERVER_INTERVAL: Duration = Duration::from_secs(1);
#[cfg(test)]
const ANSWER_SERVER_INTERVAL: Duration = Duration::from_millis(50);
/// How often the connection thread retries a backlog the socket would not
/// take.
const BACKLOG_RETRY_INTERVAL: Duration = Duration::from_millis(1);
/// How long connecting, and the server's first line, may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a dropped publisher spends sending what is left of its backlog.
const DROP_FLUSH_TIMEOUT: Duration = Duration::from_millis(100);

/// A NATS connection that publishers write to from their own threads.
///
/// What the socket will not take at once waits in a backlog bounded in
/// bytes; an envelope that would overflow it, or that comes while NATS is
/// disconnected, is dropped. A connection thread connects and reconnects,
/// answers the server's pings, and retries the backlog while nothing is
/// being published.
pub(super) struct NatsPublisher {
    connection: Mutex<Connection>,
    /// Whether `connection` holds a backlog, readable without the lock so
    /// the connection thread checks it cheaply. Changed only under the lock.
    backlogged: AtomicBool,
    pub(super) dropped_messages: AtomicU64,
    connection_thread: OnceLock<thread::Thread>,
}

impl NatsPublisher {
    /// Connect to the NATS server at `addr` before returning, so nothing
    /// published at startup is lost to the connect; if that fails, keep
    /// retrying in the background. None if the thread cannot start.
    pub(super) fn connect(addr: String, name: &str, backlog_limit: usize) -> Option<Arc<Self>> {
        let client_name = format!("monte-{name}");
        let mut connection = Connection::new(backlog_limit);
        let reader = match connect_nats(&addr, &client_name) {
            Ok((reader, socket)) => {
                connection.socket = Some(socket);
                Some(reader)
            }
            Err(error) => {
                eprintln!("live market-data NATS connect failed: {error}");
                None
            }
        };
        let publisher = Arc::new(Self {
            connection: Mutex::new(connection),
            backlogged: AtomicBool::new(false),
            dropped_messages: AtomicU64::new(0),
            connection_thread: OnceLock::new(),
        });
        let weak = Arc::downgrade(&publisher);
        match thread::Builder::new()
            .name(format!("live-nats-{name}"))
            .spawn(move || {
                crate::feed_thread::leave_feed_cpu();
                connection_loop(weak, addr, client_name, reader)
            }) {
            Ok(handle) => {
                let _ = publisher.connection_thread.set(handle.thread().clone());
                Some(publisher)
            }
            Err(error) => {
                eprintln!("live market-data NATS disabled: failed to spawn its thread: {error}");
                None
            }
        }
    }

    /// Write the envelope's frame, stamped now, or count it dropped. Either
    /// way `market` joins the instrument list.
    pub(super) fn publish(&self, subject: &str, market: &Arc<ListedMarket>, body: &EnvelopeBody) {
        let mut connection = self.lock();
        connection.note_market(subject, market);
        let sent = match connection.publish(subject, body) {
            Ok(sent) => sent,
            Err(error) => {
                eprintln!("live market-data NATS publish failed: {error}");
                connection.disconnect();
                self.wake_connection_thread();
                false
            }
        };
        let backlogged = !connection.backlog.is_empty();
        if backlogged != self.backlogged.load(Ordering::Relaxed) {
            self.backlogged.store(backlogged, Ordering::Relaxed);
            if backlogged {
                self.wake_connection_thread();
            }
        }
        drop(connection);
        if !sent {
            let dropped = self.dropped_messages.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped == 1 || dropped.is_power_of_two() {
                eprintln!("dropped {dropped} live market-data NATS messages");
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn wake_connection_thread(&self) {
        if let Some(thread) = self.connection_thread.get() {
            thread.unpark();
        }
    }
}

impl Drop for NatsPublisher {
    /// Give a backlog a moment to go out, as a recorder shuts down.
    fn drop(&mut self) {
        let connection = self
            .connection
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let deadline = Instant::now() + DROP_FLUSH_TIMEOUT;
        while !connection.backlog.is_empty()
            && connection.socket.is_some()
            && Instant::now() < deadline
        {
            if connection.flush().is_err() {
                break;
            }
            thread::sleep(BACKLOG_RETRY_INTERVAL);
        }
    }
}

/// The NATS connection as publishers see it: the socket, written without
/// blocking, and whatever it has not taken yet.
struct Connection {
    socket: Option<TcpStream>,
    /// Bytes the socket has not taken, oldest first. Only its first frame
    /// can be partly written, so dropping a later envelope never splits one.
    backlog: Vec<u8>,
    backlog_limit: usize,
    /// Scratch for building a frame, kept to reuse its allocation.
    frame: Vec<u8>,
    /// Every market published since the publisher started, by subject: what
    /// its instrument lists name. See [`crate::instrument_list`].
    markets: BTreeMap<String, Arc<ListedMarket>>,
    /// The lists' frames, encoded when `markets` last changed; None until
    /// they are encoded again.
    lists: Option<Vec<u8>>,
}

impl Connection {
    fn new(backlog_limit: usize) -> Self {
        Self {
            socket: None,
            backlog: Vec::new(),
            backlog_limit,
            frame: Vec::new(),
            markets: BTreeMap::new(),
            lists: None,
        }
    }

    /// Add a market to the lists. The common case, a market already listed,
    /// is one lookup.
    fn note_market(&mut self, subject: &str, market: &Arc<ListedMarket>) {
        if !self.markets.contains_key(subject) {
            self.markets.insert(subject.to_owned(), market.clone());
            self.lists = None;
        }
    }

    /// Send the instrument lists, one per venue, encoding them again only
    /// after a market joined. Dropped like an envelope when the backlog is
    /// full: the next interval sends them again.
    fn publish_lists(&mut self) -> std::io::Result<()> {
        if self.markets.is_empty() {
            return Ok(());
        }
        let lists = match self.lists.take() {
            Some(lists) => lists,
            None => encode_lists(self.markets.values()),
        };
        let result = self.write(&lists, self.backlog_limit).map(|_| ());
        self.lists = Some(lists);
        result
    }

    /// Write the envelope's frame, stamped now. False if it was dropped:
    /// there is no connection, or it would overflow the backlog.
    fn publish(&mut self, subject: &str, body: &EnvelopeBody) -> std::io::Result<bool> {
        if self.socket.is_none() {
            return Ok(false);
        }
        let mut frame = std::mem::take(&mut self.frame);
        frame.clear();
        body.write_frame(subject, now_unix_nanos(), &mut frame);
        let sent = self.write(&frame, self.backlog_limit);
        self.frame = frame;
        sent
    }

    /// Send `bytes` after the backlog, keeping what the socket does not take.
    /// Bytes that would grow the backlog past `limit` are dropped whole,
    /// unless the socket took part of them.
    fn write(&mut self, bytes: &[u8], limit: usize) -> std::io::Result<bool> {
        self.flush()?;
        let Some(socket) = &self.socket else {
            return Ok(false);
        };
        if self.backlog.is_empty() {
            let sent = send_nonblocking(socket, bytes)?;
            self.backlog.extend_from_slice(&bytes[sent..]);
        } else if self.backlog.len() + bytes.len() <= limit {
            self.backlog.extend_from_slice(bytes);
        } else {
            return Ok(false);
        }
        Ok(true)
    }

    /// Send as much of the backlog as the socket takes without blocking.
    fn flush(&mut self) -> std::io::Result<()> {
        if let Some(socket) = &self.socket
            && !self.backlog.is_empty()
        {
            let sent = send_nonblocking(socket, &self.backlog)?;
            self.backlog.drain(..sent);
        }
        Ok(())
    }

    fn disconnect(&mut self) {
        self.socket = None;
        self.backlog.clear();
    }
}

/// Report a closed connection as an error rather than a `SIGPIPE`.
#[cfg(target_os = "linux")]
const SEND_NO_SIGNAL: libc::c_int = libc::MSG_NOSIGNAL;

/// Configure `socket` for non-blocking `send_nonblocking` writes without
/// `SIGPIPE` on platforms where `send(2)` ignores `MSG_DONTWAIT`.
#[cfg(target_os = "linux")]
fn configure_nonblocking_writer(_socket: &TcpStream) -> std::io::Result<()> {
    Ok(())
}

/// Configure `socket` for non-blocking `send_nonblocking` writes without
/// `SIGPIPE` on platforms where `send(2)` ignores `MSG_DONTWAIT`.
#[cfg(not(target_os = "linux"))]
fn configure_nonblocking_writer(socket: &TcpStream) -> std::io::Result<()> {
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    {
        let yes: libc::c_int = 1;
        // SAFETY: `socket` owns a valid open fd and `yes` is an initialized `c_int`.
        let rc = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&raw const yes).cast(),
                std::mem::size_of_val(&yes) as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    socket.set_nonblocking(true)
}

/// Send what the socket takes of `bytes` without blocking, leaving the
/// socket itself blocking for the connection thread's reads on Linux.
#[cfg(target_os = "linux")]
fn send_nonblocking(socket: &TcpStream, bytes: &[u8]) -> std::io::Result<usize> {
    let mut sent = 0;
    while sent < bytes.len() {
        let rest = &bytes[sent..];
        // SAFETY: the fd is the open socket `socket` owns, and the buffer is
        // `rest.len()` readable bytes that outlive the call.
        let written = unsafe {
            libc::send(
                socket.as_raw_fd(),
                rest.as_ptr().cast(),
                rest.len(),
                libc::MSG_DONTWAIT | SEND_NO_SIGNAL,
            )
        };
        if written >= 0 {
            sent += written as usize;
            continue;
        }
        let error = std::io::Error::last_os_error();
        match error.kind() {
            ErrorKind::WouldBlock => break,
            ErrorKind::Interrupted => {}
            _ => return Err(error),
        }
    }
    Ok(sent)
}

/// Send what the non-blocking socket takes of `bytes` without blocking.
#[cfg(not(target_os = "linux"))]
fn send_nonblocking(mut socket: &TcpStream, bytes: &[u8]) -> std::io::Result<usize> {
    let mut sent = 0;
    while sent < bytes.len() {
        match socket.write(&bytes[sent..]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    ErrorKind::WriteZero,
                    "failed to write to NATS socket",
                ));
            }
            Ok(written) => sent += written,
            Err(error) => match error.kind() {
                ErrorKind::WouldBlock => break,
                ErrorKind::Interrupted => {}
                _ => return Err(error),
            },
        }
    }
    Ok(sent)
}

/// Keep the publisher connected: reconnect after a failure, answer the
/// server's pings, and retry a backlog while nothing is being published.
/// Ends once every publisher handle is gone.
fn connection_loop(
    publisher: Weak<NatsPublisher>,
    addr: String,
    client_name: String,
    mut reader: Option<BufReader<TcpStream>>,
) {
    let mut reconnect_delay = Duration::from_millis(250);
    // A subject this recorder's identity may not publish on is refused per
    // envelope; it is logged once and then on powers of two, not per envelope,
    // and the connection, which the server keeps, goes on carrying the rest.
    let mut denials = crate::live_consume::PermissionDenials::default();
    loop {
        let Some(mut connected) = reader.take() else {
            match connect_nats(&addr, &client_name) {
                Ok((connected, socket)) => {
                    let Some(inner) = publisher.upgrade() else {
                        return;
                    };
                    let mut connection = inner.lock();
                    connection.backlog.clear();
                    connection.socket = Some(socket);
                    reconnect_delay = Duration::from_millis(250);
                    reader = Some(connected);
                }
                Err(error) => {
                    eprintln!("live market-data NATS connect failed: {error}");
                    thread::sleep(reconnect_delay);
                    reconnect_delay = (reconnect_delay * 2).min(Duration::from_secs(10));
                    if publisher.strong_count() == 0 {
                        return;
                    }
                }
            }
            continue;
        };
        let mut answered_at = Instant::now();
        // The first lists go out within a second of connecting.
        let mut listed_at = Instant::now() - INSTRUMENT_LIST_INTERVAL + ANSWER_SERVER_INTERVAL;
        loop {
            let backlogged = match publisher.upgrade() {
                Some(inner) => inner.backlogged.load(Ordering::Relaxed),
                None => return,
            };
            // A publisher that leaves a backlog wakes this thread early.
            thread::park_timeout(if backlogged {
                BACKLOG_RETRY_INTERVAL
            } else {
                ANSWER_SERVER_INTERVAL
            });
            let Some(inner) = publisher.upgrade() else {
                return;
            };
            // Read the server's lines without the lock: a publisher must
            // never wait on this thread's reads.
            let mut replies = Vec::new();
            let mut result = Ok(());
            if answered_at.elapsed() >= ANSWER_SERVER_INTERVAL {
                answered_at = Instant::now();
                result = crate::live_consume::answer_server_skipping_denials(
                    &mut connected,
                    &mut replies,
                    &mut denials,
                    "live market-data NATS publish",
                );
            }
            let mut connection = inner.lock();
            if connection.socket.is_none() {
                // A publisher's write failed.
                break;
            }
            if result.is_ok() && inner.backlogged.load(Ordering::Relaxed) {
                result = connection.flush();
            }
            if result.is_ok() && !replies.is_empty() {
                result = connection.write(&replies, usize::MAX).map(|_| ());
            }
            if result.is_ok() && listed_at.elapsed() >= INSTRUMENT_LIST_INTERVAL {
                listed_at = Instant::now();
                result = connection.publish_lists();
            }
            match result {
                Ok(()) => inner
                    .backlogged
                    .store(!connection.backlog.is_empty(), Ordering::Relaxed),
                Err(error) => {
                    eprintln!("live market-data NATS connection failed: {error}");
                    connection.disconnect();
                    inner.backlogged.store(false, Ordering::Relaxed);
                    break;
                }
            }
        }
    }
}

/// The frames of the instrument lists for `markets`: one `PUB` per venue.
fn encode_lists<'a>(markets: impl Iterator<Item = &'a Arc<ListedMarket>>) -> Vec<u8> {
    let mut by_list: BTreeMap<String, Vec<ListedMarket>> = BTreeMap::new();
    for market in markets {
        if let Some(subject) = instrument_list_subject(&market.subject) {
            by_list
                .entry(subject)
                .or_default()
                .push(ListedMarket::clone(market));
        }
    }
    let mut frames = Vec::new();
    for (subject, markets) in by_list {
        let payload = encode_instrument_list(&markets);
        frames.extend_from_slice(format!("PUB {subject} {}\r\n", payload.len()).as_bytes());
        frames.extend_from_slice(&payload);
        frames.extend_from_slice(b"\r\n");
    }
    frames
}

/// Connect and introduce ourselves: the reader for the server's lines, and
/// the socket publishers write to. `addr` may carry credentials; see
/// [`crate::nats_auth`].
fn connect_nats(
    addr: &str,
    client_name: &str,
) -> std::io::Result<(BufReader<TcpStream>, TcpStream)> {
    let (auth, host) = nats_auth::split_nats_addr(addr).map_err(std::io::Error::other)?;
    let mut last_error = None;
    let mut stream = None;
    for candidate in host.to_socket_addrs()? {
        match TcpStream::connect_timeout(&candidate, CONNECT_TIMEOUT) {
            Ok(connected) => {
                stream = Some(connected);
                break;
            }
            Err(error) => last_error = Some(error),
        }
    }
    let stream = stream.ok_or_else(|| {
        last_error.unwrap_or_else(|| std::io::Error::other(format!("{host} resolves to nothing")))
    })?;
    stream.set_nodelay(true)?;
    crate::live_consume::disable_loopback_busy_poll(&stream);
    stream.set_read_timeout(Some(CONNECT_TIMEOUT))?;
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);
    let mut info = String::new();
    reader.read_line(&mut info)?;
    // A server that requires TLS gets no CONNECT, so no credentials.
    nats_auth::read_server_info(&info).map_err(std::io::Error::other)?;
    write!(
        writer,
        "{}\r\nPING\r\n",
        nats_auth::connect_line(client_name, auth.as_ref())
    )?;
    writer.flush()?;
    // Wait for the server to accept the client before calling it connected:
    // a rejected identity answers `-ERR`, which fails this connect, so the
    // connection thread backs off and logs why. Once per connection.
    nats_auth::await_connect_accepted(&mut reader, &mut writer).map_err(std::io::Error::other)?;
    reader.get_ref().set_read_timeout(None)?;
    configure_nonblocking_writer(&writer)?;
    Ok((reader, writer))
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;

    /// Read lines from the publisher until one satisfies `done`, failing the
    /// test if none does within a few seconds.
    fn read_until(reader: &mut BufReader<TcpStream>, done: impl Fn(&str) -> bool) -> String {
        let mut line = String::new();
        loop {
            line.clear();
            let read = reader
                .read_line(&mut line)
                .expect("publisher answers in time");
            assert!(read > 0, "publisher closed the connection");
            if done(line.trim_end()) {
                return line.trim_end().to_string();
            }
        }
    }

    /// Accept the publisher's connection and complete its handshake.
    fn accept(listener: &TcpListener) -> (BufReader<TcpStream>, TcpStream) {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer.write_all(b"INFO {}\r\n").unwrap();
        read_until(&mut reader, |line| line.starts_with("CONNECT "));
        read_until(&mut reader, |line| line == "PING");
        writer.write_all(b"PONG\r\n").unwrap();
        (reader, writer)
    }

    /// A publisher connected to a fake server, with the server's ends.
    fn connected(
        backlog_limit: usize,
    ) -> (
        BestEffortNatsPublisher,
        TcpListener,
        BufReader<TcpStream>,
        TcpStream,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        // Connecting waits for the server's INFO, so it runs alongside.
        let publisher =
            thread::spawn(move || BestEffortNatsPublisher::connect(addr, "test", backlog_limit));
        let (reader, writer) = accept(&listener);
        (publisher.join().unwrap(), listener, reader, writer)
    }

    fn publish(publisher: &BestEffortNatsPublisher, sequence: i64, padding: usize) {
        publisher.publish_envelope(
            LiveEnvelopeMeta::new("okx", "BTCUSDT", sequence, "session-1", 1, 2),
            vec![LiveMarketDataUpdate::Status {
                message: "x".repeat(padding),
            }],
        );
    }

    /// Read one `PUB` frame's envelope, skipping the server's other lines.
    /// The next frame's subject and payload.
    fn read_frame(reader: &mut BufReader<TcpStream>) -> (String, JsonValue) {
        let header = read_until(reader, |line| line.starts_with("PUB "));
        let length: usize = header.rsplit(' ').next().unwrap().parse().unwrap();
        let mut payload = vec![0; length + 2];
        reader.read_exact(&mut payload).unwrap();
        assert_eq!(&payload[length..], b"\r\n");
        let subject = header.split(' ').nth(1).unwrap().to_owned();
        (subject, serde_json::from_slice(&payload[..length]).unwrap())
    }

    /// The next envelope, passing over instrument lists.
    fn read_envelope(reader: &mut BufReader<TcpStream>) -> JsonValue {
        loop {
            let (subject, payload) = read_frame(reader);
            if !subject.ends_with(".instruments") {
                return payload;
            }
        }
    }

    /// Every market published goes on its venue's instrument list, sent
    /// every interval whether or not the market published since.
    #[test]
    fn the_publisher_lists_every_market_it_published() {
        let (publisher, _listener, mut reader, _writer) = connected(1 << 20);
        publish(&publisher, 0, 0);
        publisher.publish_envelope(
            LiveEnvelopeMeta::new("okx", "ETHUSDT", 0, "session-1", 1, 2),
            Vec::new(),
        );
        let mut proposed = LiveEnvelopeMeta::new("kuru2", "MONUSDC", 0, "session-2", 1, 2);
        proposed.channel = "proposed".to_owned();
        publisher.publish_envelope(proposed, Vec::new());
        let mut lists = BTreeMap::new();
        let started = Instant::now();
        while lists.len() < 2 {
            assert!(started.elapsed() < Duration::from_secs(5), "no lists");
            let (subject, payload) = read_frame(&mut reader);
            if subject.ends_with(".instruments") {
                lists.insert(subject, payload);
            }
        }
        assert_eq!(lists["md.okx.instruments"]["packet_type"], "Heartbeat");
        assert_eq!(
            lists["md.okx.instruments"]["instruments"],
            json!([
                {"subject": "md.okx.btcusdt.default", "exchange": "okx", "instrument": "BTCUSDT"},
                {"subject": "md.okx.ethusdt.default", "exchange": "okx", "instrument": "ETHUSDT"},
            ])
        );
        assert_eq!(
            lists["md.kuru2.instruments"]["instruments"],
            json!([{"subject": "md.kuru2.monusdc.proposed", "exchange": "kuru2", "instrument": "MONUSDC"}])
        );
        // The next interval sends them again, with nothing published since.
        let again = Instant::now();
        let (subject, _) = read_frame(&mut reader);
        assert!(subject.ends_with(".instruments"), "{subject}");
        assert!(again.elapsed() > INSTRUMENT_LIST_INTERVAL / 2);
    }

    /// A recorder authenticates with the credentials in its NATS URL, sent
    /// once in `CONNECT`, and publishes as before.
    #[test]
    fn the_publisher_authenticates_with_its_url_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("recorder:pw@{}", listener.local_addr().unwrap());
        let publisher = thread::spawn(move || BestEffortNatsPublisher::connect(addr, "test", 1024));
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer
            .write_all(b"INFO {\"auth_required\":true}\r\n")
            .unwrap();
        let connect = read_until(&mut reader, |line| line.starts_with("CONNECT "));
        assert!(
            connect.contains(r#""user":"recorder","pass":"pw""#),
            "{connect}"
        );
        read_until(&mut reader, |line| line == "PING");
        writer.write_all(b"PONG\r\n").unwrap();
        let publisher = publisher.join().unwrap();
        publish(&publisher, 7, 0);
        assert_eq!(read_envelope(&mut reader)["publisher_sequence"], json!(7));
    }

    /// A server that rejects the publisher's credentials fails the connect
    /// with an error naming the authentication, rather than letting it look
    /// connected until a write meets the closed socket.
    #[test]
    fn rejected_credentials_fail_the_publisher_connect() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut writer = stream.try_clone().unwrap();
            let mut reader = BufReader::new(stream);
            writer
                .write_all(b"INFO {\"auth_required\":true}\r\n")
                .unwrap();
            read_until(&mut reader, |line| line.starts_with("CONNECT "));
            writer
                .write_all(b"-ERR 'Authorization Violation'\r\n")
                .unwrap();
        });
        let error = connect_nats(&format!("recorder:wrong-secret@{host}"), "test")
            .expect_err("a rejected identity fails the connect");
        let message = error.to_string();
        assert!(
            message.contains("rejected this client's authentication"),
            "{message}"
        );
        assert!(!message.contains("wrong-secret"), "{message}");
        server.join().unwrap();
    }

    /// Envelopes go out from the publishing thread, stamped as they are
    /// written, so `published_ts_ns` follows `received_ts_ns`.
    #[test]
    fn envelopes_reach_the_server_stamped() {
        let (publisher, _listener, mut reader, _writer) = connected(1 << 20);
        let before = now_unix_nanos();
        publish(&publisher, 5, 0);
        let envelope = read_envelope(&mut reader);
        assert_eq!(envelope["publisher_sequence"], json!(5));
        let stamp = envelope["published_ts_ns"].as_u64().unwrap();
        assert!(stamp >= before && stamp <= now_unix_nanos());
    }

    /// The NATS server pings every client and closes one that leaves two
    /// pings unanswered. The publisher only ever writes, so it must answer
    /// them itself, idle or busy: one that did not was closed about every two
    /// hours in production, losing the envelopes written as it closed.
    #[test]
    fn the_publisher_answers_server_pings_idle_and_busy() {
        let (publisher, _listener, mut reader, mut writer) = connected(1 << 20);

        // Idle: nothing to publish.
        writer.write_all(b"PING\r\n").unwrap();
        read_until(&mut reader, |line| line == "PONG");

        // Busy: a ping arriving while envelopes stream out is answered too.
        publish(&publisher, 0, 0);
        writer.write_all(b"PING\r\n").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut n = 1;
        let mut answered = false;
        while !answered && Instant::now() < deadline {
            publish(&publisher, n, 0);
            n += 1;
            thread::sleep(Duration::from_millis(20));
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line.trim_end() == "PONG" {
                answered = true;
            } else if line.starts_with("PUB ") {
                let length: usize = line.trim_end().rsplit(' ').next().unwrap().parse().unwrap();
                let mut payload = vec![0; length + 2];
                reader.read_exact(&mut payload).unwrap();
            }
        }
        assert!(answered, "a ping while publishing went unanswered");
    }

    /// A server that stops reading never blocks the publisher: what the
    /// socket will not take waits in the backlog, envelopes past its limit
    /// are dropped whole, and every frame that does arrive is intact, in
    /// order, and the backlog drains once the server reads again.
    #[test]
    fn a_stalled_server_costs_dropped_envelopes_not_a_blocked_publisher() {
        let (publisher, _listener, mut reader, _writer) = connected(256 << 10);
        // Keep the server stalled until every publish returns. A watchdog
        // catches a blocked write even if it never returns, without treating
        // a scheduling pause during serialization as a socket stall.
        let count = 1_000;
        let (progress, completed) = std::sync::mpsc::channel();
        let worker = thread::spawn(move || {
            for sequence in 0..count {
                publish(&publisher, sequence, 32 << 10);
                progress.send(()).unwrap();
            }
            publisher
        });
        for sequence in 0..count {
            completed
                .recv_timeout(Duration::from_secs(5))
                .unwrap_or_else(|error| panic!("publish {sequence} failed to finish: {error}"));
        }
        let publisher = worker.join().unwrap();
        let inner = publisher.inner.as_ref().unwrap();
        let dropped = inner.dropped_messages.load(Ordering::Relaxed);
        assert!(dropped > 0, "32 MB went out without a backlog");

        // The server reads again: the connection thread sends the backlog.
        let mut sequences = Vec::new();
        while sequences.len() < (count as u64 - dropped) as usize {
            let envelope = read_envelope(&mut reader);
            sequences.push(envelope["publisher_sequence"].as_i64().unwrap());
        }
        assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]));
        // With the backlog drained, the next envelope goes straight out.
        publish(&publisher, count, 0);
        assert_eq!(
            read_envelope(&mut reader)["publisher_sequence"],
            json!(count)
        );
    }

    /// When the server goes away the publisher drops envelopes rather than
    /// queueing them, reconnects, and publishes again.
    #[test]
    fn the_publisher_reconnects_after_the_server_closes() {
        let (publisher, listener, reader, writer) = connected(1 << 20);
        drop((reader, writer));
        let accepted = thread::spawn(move || accept(&listener));
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut sequence = 0;
        while !accepted.is_finished() {
            assert!(Instant::now() < deadline, "the publisher never reconnected");
            publish(&publisher, sequence, 0);
            sequence += 1;
            thread::sleep(Duration::from_millis(10));
        }
        let (mut reader, _writer) = accepted.join().unwrap();
        // Envelopes published from here reach the new connection.
        let deadline = Instant::now() + Duration::from_secs(5);
        let next = sequence;
        loop {
            assert!(
                Instant::now() < deadline,
                "nothing reached the new connection"
            );
            publish(&publisher, sequence, 0);
            sequence += 1;
            thread::sleep(Duration::from_millis(10));
            reader
                .get_ref()
                .set_read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            let mut line = String::new();
            if reader.read_line(&mut line).is_ok() && line.starts_with("PUB ") {
                let length: usize = line.trim_end().rsplit(' ').next().unwrap().parse().unwrap();
                let mut payload = vec![0; length + 2];
                reader.read_exact(&mut payload).unwrap();
                let envelope: JsonValue = serde_json::from_slice(&payload[..length]).unwrap();
                // An instrument list, which has no sequence, or an envelope from
                // the loop above can come first.
                if envelope["publisher_sequence"].as_i64() >= Some(next) {
                    break;
                }
            }
        }
    }
}
