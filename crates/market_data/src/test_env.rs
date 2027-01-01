//! Test fakes and harness for recorders: the process environment, a venue's
//! REST API and websocket, the recorded instruments file, and the segments a
//! run writes.
//!
//! The environment is process-wide and the test harness runs tests on
//! parallel threads. Every test that sets a variable must hold this one lock,
//! or one module's test can observe another module's values mid-run.

use futures_util::{SinkExt, StreamExt};
use serde_json::Value as JsonValue;
use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

static LOCK: Mutex<()> = Mutex::new(());

/// Spawning a process copies every descriptor this one has open into the
/// child until it execs, close-on-exec or not, and an `flock` lives as long
/// as any descriptor of its open file. So while one test spawns, a lock
/// another test has just dropped can still be held, by the child, under this
/// process's pid. A test that spawns a process holds [`spawning`]; one that
/// checks a dropped lock is released holds [`checking_locks`], so the two
/// never overlap.
static FORK_GUARD: RwLock<()> = RwLock::new(());

pub(crate) fn spawning() -> RwLockWriteGuard<'static, ()> {
    FORK_GUARD.write().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn checking_locks() -> RwLockReadGuard<'static, ()> {
    FORK_GUARD.read().unwrap_or_else(PoisonError::into_inner)
}

/// Run `body` with `vars` set (`None` unsets), then restore what they were.
/// Not reentrant: `body` must not call it again.
pub(crate) fn with_env(vars: &[(&str, Option<&str>)], body: impl FnOnce()) {
    let _env = env_guard(vars);
    body();
}

const RECORDER_DEFAULTS: &[(&str, Option<&str>)] = &[
    ("MARKET_DATA_NATS_URL", None),
    ("NATS_URL", None),
    ("NATS_ADDR", None),
    ("MARKET_DATA_CONFIG_REFRESH_SECONDS", Some("0")),
    ("CONFIG_REFRESH_SECONDS", None),
    // A test's venue hangs up to end the run, unless it asks to reconnect.
    (crate::recorder_websocket::RECONNECT_LIMIT_ENV, Some("0")),
];

/// A recorder claims its archive once. Reloading its configuration while
/// the lock is held must succeed without trying to claim it again.
#[track_caller]
pub(crate) fn startup_and_reload<T>(
    load: impl Fn() -> anyhow::Result<T>,
    archive: impl Fn(&T) -> &Path,
) -> (T, T) {
    let startup = load().expect("startup config");
    crate::archive_lock::claim(archive(&startup)).expect("startup claims the archive");
    let reloaded = load().expect("reload while this process holds the archive");
    assert_eq!(archive(&startup), archive(&reloaded));
    (startup, reloaded)
}

#[track_caller]
pub(crate) fn assert_event_schema<T>(
    schema: &str,
    events: impl IntoIterator<Item = T>,
    encode: impl Fn(T, i64) -> apache_avro::types::Value,
) {
    let schema = apache_avro::Schema::parse_str(schema).unwrap();
    for (sequence, event) in events.into_iter().enumerate() {
        let value = encode(event, sequence as i64);
        assert!(value.validate(&schema), "event {sequence}: {value:?}");
    }
}

/// For tests that construct a recorder directly. Hold through the run since
/// startup reads the NATS address, then the run loop reads refresh and
/// reconnect settings. Another test's NATS server accepts only one client.
pub(crate) fn recorder_env() -> EnvGuard {
    env_guard(RECORDER_DEFAULTS)
}

/// Segments are cut on the wall clock, so a recorder running across a cut
/// writes two files where its test expects one. [`with_recorder_env`] and the
/// tests' own configs use [`ONE_SEGMENT`], which leaves only UTC midnight: when
/// it is a few seconds away, start after it.
fn wait_out_midnight() {
    const LONGEST_RUN_NS: i64 = 15_000_000_000;
    let now = crate::recorder_common::now_timestamp_ns().unwrap();
    let left = crate::avro_files::next_utc_day_start(now) - now;
    if left < LONGEST_RUN_NS {
        std::thread::sleep(std::time::Duration::from_nanos(left as u64));
    }
}

/// The segment duration for a test that reads back a single segment.
pub(crate) const ONE_SEGMENT: Option<std::time::Duration> =
    Some(std::time::Duration::from_secs(86_400));

/// [`with_env`] for a test that awaits: `vars` stay set until the guard drops.
pub(crate) struct EnvGuard {
    saved: Vec<(String, Option<String>)>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

pub(crate) fn env_guard(vars: &[(&str, Option<&str>)]) -> EnvGuard {
    let _lock = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    wait_out_midnight();
    let mut saved = Vec::new();
    for (key, value) in vars {
        saved.push((key.to_string(), env::var(key).ok()));
        set(key, *value);
    }
    EnvGuard { saved, _lock }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        self.saved
            .iter()
            // A test can override a helper default for the same variable.
            .rev()
            .for_each(|(key, value)| set(key, value.as_deref()));
    }
}

fn set(key: &str, value: Option<&str>) {
    // SAFETY: every test that touches the environment holds `LOCK`.
    match value {
        Some(value) => unsafe { env::set_var(key, value) },
        None => unsafe { env::remove_var(key) },
    }
}

/// Serve HTTP requests on a local port, keeping connections alive, answering
/// each with what `route` gives its target (path and query, such as
/// `/products?id=1`) and JSON body (`Null` for a GET): a status and a JSON
/// body. Returns the base URL.
pub(crate) async fn serve_json(
    route: impl Fn(&str, &JsonValue) -> (u16, JsonValue) + Send + Sync + 'static,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let route = Arc::new(route);
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let route = route.clone();
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                while let Some((target, body)) = next_request(&mut stream, &mut buffer).await {
                    let (status, body) = route(&target, &body);
                    let reason = reqwest::StatusCode::from_u16(status)
                        .ok()
                        .and_then(|status| status.canonical_reason())
                        .unwrap_or("X");
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if stream.write_all(response.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    url
}

/// The target and JSON body (`Null` if none) of the next request on a
/// keep-alive connection.
async fn next_request(
    stream: &mut tokio::net::TcpStream,
    buffer: &mut Vec<u8>,
) -> Option<(String, JsonValue)> {
    loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..end]).into_owned();
            let length: usize = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse().unwrap())
                })
                .unwrap_or(0);
            let body_start = end + 4;
            if buffer.len() >= body_start + length {
                let target = head.split_whitespace().nth(1)?.to_owned();
                let body: Vec<u8> = buffer
                    .drain(..body_start + length)
                    .skip(body_start)
                    .collect();
                let body = serde_json::from_slice(&body).unwrap_or(JsonValue::Null);
                return Some((target, body));
            }
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// A local stand-in for a venue's websocket endpoint.
pub(crate) struct VenueSocket {
    pub(crate) url: String,
    /// Connections accepted so far.
    pub(crate) connections: Arc<AtomicUsize>,
}

/// A websocket whose first connection reads `reads` client messages (its
/// subscribes), is sent `messages`, then a Close frame, the way a venue that
/// drops a connection does. Every later connection is held open and silent.
pub(crate) async fn scripted_socket(reads: usize, messages: Vec<JsonValue>) -> VenueSocket {
    serve_socket(1, reads, messages).await
}

/// A websocket that reads `reads` client messages (its subscriptions), waits
/// for the recorder's NATS connection to settle, then sends each batch of
/// `batches` in one write, so one socket read takes the whole batch, and
/// closes. Batches are 100 ms apart, so each is read on its own.
pub(crate) async fn batched_socket(reads: usize, batches: Vec<Vec<JsonValue>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        for _ in 0..reads {
            socket.next().await;
        }
        for batch in batches {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            for message in batch {
                socket
                    .feed(Message::Text(message.to_string().into()))
                    .await
                    .unwrap();
            }
            socket.flush().await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let _ = socket.send(Message::Close(None)).await;
        while socket.next().await.is_some() {}
    });
    url
}

/// A NATS server that keeps every payload published to it, in order.
pub(crate) fn capturing_nats() -> (String, Arc<Mutex<Vec<Vec<u8>>>>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let payloads = Arc::new(Mutex::new(Vec::new()));
    let kept = payloads.clone();
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut writer = stream.try_clone().unwrap();
        writer.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            if line.starts_with("PING") {
                let _ = writer.write_all(b"PONG\r\n");
            }
            let Some(rest) = line.strip_prefix("PUB ") else {
                continue;
            };
            let length: usize = rest.split_whitespace().last().unwrap().parse().unwrap();
            let mut payload = vec![0; length + 2];
            if reader.read_exact(&mut payload).is_err() {
                return;
            }
            payload.truncate(length);
            kept.lock().unwrap().push(payload);
        }
    });
    (url, payloads)
}

/// A websocket that holds every connection open and silent, as a healthy
/// but quiet feed is.
pub(crate) async fn silent_socket() -> VenueSocket {
    serve_socket(0, 0, Vec::new()).await
}

/// A websocket that holds every connection open and pings it every 200 ms
/// but never sends data, as a connection whose streams stopped can.
pub(crate) async fn pinging_socket() -> VenueSocket {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            accepted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let mut ping = tokio::time::interval(std::time::Duration::from_millis(200));
                loop {
                    tokio::select! {
                        _ = ping.tick() => {
                            if socket.send(Message::Ping(Vec::new().into())).await.is_err() {
                                return;
                            }
                        }
                        message = socket.next() => {
                            if !matches!(message, Some(Ok(_))) {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    VenueSocket { url, connections }
}

async fn serve_socket(scripted: usize, reads: usize, messages: Vec<JsonValue>) -> VenueSocket {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let index = accepted.fetch_add(1, Ordering::SeqCst);
            let messages = messages.clone();
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                if index < scripted {
                    for _ in 0..reads {
                        socket.next().await;
                    }
                    for message in messages {
                        let text = message.to_string();
                        socket.send(Message::Text(text.into())).await.unwrap();
                    }
                    let _ = socket.send(Message::Close(None)).await;
                }
                while socket.next().await.is_some() {}
            });
        }
    });
    VenueSocket { url, connections }
}

/// How a [`reconnecting_socket`] connection ends: a Close frame `Away` (as
/// Binance, Bitget and Gate send), or `Normal` "Expired" (as Hyperliquid's),
/// or a drop with no closing handshake, as a reset is, or `Silence`: it stays
/// open and sends nothing until the recorder gives it up.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Hangup {
    Away,
    Expired,
    Drop,
    Silence,
}

/// When a [`reconnecting_socket`] connection sends and hangs up: at once,
/// after [`IDLE`], or hanging up only once notified (or after 5 s).
#[derive(Clone)]
pub(crate) enum Pace {
    Now,
    Idle,
    Hold(Arc<tokio::sync::Notify>),
}

/// Long enough that a connection with market data would count as healthy,
/// and well before the recorder gives one up as silent.
const IDLE: std::time::Duration =
    crate::recorder_websocket::HEALTHY_AFTER.saturating_add(std::time::Duration::from_millis(300));
const _: () =
    assert!(IDLE.as_millis() + 500 < crate::recorder_websocket::DEFAULT_SILENCE_LIMIT.as_millis());

/// `messages` as the text frames a venue sends.
pub(crate) fn frames(messages: impl IntoIterator<Item = JsonValue>) -> Vec<Message> {
    let text = |message: JsonValue| Message::Text(message.to_string().into());
    messages.into_iter().map(text).collect()
}

/// A websocket whose `n`th connection reads `reads` subscribes, is sent
/// `scripts[n].0` at `pace`, and hangs up as `scripts[n].1`. It refuses
/// every connection after the last, as a venue that is down does.
pub(crate) async fn reconnecting_socket(
    reads: usize,
    pace: Pace,
    scripts: Vec<(Vec<Message>, Hangup)>,
) -> VenueSocket {
    use std::time::Duration;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        for (messages, hangup) in scripts {
            let (stream, _) = listener.accept().await.unwrap();
            accepted.fetch_add(1, Ordering::SeqCst);
            let pace = pace.clone();
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                for _ in 0..reads {
                    socket.next().await;
                }
                if let Pace::Idle = pace {
                    tokio::time::sleep(IDLE).await;
                }
                for message in messages {
                    let _ = socket.send(message).await;
                }
                if let Pace::Hold(hold) = pace {
                    let _ = tokio::time::timeout(Duration::from_secs(5), hold.notified()).await;
                    // Let the recorder take in what `hold` announced.
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                let close = match hangup {
                    Hangup::Away => Some((CloseCode::Away, "".into())),
                    Hangup::Expired => Some((CloseCode::Normal, "Expired".into())),
                    Hangup::Drop | Hangup::Silence => None,
                };
                if let Some((code, reason)) = close {
                    let frame = CloseFrame { code, reason };
                    let _ = socket.send(Message::Close(Some(frame))).await;
                }
                // Let the recorder read all of it before a drop ends the stream.
                let drain = async { while socket.next().await.is_some() {} };
                let wait = match hangup {
                    Hangup::Silence => Duration::from_secs(10),
                    _ => Duration::from_millis(100),
                };
                let _ = tokio::time::timeout(wait, drain).await;
            });
        }
    });
    VenueSocket { url, connections }
}

/// One session of a [`reconnecting_lanes`] venue: what each lane sends, and
/// which one hangs up, and how.
#[derive(Clone)]
pub(crate) struct LaneSession {
    pub deep: Vec<Message>,
    pub fast: Vec<Message>,
    pub lose_deep: bool,
    pub hangup: Hangup,
}

/// A venue read over two sockets, a deep one (its first subscribe contains
/// `deep_topic`) and a fast one. Each session takes both, sends the deep
/// lane's frames and then the fast lane's, and hangs up one. If `early` is
/// set, it first sends those deep and fast frames and outlasts [`IDLE`]. The
/// other lane stays open until the recorder drops it, which it must before the
/// next session starts. After the last session every connection is refused.
pub(crate) async fn reconnecting_lanes(
    deep_topic: &'static str,
    early: Option<(Vec<Message>, Vec<Message>)>,
    sessions: Vec<LaneSession>,
) -> VenueSocket {
    use std::time::Duration;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        for session in sessions {
            let (mut deep, mut fast) = (None, None);
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                accepted.fetch_add(1, Ordering::SeqCst);
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let subscribe = socket.next().await.unwrap().unwrap().into_text().unwrap();
                let lane = if subscribe.contains(deep_topic) {
                    &mut deep
                } else {
                    &mut fast
                };
                assert!(lane.replace(socket).is_none(), "one socket per lane");
            }
            let (mut deep, mut fast) = (deep.unwrap(), fast.unwrap());
            if let Some((early_deep, early_fast)) = early.clone() {
                for message in early_deep {
                    deep.send(message).await.unwrap();
                }
                for message in early_fast {
                    fast.send(message).await.unwrap();
                }
                tokio::time::sleep(IDLE).await;
            }
            for message in session.deep {
                deep.send(message).await.unwrap();
            }
            // Let the recorder read the deep lane's before the fast lane's.
            tokio::time::sleep(Duration::from_millis(100)).await;
            for message in session.fast {
                fast.send(message).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            let (mut lost, mut kept) = if session.lose_deep {
                (deep, fast)
            } else {
                (fast, deep)
            };
            let close = match session.hangup {
                Hangup::Away => Some((CloseCode::Away, "".into())),
                Hangup::Expired => Some((CloseCode::Normal, "Expired".into())),
                Hangup::Drop | Hangup::Silence => None,
            };
            if let Some((code, reason)) = close {
                let _ = lost
                    .send(Message::Close(Some(CloseFrame { code, reason })))
                    .await;
            }
            if !matches!(session.hangup, Hangup::Silence) {
                drop(lost);
            }
            let dropped = async { while let Some(Ok(_)) = kept.next().await {} };
            tokio::time::timeout(Duration::from_secs(5), dropped)
                .await
                .expect("losing one lane must drop the other");
        }
    });
    VenueSocket { url, connections }
}

/// Run `record` under `WS_RECONNECT_LIMIT=1` against two-lane venues whose
/// sessions outlast the healthy threshold. If both lanes carry data past it,
/// every loss starts the count over, so all three sessions are used; if one
/// never does, or only before it, the recorder gives up on losing the second.
pub(crate) fn assert_both_lanes_make_health(
    runtime: &tokio::runtime::Runtime,
    deep_topic: &'static str,
    (deep, fast): (Vec<Message>, Vec<Message>),
    mut record: impl FnMut(&str) -> anyhow::Result<()>,
) {
    let none = Vec::new;
    for (case, early, deep, fast, connections) in [
        ("both late", (none(), none()), deep.clone(), fast.clone(), 6),
        ("no fast", (none(), none()), deep.clone(), none(), 4),
        ("no deep", (none(), none()), none(), fast.clone(), 4),
        (
            "fast only early",
            (none(), fast.clone()),
            deep.clone(),
            none(),
            4,
        ),
        ("deep only early", (deep, none()), none(), fast, 4),
    ] {
        let session = LaneSession {
            deep,
            fast,
            lose_deep: true,
            hangup: Hangup::Away,
        };
        let sessions = vec![session; 3];
        let socket = runtime.block_on(reconnecting_lanes(deep_topic, Some(early), sessions));
        let error = record(&socket.url).expect_err("gave up");
        assert_eq!(
            error.to_string(),
            "gave up after 1 reconnects in a row",
            "{case}: {error:#}"
        );
        assert_eq!(
            socket.connections.load(Ordering::SeqCst),
            connections,
            "{case}: {error:#}"
        );
    }
}

/// Assert that a recorder gave up after `limit` reconnects in a row, as
/// `lost` says, having connected to `socket` twice.
pub(crate) fn assert_gave_up(
    result: anyhow::Result<()>,
    socket: &VenueSocket,
    limit: u32,
    lost: &str,
) {
    let error = result.expect_err("gave up");
    let gave_up = format!("gave up after {limit} reconnects in a row");
    assert_eq!(error.to_string(), gave_up, "{error:#}");
    assert!(format!("{error:#}").contains(lost), "{error:#}");
    assert_eq!(socket.connections.load(Ordering::SeqCst), 2, "{error:#}");
}

/// For each of `controls`, run `record` (under `WS_RECONNECT_LIMIT=1`) against
/// a venue whose connections send only those frames after [`IDLE`], then hang
/// up: it must give up on losing the second, the first counting as unhealthy.
pub(crate) fn assert_idle_unhealthy(
    runtime: &tokio::runtime::Runtime,
    (reads, hangup, lost): (usize, Hangup, &str),
    controls: Vec<Vec<Message>>,
    mut record: impl FnMut(&str) -> anyhow::Result<()>,
) {
    for control in controls {
        let scripts = vec![(control, hangup); 3];
        let socket = runtime.block_on(reconnecting_socket(reads, Pace::Idle, scripts));
        assert_gave_up(record(&socket.url), &socket, 1, lost);
    }
}

/// Read reconnect rows in order across normal UTC rotation boundaries.
/// A reconnect must never produce two files for the same occupied window.
pub(crate) fn reconnect_books(dir: &Path) -> Vec<String> {
    let duration_ns = crate::recorder_common::parse_segment_duration_env()
        .unwrap()
        .map(|duration| i64::try_from(duration.as_nanos()).unwrap());
    let mut previous_end = None;
    let (mut last, mut rows) = ((i64::MIN, i64::MIN), Vec::new());
    let price = |level: &JsonValue| level["price"].as_f64();
    for file in segment_files(dir) {
        let mut file_end = None;
        for row in segment_reader(&file) {
            let row: JsonValue = apache_avro::from_value(&row.unwrap()).unwrap();
            let number = row["sequenceNumber"].as_i64().unwrap();
            let received = row["receivedTimestampNs"].as_i64().unwrap();
            let end = crate::avro_files::live_segment_end_for(received, duration_ns);
            assert_eq!(
                *file_end.get_or_insert(end),
                end,
                "multiple windows in {file:?}"
            );
            assert!(number >= last.0 && received >= last.1, "{row}");
            last = (number, received);
            let levels = row["payload"]["bids"].as_array().cloned();
            let bids: Vec<f64> = levels.iter().flatten().filter_map(price).collect();
            rows.push(format!("{} {bids:?}", row["eventType"].as_str().unwrap()));
        }
        assert!(file_end.is_some(), "empty segment: {file:?}");
        assert_ne!(previous_end, file_end, "split window at {file:?}");
        previous_end = file_end;
    }
    assert!(!rows.is_empty(), "no recorded rows under {dir:?}");
    rows
}

/// The bid and ask prices of each whole book in `packets`, in order.
pub(crate) fn whole_books(packets: &[monte_engine::MarketDataPacket]) -> Vec<(Vec<f64>, Vec<f64>)> {
    let prices = |levels: &[monte_feed::FeedBookLevel]| -> Vec<f64> {
        levels.iter().map(|level| level.price).collect()
    };
    packets
        .iter()
        .flat_map(|packet| packet.updates())
        .filter_map(|update| update.as_book_snapshot())
        .map(|book| (prices(&book.bids), prices(&book.asks)))
        .collect()
}

/// Write a recorded instruments file listing `entries` under `dir`, and
/// return its path. Entries are native-ID objects (`JsonValue`), or anything
/// else a test means a recorder to refuse.
pub(crate) fn write_recorded_instruments<T: serde::Serialize>(dir: &Path, entries: &[T]) -> String {
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("recorded-instruments.json");
    std::fs::write(
        &path,
        serde_json::json!({ "instruments": entries }).to_string(),
    )
    .unwrap();
    path.to_string_lossy().into_owned()
}

/// Both sides of the recorder serialization fixtures use these same levels.
pub(crate) fn sample_levels() -> Vec<crate::level_events::Level> {
    use crate::level_events::Level;
    vec![
        Level {
            price: 100.0,
            size: 2.0,
        },
        Level {
            price: 99.5,
            size: 0.25,
        },
    ]
}

pub(crate) fn sample_level_changes() -> Vec<crate::level_events::LevelChange> {
    use crate::level_events::LevelChange;
    use monte_core::Side;
    vec![
        LevelChange {
            side: Side::Buy,
            price: 100.0,
            size: 0.0,
        },
        LevelChange {
            side: Side::Sell,
            price: 101.0,
            size: 3.5,
        },
    ]
}

/// Every segment (`.avro` file) under `dir`, sorted; none if it is missing.
pub(crate) fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return files;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(segment_files(&path));
        } else if path
            .extension()
            .is_some_and(|extension| extension == "avro")
        {
            files.push(path);
        }
    }
    files.sort();
    files
}

fn segment_reader(path: &Path) -> apache_avro::Reader<'static, std::fs::File> {
    apache_avro::Reader::new(std::fs::File::open(path).unwrap()).unwrap()
}

/// The `market_definition` header of the segment at `path`.
pub(crate) fn segment_definition<T: serde::de::DeserializeOwned>(path: &Path) -> T {
    serde_json::from_slice(&segment_reader(path).user_metadata()["market_definition"])
        .expect("the segment carries a market definition")
}

pub(crate) fn segment_event_types(path: &Path) -> Vec<String> {
    use apache_avro::types::Value;

    segment_reader(path)
        .map(|row| match row.unwrap() {
            Value::Record(fields) => fields
                .into_iter()
                .find(|(name, _)| name == "eventType")
                .and_then(|(_, value)| match value {
                    Value::Enum(_, label) => Some(label),
                    _ => None,
                })
                .expect("eventType enum"),
            other => panic!("expected record, got {other:?}"),
        })
        .collect()
}

/// Read fields directly from the recorder, before any replay normalization.
pub(crate) fn archived_rows(path: &Path) -> Vec<JsonValue> {
    segment_reader(path)
        .map(|row| apache_avro::from_value(&row.unwrap()).unwrap())
        .collect()
}

/// The number of rows in the segment at `path`.
pub(crate) fn segment_rows(path: &Path) -> usize {
    segment_reader(path).count()
}

/// The packets replay builds for `instrument` from the archive under
/// `market_data_root`, from ten minutes before now to a minute after.
pub(crate) fn replay_recent(
    market_data_root: &Path,
    instrument: &str,
) -> anyhow::Result<Vec<monte_engine::MarketDataPacket>> {
    let now = crate::recorder_common::now_timestamp_ns()?;
    let reader =
        crate::replay::HistoricalMarketDataReader::new(Some(market_data_root.to_path_buf()))?;
    reader.load_packets(
        &monte_core::InstrumentId::from(instrument),
        (now - 600_000_000_000) as u64,
        (now + 60_000_000_000) as u64,
    )
}

/// The best bid, as price and size, of an Engine with default settings after
/// [`replay_recent`].
pub(crate) fn replayed_best_bid(market_data_root: &Path, instrument: &str) -> (f64, f64) {
    let id = monte_core::InstrumentId::from(instrument);
    let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
        &[],
        vec![id.clone()],
        &monte_signals::SignalRegistry::new(),
    )
    .unwrap();
    for packet in replay_recent(market_data_root, instrument).unwrap() {
        for update in packet.into_updates() {
            engine.on_update(update);
        }
    }
    let bid = engine.feeds[&id].best_bid().unwrap();
    (bid.price, bid.quantity)
}

/// Run `body` over a scratch root `name`, unregistered, with `entries` as the
/// recorded instruments (see [`write_recorded_instruments`]) and the
/// recorder variables reset, then `vars` set (a later entry wins). Removes
/// the root afterwards. `body` runs under [`with_env`], so must not call it.
pub(crate) fn with_recorder_env<T: serde::Serialize>(
    name: &str,
    entries: &[T],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let root = env::temp_dir().join(format!("{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let instruments = write_recorded_instruments(&root, entries);
    let market_data = root.join("market_data").to_string_lossy().into_owned();
    let mut all_vars = vec![
        ("MARKET_DATA_ROOT", Some(market_data.as_str())),
        ("DATA_DIR", None),
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
        (
            crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV,
            Some(instruments.as_str()),
        ),
        ("MARKET_DATA_CONFIG", None),
        ("WS_URL", None),
        ("RUN_SECONDS", None),
        ("CAPTURE_SECONDS", None),
        // The longest window, so a run stays in one segment (see `env_guard`).
        ("SEGMENT_SECONDS", Some("86400")),
        ("AVRO_CODEC", Some("null")),
        ("AVRO_ZSTD_LEVEL", None),
        // Scripted frames can wait for the environment lock and earlier
        // recorder runs. Keep their trades fresh unless a test overrides this.
        ("INITIAL_LOOKBACK_SECONDS", Some("60")),
    ];
    all_vars.extend_from_slice(RECORDER_DEFAULTS);
    all_vars.extend_from_slice(vars);
    with_env(&all_vars, || body(&root));
    let _ = std::fs::remove_dir_all(&root);
}

/// Run a recorder until it returns, failing after 20 seconds: that is the
/// hang a closed connection must not cause.
pub(crate) fn run_until_done<F>(
    runtime: &tokio::runtime::Runtime,
    run: impl FnOnce() -> F,
) -> anyhow::Result<()>
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(20), run())
            .await
            .unwrap_or_else(|_| Err(anyhow::anyhow!("recorder still running after 20s")))
    })
}

/// Check the reason for stopping so an unrelated startup error or the
/// harness timeout cannot satisfy a disconnect test.
#[track_caller]
pub(crate) fn assert_recorder_stops<F>(
    runtime: &tokio::runtime::Runtime,
    run: impl FnOnce() -> F,
    expected: &str,
) where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    let error = run_until_done(runtime, run).expect_err("recorder should stop");
    assert!(
        error.to_string().contains(expected),
        "expected {expected}, got {error:#}"
    );
}

pub(crate) fn decoded_envelopes(
    payloads: &Mutex<Vec<Vec<u8>>>,
) -> Vec<crate::live_consume::ParsedEnvelope> {
    let mut parser = crate::live_consume::MarketDataParser::default();
    payloads
        .lock()
        .unwrap()
        .iter()
        .filter_map(|raw| parser.parse(raw).expect("decode live envelope"))
        .collect()
}

pub(crate) fn captured_envelopes(
    payloads: &Mutex<Vec<Vec<u8>>>,
    instrument: &str,
    expected: usize,
) -> Vec<crate::live_consume::ParsedEnvelope> {
    use std::time::{Duration, Instant};
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let mut envelopes = decoded_envelopes(payloads);
        envelopes.retain(|env| env.meta.instrument.as_str() == instrument);
        if envelopes.len() >= expected || Instant::now() >= deadline {
            assert_eq!(envelopes.len(), expected, "{instrument} live envelopes");
            return envelopes;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub(crate) fn parity_signals(instrument: &str) -> Vec<monte_config::SignalConfig> {
    serde_json::from_value(serde_json::json!([
        {
            "id": "Microprice:book",
            "type": "Microprice",
            "instrument": instrument,
            "exclude_own_orders": true
        },
        {
            "id": "MarketDataCounter:updates",
            "type": "MarketDataCounter",
            "instrument": instrument,
            "mode": "updates"
        },
        {
            "id": "TradePacketAccumulatorImpulse:flow",
            "type": "TradePacketAccumulatorImpulse",
            "instrument": instrument,
            "attr": "signed_quantity"
        },
        {
            "id": "AggressorTradeImpulse:count",
            "type": "AggressorTradeImpulse",
            "instrument": instrument,
            "attr": "count"
        }
    ]))
    .unwrap()
}

/// [`assert_live_replay_equivalence`] for everything a recorder published on
/// `instrument` and archived under `market_data_root` in the last minutes.
pub(crate) fn assert_live_matches_archive(
    payloads: &Mutex<Vec<Vec<u8>>>,
    market_data_root: &Path,
    instrument: &str,
) {
    let replay = replay_recent(market_data_root, instrument).unwrap();
    let live = captured_envelopes(payloads, instrument, replay.len());
    assert_live_replay_equivalence(instrument.into(), live, replay, &parity_signals(instrument));
}

/// Check that `AggressorTradeImpulse` counts the trades in `packets` as one
/// taker order with `fills` fills. One order can fill both Retail Price
/// Improvement (RPI) and ordinary orders.
pub(crate) fn assert_one_aggressor_order(
    instrument: &monte_core::InstrumentId,
    packets: &[monte_engine::MarketDataPacket],
    fills: usize,
) {
    use monte_signals::{SignalGraph, SignalRegistry, SignalValue};

    let config = serde_json::from_value(serde_json::json!({
        "id": "count",
        "type": "AggressorTradeImpulse",
        "instrument": instrument.as_str(),
        "attr": "count"
    }))
    .unwrap();
    let mut graph = SignalGraph::from_configs(&[config], &SignalRegistry::with_builtins()).unwrap();
    for update in packets.iter().flat_map(|packet| packet.updates()) {
        graph.on_market_data_update(update);
    }
    assert_eq!(
        graph.signal_value(&monte_core::SignalId::from("count")),
        Some(SignalValue::Number(fills as f64)),
        "fills of one taker order"
    );
}

/// Compare a single market's live envelopes with its archived rows.
/// Flat book updates carry venue time once per envelope, on the last row.
/// Keep the original packets intact for the Engine comparison.
pub(crate) fn assert_live_replay_equivalence(
    instrument: monte_core::InstrumentId,
    live: Vec<crate::live_consume::ParsedEnvelope>,
    replay: Vec<monte_engine::MarketDataPacket>,
    signals: &[monte_config::SignalConfig],
) {
    use monte_engine::MarketDataEngine;
    use monte_signals::SignalRegistry;

    assert!(!replay.is_empty());
    assert_eq!(live.len(), replay.len(), "packet count");
    let build = || {
        MarketDataEngine::from_signal_configs(
            signals,
            [instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    };
    let mut live_engine = build();
    let mut replay_engine = build();
    for (i, (envelope, archived)) in live.into_iter().zip(replay).enumerate() {
        let packet = envelope
            .packet
            .unwrap_or_else(|| panic!("missing live packet {i}"));
        assert_eq!(packet.timestamp(), archived.timestamp(), "packet {i}");
        // Replay omits venue time when the recorder used receive time
        // for both timestamps (for example, a synthetic unseed marker).
        let last = &archived.updates().last().unwrap().header;
        assert_eq!(
            envelope.meta.event_ts_ns,
            Some(last.venue_timestamp_ns.unwrap_or(last.timestamp_ns)),
            "packet {i} venue time"
        );
        assert_eq!(
            packet.updates().len(),
            archived.updates().len(),
            "packet {i} update count"
        );
        for (j, (actual, expected)) in packet.updates().iter().zip(archived.updates()).enumerate() {
            let mut header = expected.header.clone();
            // Every trade keeps its own venue time, which groups the fills of one order.
            if header.source_exchange != monte_engine::SourceExchange::EdgeX
                && actual.header.venue_timestamp_ns.is_none()
                && !matches!(
                    expected.payload,
                    monte_engine::MarketDataUpdatePayload::PublicTrade(_)
                )
            {
                header.venue_timestamp_ns = None;
            }
            assert_eq!(actual.header, header, "packet {i} update {j}");
            assert_eq!(actual.payload, expected.payload, "packet {i} update {j}");
        }

        live_engine.on_packet_signal_notifications(packet);
        replay_engine.on_packet_signal_notifications(archived);
        live_engine.on_before_end_of_packet();
        replay_engine.on_before_end_of_packet();
        let a = live_engine.feeds.get(&instrument).unwrap();
        let b = replay_engine.feeds.get(&instrument).unwrap();
        assert_eq!(
            a.buy_book().levels(),
            b.buy_book().levels(),
            "packet {i} bids"
        );
        assert_eq!(
            a.sell_book().levels(),
            b.sell_book().levels(),
            "packet {i} asks"
        );
        for signal in signals {
            let id = signal.id.as_ref().unwrap();
            assert_eq!(
                live_engine.signal_snapshot(id).unwrap(),
                replay_engine.signal_snapshot(id).unwrap(),
                "packet {i} {id}"
            );
        }
        live_engine.on_after_packet();
        replay_engine.on_after_packet();
    }
}

pub(crate) async fn assert_recent_block_verification<V: crate::onchain::OnchainVenue>(
    number: u64,
    setup: impl FnOnce(String) -> (V, V::State),
) {
    use crate::onchain::BlockRef;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let server_hits = Arc::clone(&hits);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            server_hits.fetch_add(1, Ordering::SeqCst);
            let body = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"boom"}}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });

    let (venue, mut state) = setup(format!("http://{addr}"));

    let old = BlockRef {
        number,
        hash: format!("0x{:064x}", number),
        timestamp_ns: 1_700_000_000_000_000_000,
    };
    venue.verify(&mut state, &old).await.unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 0, "old block must not hit RPC");

    let now_ns = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let recent = BlockRef {
        number,
        hash: format!("0x{:064x}", number),
        timestamp_ns: now_ns,
    };
    venue.verify(&mut state, &recent).await.unwrap();
    assert!(
        hits.load(Ordering::SeqCst) > 0,
        "recent block must attempt RPC and swallow errors non-fatally"
    );
    server.abort();
}
