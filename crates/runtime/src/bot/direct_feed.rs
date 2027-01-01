//! Market data from recorders on this host through shared memory, beside
//! whatever still comes through NATS.
//!
//! `feed_overrides.<instrument>.direct_socket` names a recorder's socket.
//! [`live_subjects`] splits the strategy's feeds between NATS and those
//! sockets, and [`DirectFeed`] is the live loop's source for both. A feed
//! arrives by one path only: a second copy would be applied twice.
//!
//! A recorder that restarts closes its connection. That stops the feeds read
//! from it, not the strategy: the loop gets [`DirectEvent::Lost`] and a thread
//! per socket connects again. It retries fast, because some venues send a
//! whole book only when their recorder subscribes, and a reader that is not
//! back by then never sees it.

use super::live::LiveFeed;
use super::*;
use crate::live_feed_health::{SubjectCheckPolicy, resolve_subjects};
use anyhow::Context;
use monte_market_data::live_consume::{
    DirectClient, DirectRead, NotListening, live_channels, market_data_subject_for_instrument,
    subject_matches, wait_readable,
};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

/// How long a recorder may take to answer a new connection.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);
/// Between attempts while nothing listens at the socket. An attempt then is one
/// failed system call, so this can be short.
const RETRY_ABSENT: Duration = Duration::from_millis(20);
/// The longest between attempts while something listens but the connection
/// fails, such as a recorder built for another protocol version. The wait
/// doubles up to it, so one that hung up as it stopped is tried again at once.
const MAX_RETRY_FAILING: Duration = Duration::from_secs(1);
/// How long nothing may listen before that is reported: a recorder that
/// restarts is back sooner.
const ABSENT_GRACE: Duration = Duration::from_secs(2);
/// Between reports that a socket still cannot be reached.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);
/// A connected feed that has sent nothing for this long is reported once: its
/// subject may be one the recorder never publishes. Longer than the minute
/// between a quiet market's book snapshots.
const QUIET_AFTER: Duration = Duration::from_secs(90);

/// How the strategy's feeds reach it.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct LiveSubjects {
    /// Subscribed through NATS.
    pub(super) nats: Vec<String>,
    /// Read straight from recorders, one entry per socket.
    pub(super) direct: Vec<DirectSource>,
}

/// One recorder's socket and what to read from it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DirectSource {
    pub(super) path: PathBuf,
    /// Each subject, with the feeds it carries.
    pub(super) subjects: Vec<(String, Vec<InstrumentId>)>,
}

impl LiveSubjects {
    /// For the startup lines: `md.a.b.default,md.c.d.default@/run/x/md.sock`.
    pub(super) fn describe(&self) -> String {
        let direct = self.direct.iter().flat_map(|source| {
            source
                .subjects
                .iter()
                .map(|(subject, _)| format!("{subject}@{}", source.path.display()))
        });
        self.nats
            .iter()
            .cloned()
            .chain(direct)
            .collect::<Vec<_>>()
            .join(",")
    }
}

/// Split the strategy's feeds between NATS and the recorders' sockets.
/// `configured_subjects` (`--subject`) replaces the NATS subjects only.
pub(super) fn live_subjects(
    config: &RuntimeConfig,
    configured_subjects: &[String],
) -> Result<LiveSubjects, CliError> {
    const NO_FEEDS: &str = "shadow-live requires at least one strategy feed or --subject";
    let mut nats_feeds = Vec::with_capacity(config.strategy.feeds.len());
    let mut direct_feeds = Vec::new();
    for feed in &config.strategy.feeds {
        let Some(instrument) = feed.params.get("instrument").and_then(Value::as_str) else {
            if configured_subjects.is_empty() {
                return Err(CliError::Shadow(
                    "strategy feed is missing string instrument".to_owned(),
                ));
            }
            continue;
        };
        let instrument = InstrumentId::from(instrument);
        let socket = config
            .feed_overrides
            .get(&instrument)
            .and_then(|settings| settings.direct_socket.clone());
        match socket {
            Some(path) => direct_feeds.push((instrument, path)),
            None => nats_feeds.push(instrument),
        }
    }
    let overrides = feed_overrides::subject_overrides(config);
    let resolve = |instruments: &[InstrumentId], configured: &[String]| {
        resolve_subjects(
            instruments,
            config.onchain_blocks,
            &overrides,
            configured,
            SubjectCheckPolicy::bot(),
            NO_FEEDS,
        )
        .map_err(CliError::Shadow)
    };
    let nats =
        if nats_feeds.is_empty() && configured_subjects.is_empty() && !direct_feeds.is_empty() {
            Vec::new()
        } else {
            resolve(&nats_feeds, configured_subjects)?.subscribe
        };

    let mut by_path: BTreeMap<String, BTreeMap<String, Vec<InstrumentId>>> = BTreeMap::new();
    for (instrument, path) in direct_feeds {
        let subject = resolve(std::slice::from_ref(&instrument), &[])?
            .expected_by_instrument
            .remove(&instrument)
            .expect("every feed resolves to a subject");
        if let Some(pattern) = nats
            .iter()
            .find(|pattern| delivers_feed(pattern, &instrument, &subject))
        {
            return Err(CliError::Shadow(format!(
                "feed {instrument} is read from its recorder's direct_socket, but NATS subject \
                 {pattern} delivers it too; a feed reads one stream, so narrow --subject or drop \
                 direct_socket"
            )));
        }
        let feeds = by_path.entry(path).or_default().entry(subject).or_default();
        if !feeds.contains(&instrument) {
            feeds.push(instrument);
        }
    }
    // One subject read from two sockets would also arrive twice.
    let mut seen = BTreeSet::new();
    for subject in by_path.values().flat_map(BTreeMap::keys) {
        if !seen.insert(subject.as_str()) {
            return Err(CliError::Shadow(format!(
                "{subject} is read from more than one direct_socket; use one"
            )));
        }
    }
    Ok(LiveSubjects {
        nats,
        direct: by_path
            .into_iter()
            .map(|(path, subjects)| DirectSource {
                path: PathBuf::from(path),
                subjects: subjects.into_iter().collect(),
            })
            .collect(),
    })
}

/// Whether a NATS subscription to `pattern` delivers `instrument`, on the
/// `subject` it is read from or on any other channel of its market.
fn delivers_feed(pattern: &str, instrument: &InstrumentId, subject: &str) -> bool {
    let named_channel = pattern
        .split('.')
        .nth(3)
        .filter(|channel| !matches!(*channel, "*" | ">"));
    subject_matches(pattern, subject)
        || live_channels(instrument)
            .iter()
            .copied()
            .chain(named_channel)
            .any(|channel| {
                subject_matches(
                    pattern,
                    &market_data_subject_for_instrument(instrument, channel),
                )
            })
}

/// What happened to a recorder's connection, for the loop to act on.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DirectEvent {
    /// Reading `path`, for the first time or again.
    Connected { path: PathBuf },
    /// `path` cannot be read yet; still trying.
    Unavailable { path: PathBuf, error: String },
    /// The recorder is gone. Its feeds get nothing until it is back, and what
    /// it published meanwhile is lost.
    Lost {
        path: PathBuf,
        instruments: Vec<InstrumentId>,
        error: String,
    },
    /// The loop fell so far behind on `subject` that messages were lost.
    Lapped { subject: String },
    /// Connected, but `subject` has never sent anything.
    Quiet { path: PathBuf, subject: String },
}

/// The live loop's market data when any of it comes straight from a recorder.
pub(super) struct DirectFeed {
    /// `None` when no feed is read through NATS.
    nats: Option<NatsClient>,
    readers: Vec<Reader>,
    /// The source looked at first next time: the one after the last that had
    /// something, so a busy source cannot starve the others. NATS is the one
    /// past the readers.
    next: usize,
    /// How long to spin before sleeping; see [`hybrid_spin_duration`].
    spin: Duration,
}

/// One recorder's connection, and the thread that makes it.
struct Reader {
    source: DirectSource,
    client: Option<DirectClient>,
    news: Receiver<ConnectNews>,
    connect: SyncSender<()>,
    stop: Arc<AtomicBool>,
    /// By subject, whether it has sent anything on any connection.
    heard: Vec<bool>,
    /// When to report the subjects still not heard.
    quiet_at: Option<Instant>,
    /// Events beyond the one a read returns.
    events: VecDeque<DirectEvent>,
}

enum ConnectNews {
    Connected(DirectClient),
    Failed(String),
}

impl DirectFeed {
    /// Start connecting to `sources`. Their threads inherit the calling
    /// thread's CPUs, so call this before pinning the loop.
    pub(super) fn start(
        nats: Option<NatsClient>,
        sources: Vec<DirectSource>,
        client_name: &str,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            nats,
            readers: sources
                .into_iter()
                .map(|source| Reader::start(source, client_name))
                .collect::<anyhow::Result<_>>()?,
            next: 0,
            spin: hybrid_spin_duration(),
        })
    }

    /// The next thing any source has, without waiting. `None` leaves every
    /// source with its wakes cleared and then looked at again, so sleeping on
    /// [`Self::fds`] misses nothing.
    fn poll(&mut self) -> anyhow::Result<Option<LiveRead>> {
        let sources = self.readers.len() + 1;
        for offset in 0..sources {
            let index = (self.next + offset) % sources;
            let read = match self.readers.get_mut(index) {
                Some(reader) => reader.poll(),
                None => match &mut self.nats {
                    Some(client) => client
                        .next_message_busy_poll(Instant::now())?
                        .map(LiveRead::Message),
                    None => None,
                },
            };
            if read.is_some() {
                self.next = (index + 1) % sources;
                return Ok(read);
            }
        }
        Ok(None)
    }

    fn fds(&self) -> Vec<RawFd> {
        let readers = self
            .readers
            .iter()
            .filter_map(|reader| reader.client.as_ref());
        #[allow(unused_mut)]
        let mut fds: Vec<RawFd> = readers
            .flat_map(DirectClient::fds)
            .chain(self.nats.as_ref().map(AsRawFd::as_raw_fd))
            .collect();
        // Elsewhere the wake has no fd, so what it announces waits for the
        // next message or the timeout.
        #[cfg(target_os = "linux")]
        fds.extend(live_wake::installed().map(LiveWake::fd));
        fds
    }
}

impl LiveFeed for DirectFeed {
    fn has_pending_data(&mut self) -> anyhow::Result<bool> {
        let direct = self
            .readers
            .iter()
            .filter_map(|reader| reader.client.as_ref())
            .any(DirectClient::has_pending);
        Ok(direct
            || match &mut self.nats {
                Some(client) => client.has_pending_data()?,
                None => false,
            })
    }

    fn next_message(&mut self, timeout: Duration, busy_poll: bool) -> anyhow::Result<LiveRead> {
        let start = Instant::now();
        let deadline = start + timeout;
        let spin_until = if busy_poll {
            deadline
        } else {
            start + self.spin.min(timeout)
        };
        let woken = || live_wake::installed().is_some_and(LiveWake::is_pending);
        loop {
            if let Some(read) = self.poll()? {
                return Ok(read);
            }
            if woken() {
                return Ok(LiveRead::VenueWoke);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(LiveRead::Idle);
            }
            if now < spin_until {
                std::hint::spin_loop();
                continue;
            }
            if self
                .nats
                .as_mut()
                .map_or(Ok(false), NatsClient::has_pending_data)?
            {
                // Part of a message, which the socket may not show again.
                continue;
            }
            if !wait_readable(&self.fds(), deadline - now)? {
                return Ok(LiveRead::Idle);
            }
            // Venue events go before a message that arrived with them.
            if woken() {
                return Ok(LiveRead::VenueWoke);
            }
        }
    }
}

impl Reader {
    fn start(source: DirectSource, client_name: &str) -> anyhow::Result<Self> {
        let (news_tx, news) = sync_channel(1);
        let (connect, connect_rx) = sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        let connector = Connector {
            path: source.path.clone(),
            client_name: client_name.to_owned(),
            subjects: source
                .subjects
                .iter()
                .map(|(subject, _)| subject.clone())
                .collect(),
            news: news_tx,
            stop: stop.clone(),
        };
        std::thread::Builder::new()
            .name("live-direct-connect".to_owned())
            .spawn(move || connector.run(&connect_rx))
            .context("failed to start a direct connection's thread")?;
        let _ = connect.send(());
        Ok(Self {
            heard: vec![false; source.subjects.len()],
            source,
            client: None,
            news,
            connect,
            stop,
            quiet_at: None,
            events: VecDeque::new(),
        })
    }

    fn poll(&mut self) -> Option<LiveRead> {
        if let Some(event) = self.events.pop_front() {
            return Some(LiveRead::Direct(event));
        }
        let Some(client) = &mut self.client else {
            return self.take_news().map(LiveRead::Direct);
        };
        if let Some(read) = client.try_next() {
            return Some(self.took(read));
        }
        // Wakes first, then the rings again: a message published in between
        // is either seen here or leaves a wake.
        if let Err(error) = client.clear_wakes() {
            self.client = None;
            self.quiet_at = None;
            let _ = self.connect.try_send(());
            return Some(LiveRead::Direct(DirectEvent::Lost {
                path: self.source.path.clone(),
                instruments: self.instruments(),
                error: format!("{error:#}"),
            }));
        }
        if let Some(read) = client.try_next() {
            return Some(self.took(read));
        }
        if self.quiet_at.is_some_and(|at| Instant::now() >= at) {
            self.quiet_at = None;
            for ((subject, _), heard) in self.source.subjects.iter().zip(&self.heard) {
                if !heard {
                    self.events.push_back(DirectEvent::Quiet {
                        path: self.source.path.clone(),
                        subject: subject.clone(),
                    });
                }
            }
            return self.events.pop_front().map(LiveRead::Direct);
        }
        None
    }

    fn took(&mut self, read: DirectRead) -> LiveRead {
        match read {
            DirectRead::Message(message) => {
                // The client numbers its subscriptions from one, in our order.
                let index = message.subscription_id as usize - 1;
                self.heard[index] = true;
                LiveRead::DirectMessage(message)
            }
            DirectRead::Lapped { subject } => LiveRead::Direct(DirectEvent::Lapped { subject }),
        }
    }

    fn take_news(&mut self) -> Option<DirectEvent> {
        let path = self.source.path.clone();
        Some(match self.news.try_recv().ok()? {
            ConnectNews::Connected(client) => {
                self.client = Some(client);
                self.quiet_at = self
                    .heard
                    .contains(&false)
                    .then(|| Instant::now() + QUIET_AFTER);
                DirectEvent::Connected { path }
            }
            ConnectNews::Failed(error) => DirectEvent::Unavailable { path, error },
        })
    }

    fn instruments(&self) -> Vec<InstrumentId> {
        self.source
            .subjects
            .iter()
            .flat_map(|(_, instruments)| instruments.iter().cloned())
            .collect()
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

/// Connects to one socket, off the loop's thread: connecting waits for the
/// recorder's answer and maps its memory.
struct Connector {
    path: PathBuf,
    client_name: String,
    subjects: Vec<String>,
    news: SyncSender<ConnectNews>,
    stop: Arc<AtomicBool>,
}

impl Connector {
    /// Connect once per request, however long that takes, until the reader is
    /// dropped.
    fn run(&self, requests: &Receiver<()>) {
        while requests.recv().is_ok() {
            let mut report_at: Option<Instant> = None;
            let mut last_cause = Default::default();
            let mut retry = RETRY_ABSENT;
            let client = loop {
                if self.stop.load(Ordering::Acquire) {
                    return;
                }
                let error = match DirectClient::connect(
                    &self.path,
                    &self.client_name,
                    &self.subjects,
                    ANSWER_TIMEOUT,
                ) {
                    Ok(client) => break client,
                    Err(error) => error,
                };
                // Only then is a retry free: the recorder makes rings for a
                // connection that fails later, and frees them again.
                let absent = error.is::<NotListening>();
                // Without what lies between, which can name the ring files:
                // those differ on every attempt.
                let cause = (error.to_string(), error.root_cause().to_string());
                let error = format!("{error:#}");
                let now = Instant::now();
                let grace = if absent { ABSENT_GRACE } else { Duration::ZERO };
                let due = now >= *report_at.get_or_insert(now + grace)
                    || (!absent && cause != last_cause);
                if due {
                    report_at = Some(now + REPORT_INTERVAL);
                    last_cause = cause;
                    if self.news.send(ConnectNews::Failed(error)).is_err() {
                        return;
                    }
                    live_wake::wake();
                }
                std::thread::sleep(retry);
                retry = if absent {
                    RETRY_ABSENT
                } else {
                    (retry * 2).min(MAX_RETRY_FAILING)
                };
            };
            if self.news.send(ConnectNews::Connected(client)).is_err() {
                return;
            }
            live_wake::wake();
        }
    }
}

#[cfg(test)]
#[path = "direct_feed_tests.rs"]
pub(super) mod tests;
