//! Reading the live stream from a recorder on the same host, through shared
//! memory instead of NATS. The recorder's side, and the protocol, are in
//! `live_publish/direct.rs`.
use super::{NatsMessage, validate_nats_publish_subject, wait_readable};
use crate::live_publish::DIRECT_PROTOCOL_VERSION;
use crate::live_ring::{RingRead, RingReader};
use anyhow::{Context, Result, anyhow, bail, ensure};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod peer_process;

/// How often to look whether the recorder's process has ended, while nothing
/// arrives. A strategy that spins looks for wakes all the time, and this would
/// double its system calls.
const PROCESS_CHECK_EVERY: Duration = Duration::from_millis(10);

/// What reading a recorder directly came to.
#[derive(Debug, PartialEq, Eq)]
pub enum DirectRead {
    Message(NatsMessage),
    /// This reader fell so far behind on `subject` that messages it had not
    /// read are gone. Its next message comes after the hole.
    Lapped {
        subject: String,
    },
}

/// Why [`DirectClient::connect`] failed when nothing serves the socket, as while
/// a recorder restarts. Any other failure is one a recorder did work for, or a
/// setup mistake.
#[derive(Debug)]
pub struct NotListening(PathBuf);

impl std::fmt::Display for NotListening {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "nothing is listening at {}", self.0.display())
    }
}

/// A connection to one recorder, subscribed to some of its subjects.
///
/// To wait on it beside other sources: call [`Self::clear_wakes`], then
/// [`Self::try_next`] until it finds nothing, then sleep until one of
/// [`Self::fds`] is readable. In that order nothing published in
/// between is slept through.
pub struct DirectClient {
    stream: UnixStream,
    /// The recorder's process, readable once it has ended. The connection alone
    /// does not show that: the host's waker may hold a copy of the recorder's
    /// end, and keep it open if it hangs. `None` only off Linux, where there is
    /// no waker.
    process: Option<OwnedFd>,
    /// When to look at `process` next.
    check_process_at: Instant,
    subscriptions: Vec<Subscription>,
}

struct Subscription {
    subject: String,
    ring: RingReader,
}

impl DirectClient {
    /// Connect to the recorder whose socket is at `path` and subscribe to
    /// `subjects`, each a market's exact subject. Everything published on
    /// them once this returns is delivered. `timeout` bounds each wait for the
    /// recorder's answer. The error is [`NotListening`] if there is no recorder.
    pub fn connect(
        path: &Path,
        client_name: &str,
        subjects: &[String],
        timeout: Duration,
    ) -> Result<Self> {
        ensure!(
            !client_name.is_empty() && !client_name.contains(char::is_whitespace),
            "invalid direct client name {client_name:?}"
        );
        let mut request = format!("HELLO {DIRECT_PROTOCOL_VERSION} {client_name}\n");
        for subject in subjects {
            validate_nats_publish_subject(subject, "subject")?;
            request.push_str(&format!("SUB {subject}\n"));
        }
        let mut stream = UnixStream::connect(path).map_err(|error| match error.kind() {
            ErrorKind::NotFound | ErrorKind::ConnectionRefused => {
                anyhow!(error).context(NotListening(path.to_owned()))
            }
            _ => anyhow!(error).context(format!("failed to connect {}", path.display())),
        })?;
        // Before the recorder's answers, which show it had not ended by now, so
        // this is its process and not a later one with the same number. Without
        // it a strategy could keep quoting after the recorder was killed.
        let process = peer_process::open(&stream).with_context(|| {
            format!(
                "can't watch the process of the recorder at {}",
                path.display()
            )
        })?;
        stream.set_write_timeout(Some(timeout))?;
        // A recorder that refuses may hang up first; its answer says why.
        let sent = stream.write_all(request.as_bytes());
        // Every answer is read before any ring is opened: a refusal ends the
        // connection, and with it the rings already offered.
        let mut rings = Vec::with_capacity(subjects.len());
        // Bytes read ahead are only wakes, for what the rings already hold.
        let mut answers = BufReader::new(&stream);
        let mut deadline = Instant::now() + timeout;
        while rings.len() < subjects.len() {
            // Wakes for the rings already answered do not extend the wait.
            let left = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !left.is_zero(),
                "no answer from the recorder at {} within {timeout:?}",
                path.display()
            );
            stream.set_read_timeout(Some(left))?;
            let mut line = String::new();
            let read = answers
                .read_line(&mut line)
                .with_context(|| format!("no answer from the recorder at {}", path.display()))?;
            ensure!(read > 0, "the recorder at {} hung up", path.display());
            let line = line.trim_end_matches('\n');
            if line.is_empty() {
                continue;
            }
            if let Some(reason) = line.strip_prefix("ERR ") {
                bail!("the recorder at {} refused: {reason}", path.display());
            }
            let subject = &subjects[rings.len()];
            let ring = line
                .strip_prefix("RING ")
                .and_then(|rest| rest.strip_prefix(subject.as_str())?.strip_prefix(' '))
                .ok_or_else(|| anyhow!("unexpected answer from the recorder: {line:?}"))?;
            rings.push(PathBuf::from(ring));
            deadline = Instant::now() + timeout;
        }
        sent.context("failed to subscribe")?;
        stream.set_nonblocking(true)?;
        let subscriptions = subjects
            .iter()
            .zip(&rings)
            .map(|(subject, ring)| {
                Ok(Subscription {
                    subject: subject.clone(),
                    ring: RingReader::open(ring)?,
                })
            })
            .collect::<Result<_>>()
            .with_context(|| {
                format!(
                    "can't read the shared memory of the recorder at {}",
                    path.display()
                )
            })?;
        Ok(Self {
            stream,
            process,
            check_process_at: Instant::now(),
            subscriptions,
        })
    }

    /// The oldest message waiting on any subject, by the order the recorder
    /// published them in, if there is one. Makes no system call.
    pub fn try_next(&mut self) -> Option<DirectRead> {
        let mut oldest: Option<(u64, usize)> = None;
        // A ring may be written just after it was found empty, and a later one
        // after that but before its turn. The recorder numbers messages
        // as it publishes them, so whatever is older than a message already
        // seen is there for a second look.
        for _ in 0..2 {
            for (index, subscription) in self.subscriptions.iter_mut().enumerate() {
                match subscription.ring.peek() {
                    RingRead::Empty => {}
                    RingRead::Lapped => return Some(subscription.lapped()),
                    RingRead::Frame(order) => {
                        if oldest.is_none_or(|(oldest, _)| order < oldest) {
                            oldest = Some((order, index));
                        }
                    }
                }
            }
            oldest?;
        }
        let (_, index) = oldest?;
        let subscription = &mut self.subscriptions[index];
        match subscription.ring.read() {
            RingRead::Frame(payload) => Some(DirectRead::Message(NatsMessage {
                subscription_id: index as u64 + 1,
                subject: subscription.subject.clone(),
                reply: None,
                payload,
            })),
            RingRead::Lapped => Some(subscription.lapped()),
            RingRead::Empty => None,
        }
    }

    /// Whether [`Self::try_next`] has something to return. Moves no reader:
    /// a ring says only once that it lapped one, and that is for `try_next`.
    pub fn has_pending(&self) -> bool {
        self.subscriptions
            .iter()
            .any(|subscription| !subscription.ring.is_empty())
    }

    /// Take the wakes the recorder has sent, without blocking. An error means
    /// the recorder is gone and [`Self::try_next`] has nothing left.
    pub fn clear_wakes(&mut self) -> Result<()> {
        let mut bytes = [0; 256];
        let lost = loop {
            match self.stream.read(&mut bytes) {
                Ok(0) => break anyhow!("the recorder closed the direct connection"),
                Ok(count) if count < bytes.len() => return Ok(()),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    if !self.process_ended()? {
                        return Ok(());
                    }
                    break anyhow!("the recorder's process ended");
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => break anyhow!(error).context("the direct connection failed"),
            }
        };
        // What it published before it went is still in the rings. The next
        // call fails again, once that is read.
        match self.subscriptions.iter().all(|s| s.ring.is_empty()) {
            true => Err(lost),
            false => Ok(()),
        }
    }

    /// Whether the recorder's process has ended, if it is time to look.
    fn process_ended(&mut self) -> Result<bool> {
        let Some(process) = &self.process else {
            return Ok(false);
        };
        let now = Instant::now();
        if now < self.check_process_at {
            return Ok(false);
        }
        self.check_process_at = now + PROCESS_CHECK_EVERY;
        wait_readable(&[process.as_raw_fd()], Duration::ZERO)
    }

    /// What to sleep on: one is readable when there is a wake to clear, or the
    /// recorder is gone.
    pub fn fds(&self) -> impl Iterator<Item = RawFd> {
        let process = self.process.as_ref().map(AsRawFd::as_raw_fd);
        std::iter::once(self.stream.as_raw_fd()).chain(process)
    }

    /// Wait up to `timeout` for the next message.
    pub fn next_timeout(&mut self, timeout: Duration) -> Result<Option<DirectRead>> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(read) = self.try_next() {
                return Ok(Some(read));
            }
            self.clear_wakes()?;
            if let Some(read) = self.try_next() {
                return Ok(Some(read));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            wait_readable(&self.fds().collect::<Vec<_>>(), remaining)?;
        }
    }
}

impl Subscription {
    fn lapped(&self) -> DirectRead {
        DirectRead::Lapped {
            subject: self.subject.clone(),
        }
    }
}
