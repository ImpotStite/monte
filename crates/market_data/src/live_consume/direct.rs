//! Reading the live stream from a recorder on the same host, through shared
//! memory instead of NATS. The recorder's side, and the protocol, are in
//! `live_publish/direct.rs`.
use super::{NatsMessage, validate_nats_publish_subject};
use crate::live_publish::DIRECT_PROTOCOL_VERSION;
use crate::live_ring::{RingRead, RingReader};
use anyhow::{Context, Result, anyhow, bail, ensure};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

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

/// A connection to one recorder, subscribed to some of its subjects.
///
/// To wait on it beside other sources: call [`Self::clear_wakes`], then
/// [`Self::try_next`] until it finds nothing, then sleep until
/// [`Self::as_raw_fd`] is readable. In that order nothing published in
/// between is slept through.
pub struct DirectClient {
    stream: UnixStream,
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
    /// recorder's answer.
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
        let mut stream = UnixStream::connect(path)
            .with_context(|| format!("failed to connect {}", path.display()))?;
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
            .collect::<Result<_>>()?;
        Ok(Self {
            stream,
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

    /// Take the wakes the recorder has sent, without blocking. An error means
    /// the recorder is gone and [`Self::try_next`] has nothing left.
    pub fn clear_wakes(&mut self) -> Result<()> {
        let mut bytes = [0; 256];
        let lost = loop {
            match self.stream.read(&mut bytes) {
                Ok(0) => break anyhow!("the recorder closed the direct connection"),
                Ok(count) if count < bytes.len() => return Ok(()),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(()),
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
            let mut fd = libc::pollfd {
                fd: self.stream.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let millis = remaining.as_millis().clamp(1, libc::c_int::MAX as u128) as libc::c_int;
            // SAFETY: `fd` is one live pollfd for the call.
            if unsafe { libc::poll(&raw mut fd, 1, millis) } < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() != ErrorKind::Interrupted {
                    return Err(error).context("failed to wait on the direct connection");
                }
            }
        }
    }
}

impl AsRawFd for DirectClient {
    fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

impl Subscription {
    fn lapped(&self) -> DirectRead {
        DirectRead::Lapped {
            subject: self.subject.clone(),
        }
    }
}
