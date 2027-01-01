//! One process that wakes the direct readers of every recorder on a host.
//!
//! A strategy that reads a recorder's shared memory sleeps between messages,
//! and something has to wake it. Without this, the recorder wakes its own
//! server thread, which wakes the strategy: two wakeups one after the other,
//! and a system call on the recorder's feed thread for every message. This
//! process instead never sleeps. It keeps looking at how far each ring has been
//! written, and wakes the readers of one that moved. The recorder only writes
//! its ring, so its cost does not depend on who reads.
//!
//! It takes a whole core, but one for the host, however many recorders and
//! strategies there are. It reads only the rings' counters, never a message.
//!
//! Strategies do not know about it. A recorder connects here, and hands over
//! the sockets its readers sleep on:
//!
//! ```text
//! HELLO 1 <name>
//! READER <id>          with the reader's socket attached
//! WATCH <id> <file>    answered by: WATCHING <id> <rings so far>
//!                               or: FAILED <id> <reason>
//! END <id>
//! ```
//!
//! One `WATCHING` can answer several `WATCH`es, and one that does not fit in the
//! socket is sent later.
//!
//! Anything else is answered by `ERR <reason>` and the end of the connection.
//! Empty lines from here say that this process is still running. A recorder that
//! hears none for a while, or loses the connection, wakes its readers itself
//! again. The recorder's side is [`WakerLink`].
//!
//! A copy of a reader's socket is held here, so when a recorder is killed, its
//! readers' connections stay open until this process lets go of them too. It does
//! so as soon as it sees that the recorder is gone, but not if it hangs, so
//! readers also watch the recorder's process (`live_consume::DirectClient`).
use crate::live_publish::SocketFile;
use crate::live_ring::RingWatch;
use anyhow::{Context, Result};
use std::{
    collections::VecDeque,
    io::{ErrorKind, Write},
    os::unix::net::UnixStream,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

mod link;
pub(crate) mod pass_fd;
mod watchdog;
pub(crate) use link::{Answer, WakerLink};
use watchdog::Watchdog;

/// The protocol's version, which a recorder's `HELLO` names.
const PROTOCOL_VERSION: u32 = 1;
/// The socket recorders connect to.
pub(crate) const SOCKET_ENV: &str = "MARKET_DATA_DIRECT_WAKER";
/// The CPU to run on.
const CPU_ENV: &str = "DIRECT_WAKER_CPU";
/// How often to look at the recorders' connections, which takes system calls,
/// unlike looking at the rings.
const SERVE_EVERY: Duration = Duration::from_millis(1);
/// How often to tell the recorders that this is running.
const HEARTBEAT_EVERY: Duration = Duration::from_millis(50);
/// How long a recorder waits to hear that before it does without.
const SILENT_AFTER: Duration = Duration::from_millis(250);
/// The most lines to act on for one recorder before looking at the rings again:
/// opening a ring takes a few system calls, and a strategy can have hundreds.
const LINES_PER_TURN: usize = 4;
/// The longest line a recorder may send.
const MAX_LINE_BYTES: usize = 8 << 10;

/// Serve the recorders on this host until the process is killed.
pub fn run_from_env() -> Result<()> {
    let path = std::env::var(SOCKET_ENV).with_context(|| format!("{SOCKET_ENV} is not set"))?;
    if let Ok(cpu) = std::env::var(CPU_ENV) {
        cpu.parse()
            .map_err(anyhow::Error::from)
            .and_then(crate::feed_thread::pin_feed_thread)
            .with_context(|| format!("{CPU_ENV}={cpu}"))?;
        eprintln!("pinned to cpu {cpu}");
    }
    let mut waker = Waker::listen(Path::new(&path))?;
    waker.watchdog = Watchdog::from_env()?;
    eprintln!("waking direct readers for the recorders that connect at {path}");
    waker.run(&AtomicBool::new(false));
    Ok(())
}

pub(crate) struct Waker {
    recorders: Vec<Recorder>,
    socket: SocketFile,
    unmapper: Unmapper,
    /// Restarts this process if it hangs, where systemd runs it.
    watchdog: Option<Watchdog>,
    /// How many readers it has, for a test to look at.
    #[cfg(test)]
    reader_count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

/// Where rings go to be unmapped, off the waker's thread. A recorder that has
/// gone can leave the waker with the last mapping of its rings, and unmapping
/// one then frees all its memory, which takes a millisecond or more. Every other
/// recorder's readers would wait for that.
type Unmapper = mpsc::Sender<Vec<RingWatch>>;

struct Recorder {
    /// As its `HELLO` names it; empty until then.
    name: String,
    stream: UnixStream,
    /// What it sent and has not been acted on.
    received: Vec<u8>,
    /// Sockets whose `READER` line has not been acted on, in the order sent.
    sockets: VecDeque<UnixStream>,
    readers: Vec<Reader>,
    unmapper: Unmapper,
}

/// Dropping it closes its socket at once, and leaves its rings to the
/// [`Unmapper`].
struct Reader {
    id: u64,
    stream: UnixStream,
    rings: Vec<RingWatch>,
    /// How many of them the recorder has been told of.
    answered: usize,
    /// A ring could not be opened. Later ones are left to the recorder too, so
    /// that a count says which ones are watched.
    failed: bool,
    unmapper: Unmapper,
}

impl Drop for Reader {
    fn drop(&mut self) {
        // Without the thread, they are unmapped here.
        let _ = self.unmapper.send(std::mem::take(&mut self.rings));
    }
}

fn spawn_unmapper() -> Result<Unmapper> {
    let (unmapper, rings) = mpsc::channel::<Vec<RingWatch>>();
    thread::Builder::new()
        .name("waker-unmap".to_owned())
        .spawn(move || {
            crate::feed_thread::leave_feed_cpu();
            rings.into_iter().for_each(drop);
        })
        .context("failed to spawn the thread that unmaps rings")?;
    Ok(unmapper)
}

impl Waker {
    pub(crate) fn listen(path: &Path) -> Result<Self> {
        Ok(Self {
            recorders: Vec::new(),
            socket: SocketFile::bind(path)?,
            unmapper: spawn_unmapper()?,
            watchdog: None,
            #[cfg(test)]
            reader_count: Default::default(),
        })
    }

    pub(crate) fn run(mut self, stop: &AtomicBool) {
        let mut serve_at = Instant::now();
        let mut heartbeat_at = serve_at;
        while !stop.load(Ordering::Relaxed) {
            let watching = self.wake_readers();
            let now = Instant::now();
            if now >= serve_at {
                if let Some(watchdog) = &mut self.watchdog {
                    watchdog.tend(now);
                }
                let heartbeat = now >= heartbeat_at;
                if heartbeat {
                    heartbeat_at = now + HEARTBEAT_EVERY;
                }
                let more = self.serve(heartbeat);
                serve_at = if more { now } else { now + SERVE_EVERY };
            } else if watching {
                std::hint::spin_loop();
            } else {
                // Nobody to be quick for.
                thread::sleep(SERVE_EVERY);
            }
        }
    }

    /// Wake every reader with a ring that moved. Returns whether there are any
    /// readers.
    fn wake_readers(&mut self) -> bool {
        let mut any = false;
        for reader in self.recorders.iter_mut().flat_map(|r| &mut r.readers) {
            any = true;
            let mut news = false;
            for ring in &mut reader.rings {
                news |= ring.moved();
            }
            if news {
                // A full socket already holds wakes it has not read, and a
                // closed one is the recorder's to notice.
                let _ = (&reader.stream).write(b"\n");
            }
        }
        any
    }

    /// Accept recorders and act on what they sent. Returns whether some of it
    /// is left for the next turn.
    fn serve(&mut self, heartbeat: bool) -> bool {
        while let Ok((stream, _)) = self.socket.listener.accept() {
            if stream.set_nonblocking(true).is_ok() {
                self.recorders
                    .push(Recorder::new(stream, self.unmapper.clone()));
            }
        }
        let mut more = false;
        self.recorders.retain_mut(|recorder| {
            if heartbeat {
                // A failure shows in the read below.
                let _ = (&recorder.stream).write(b"\n");
            }
            match recorder.serve() {
                Ok(left) => {
                    more |= left;
                    true
                }
                Err(reason) => {
                    eprintln!("recorder {:?} {reason}", recorder.name);
                    false
                }
            }
        });
        #[cfg(test)]
        self.reader_count.store(
            self.recorders.iter().map(|r| r.readers.len()).sum(),
            Ordering::Relaxed,
        );
        more
    }
}

impl Recorder {
    fn new(stream: UnixStream, unmapper: Unmapper) -> Self {
        Self {
            name: String::new(),
            stream,
            received: Vec::new(),
            sockets: VecDeque::new(),
            readers: Vec::new(),
            unmapper,
        }
    }

    /// Act on a few lines. Returns whether there are more, or why the
    /// connection ends.
    fn serve(&mut self) -> Result<bool, String> {
        if !self.received.contains(&b'\n') {
            self.receive()?;
        }
        for _ in 0..LINES_PER_TURN {
            let Some(end) = self.received.iter().position(|byte| *byte == b'\n') else {
                break;
            };
            let line: Vec<u8> = self.received.drain(..=end).collect();
            let line = String::from_utf8_lossy(&line[..end]).into_owned();
            if let Err(reason) = self.handle_line(&line) {
                let _ = (&self.stream).write(format!("ERR {reason}\n").as_bytes());
                return Err(format!("refused: {reason}"));
            }
        }
        self.answer();
        Ok(self.received.contains(&b'\n'))
    }

    /// Tell the recorder how many rings are watched for each reader, where that
    /// changed. What does not fit in the socket goes on a later turn: until the
    /// recorder hears it, it wakes the server thread for every message.
    fn answer(&mut self) {
        for reader in &mut self.readers {
            let rings = reader.rings.len();
            if rings == reader.answered {
                continue;
            }
            let answer = format!("WATCHING {} {rings}\n", reader.id);
            if (&self.stream).write(answer.as_bytes()).is_err() {
                break;
            }
            reader.answered = rings;
        }
    }

    fn receive(&mut self) -> Result<(), String> {
        let mut bytes = [0; 4096];
        match pass_fd::receive(&self.stream, &mut bytes) {
            Ok((0, _)) => return Err("disconnected".to_owned()),
            Ok((count, socket)) => {
                self.received.extend_from_slice(&bytes[..count]);
                self.sockets.extend(socket);
            }
            Err(error)
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
            Err(error) => return Err(format!("lost: {error}")),
        }
        if self.received.len() > MAX_LINE_BYTES && !self.received.contains(&b'\n') {
            return Err("sent a line that is too long".to_owned());
        }
        Ok(())
    }

    fn handle_line(&mut self, line: &str) -> Result<(), String> {
        let (command, rest) = line.split_once(' ').unwrap_or((line, ""));
        if command == "HELLO" {
            let (version, name) = rest.split_once(' ').unwrap_or((rest, ""));
            if version.parse() != Ok(PROTOCOL_VERSION) || name.is_empty() {
                return Err(format!(
                    "HELLO {rest}: this waker speaks version {PROTOCOL_VERSION}; run both from \
                     one build"
                ));
            }
            name.clone_into(&mut self.name);
            eprintln!("recorder {name:?} connected");
            return Ok(());
        }
        if self.name.is_empty() {
            return Err("expected HELLO".to_owned());
        }
        let (id, file) = rest.split_once(' ').unwrap_or((rest, ""));
        let id: u64 = id.parse().map_err(|_| format!("invalid line {line:?}"))?;
        match command {
            "READER" => {
                let stream = self
                    .sockets
                    .pop_front()
                    .ok_or("READER came without a socket")?;
                self.readers.push(Reader {
                    id,
                    stream,
                    rings: Vec::new(),
                    answered: 0,
                    failed: false,
                    unmapper: self.unmapper.clone(),
                });
            }
            "WATCH" => {
                let reader = self
                    .readers
                    .iter_mut()
                    .find(|reader| reader.id == id)
                    .ok_or_else(|| format!("no reader {id}"))?;
                if reader.failed {
                    return Ok(());
                }
                match RingWatch::open(Path::new(file)) {
                    // `Self::answer` says so.
                    Ok(ring) => reader.rings.push(ring),
                    Err(error) => {
                        reader.failed = true;
                        // Says which ring failed: the one after those watched.
                        self.answer();
                        // Only for the recorder's log, so it may be lost.
                        let answer = format!("FAILED {id} {error:#}\n");
                        let _ = (&self.stream).write(answer.as_bytes());
                    }
                }
            }
            "END" => self.readers.retain(|reader| reader.id != id),
            _ => return Err(format!("unknown command {command:?}")),
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "live_waker_tests.rs"]
pub(crate) mod tests;
