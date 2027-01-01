//! The direct path behind [`BestEffortNatsPublisher`]: envelopes read by
//! strategies on the same host out of shared memory, without the hop through
//! the NATS server.
//!
//! Each subject someone subscribes to has a [`RingWriter`]. The publishing
//! thread writes an envelope there once, however many read it, and at most
//! wakes the server thread, so its cost does not grow with the readers. The
//! server thread wakes the readers, one byte each on their connections. It
//! leaves making and freeing rings, which is slow, to a [`RingMaker`].
//!
//! Where the host runs a waker (`live_waker`), the server thread hands it the
//! readers' connections, and it does the waking. While it covers every reader,
//! publishing makes no system call and the server thread stays asleep. The
//! server thread takes over again as soon as the waker is gone.
//!
//! A reader connects to a Unix socket and sends lines:
//!
//! ```text
//! HELLO 1 <name>
//! SUB <subject>       answered by: RING <subject> <file>
//! ```
//!
//! Anything else is answered by `ERR <reason>` and the end of the connection.
//! After that the recorder sends only empty lines, each saying that a ring
//! may hold something new. The connection is what keeps a subscription, so
//! there is nothing to renew, and a recorder that stops ends every one. A
//! waker's copy can outlive a recorder that is killed, so a reader also watches
//! for the end of the recorder's process. The reader's side is
//! `live_consume::DirectClient`.
use super::{EnvelopeBody, now_unix_nanos};
use crate::live_consume::market_data_subject_for_instrument;
use crate::live_ring::RingWriter;
use crate::live_waker::{Answer, WakerLink};
use anyhow::{Context, Result, bail, ensure};
use monte_core::InstrumentId;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io::{ErrorKind, Read, Write},
    net::Shutdown,
    os::fd::{AsRawFd, RawFd},
    os::unix::{
        fs::{FileTypeExt, MetadataExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering, fence},
    },
    thread,
    time::{Duration, Instant},
};

/// The protocol's version, which a reader's `HELLO` names.
pub(crate) const PROTOCOL_VERSION: u32 = 1;
/// How much of a subject a reader may fall behind before it loses envelopes,
/// in MiB, unless [`RING_MIB_ENV`] says otherwise. The largest envelopes are
/// whole books: about 2 MB for the deepest, some 41,000 levels.
const DEFAULT_RING_MIB: u64 = 16;
/// Overrides [`DEFAULT_RING_MIB`] for every subject this recorder serves.
pub(super) const RING_MIB_ENV: &str = "MARKET_DATA_DIRECT_RING_MIB";
/// Overrides either for some instruments: `BINANCE.BTCUSDTP=16`, with commas
/// between them.
pub(super) const RING_MIB_OVERRIDES_ENV: &str = "MARKET_DATA_DIRECT_RING_MIB_OVERRIDES";
/// The sizes allowed, in MiB. An envelope over half a ring is dropped, so the
/// least barely takes the deepest books, but leaves room for most.
const RING_MIB_RANGE: std::ops::RangeInclusive<u64> = 4..=256;
/// The longest line a reader may send.
const MAX_LINE_BYTES: usize = 4 << 10;
/// How long to leave a failing `accept`, such as one out of file
/// descriptors, before trying again.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);
/// What ends the name of every ring file, after the socket's own name.
const RING_SUFFIX: &str = ".ring";

/// How large to make each subject's ring, in bytes.
pub(super) struct RingSizes {
    default: u64,
    /// By market: its subject up to the channel, so that every channel of an
    /// instrument gets the size set for it.
    markets: HashMap<String, u64>,
}

impl RingSizes {
    /// `bytes` for every subject.
    pub(super) fn all(bytes: u64) -> Self {
        Self {
            default: bytes,
            markets: HashMap::new(),
        }
    }

    /// From what [`RING_MIB_ENV`] and [`RING_MIB_OVERRIDES_ENV`] hold, where
    /// set.
    pub(super) fn from_settings(default: Option<&str>, overrides: Option<&str>) -> Result<Self> {
        let mut sizes = Self::all(match default {
            None => DEFAULT_RING_MIB << 20,
            Some(mib) => mib_to_bytes(mib).with_context(|| format!("{RING_MIB_ENV}={mib:?}"))?,
        });
        let entries = overrides.into_iter().flat_map(|all| all.split(','));
        for entry in entries {
            sizes
                .set(entry)
                .with_context(|| format!("{RING_MIB_OVERRIDES_ENV}: {entry:?}"))?;
        }
        Ok(sizes)
    }

    /// Add one `<instrument>=<MiB>` override.
    fn set(&mut self, entry: &str) -> Result<()> {
        let (instrument, mib) = entry
            .split_once('=')
            .filter(|(instrument, _)| instrument.contains('.'))
            .context("expected <instrument>=<MiB>, such as BINANCE.BTCUSDTP=16")?;
        let bytes = mib_to_bytes(mib)?;
        let subject = market_data_subject_for_instrument(&InstrumentId::from(instrument), "any");
        ensure!(
            self.markets
                .insert(market(&subject).to_owned(), bytes)
                .is_none(),
            "that market is already listed"
        );
        Ok(())
    }

    fn bytes(&self, subject: &str) -> u64 {
        *self.markets.get(market(subject)).unwrap_or(&self.default)
    }
}

/// A subject without its last token, the channel.
fn market(subject: &str) -> &str {
    subject
        .rsplit_once('.')
        .map_or(subject, |(market, _)| market)
}

fn mib_to_bytes(mib: &str) -> Result<u64> {
    mib.parse()
        .ok()
        .filter(|mib| RING_MIB_RANGE.contains(mib))
        .map(|mib: u64| mib << 20)
        .with_context(|| {
            format!(
                "the size must be a whole number of MiB from {} to {}",
                RING_MIB_RANGE.start(),
                RING_MIB_RANGE.end()
            )
        })
}

/// Serves envelopes to the readers connected to one Unix socket. Dropping it
/// disconnects them and removes the socket and the rings.
pub(super) struct DirectPublisher {
    path: PathBuf,
    shared: Arc<Shared>,
    /// Wakes the server thread with a byte, and stops it by closing.
    wake: UnixStream,
    server: Option<thread::JoinHandle<()>>,
}

/// What the publishing threads and the server thread share.
#[derive(Default)]
struct Shared {
    subjects: Mutex<Subjects>,
    /// How many subjects have a ring, readable without the lock so a recorder
    /// nobody reads directly pays one load per envelope. Changed only under
    /// the lock.
    count: AtomicUsize,
    /// Whether the server thread has a wake it has not acted on yet.
    woken: AtomicBool,
    /// Whether the host's waker wakes every reader for every ring it has, so
    /// that publishing need not. Changed only by the server thread.
    waker_covers: AtomicBool,
}

#[derive(Default)]
struct Subjects {
    rings: HashMap<String, Arc<RingWriter>>,
    /// Scratch for an envelope's payload, kept to reuse its allocation.
    payload: Vec<u8>,
    /// The last envelope's place in the order they were published in, across
    /// subjects. Not a time, since the clock can step back.
    publish_order: u64,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Subjects> {
        self.subjects.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl DirectPublisher {
    /// The process's publisher at `path`, listening from now on. An on-chain
    /// recorder publishes finalized and proposed blocks through a publisher
    /// each, and both serve the same readers.
    /// The first to ask sets the rings' sizes and the `waker`'s socket.
    pub(super) fn shared(path: &Path, sizes: RingSizes, waker: Option<&Path>) -> Result<Arc<Self>> {
        static LISTENING: Mutex<Vec<Weak<DirectPublisher>>> = Mutex::new(Vec::new());
        let mut listening = LISTENING.lock().unwrap_or_else(PoisonError::into_inner);
        listening.retain(|publisher| publisher.strong_count() > 0);
        if let Some(publisher) = listening
            .iter()
            .filter_map(Weak::upgrade)
            .find(|publisher| publisher.path == path)
        {
            return Ok(publisher);
        }
        let publisher = Arc::new(Self::listen(path, sizes, waker)?);
        listening.push(Arc::downgrade(&publisher));
        Ok(publisher)
    }

    /// Serve readers at `path`. `waker` is where the host's waker listens, if it
    /// has one.
    pub(super) fn listen(path: &Path, sizes: RingSizes, waker: Option<&Path>) -> Result<Self> {
        Self::listen_with(path, sizes, waker, RingWriter::create)
    }

    /// [`Self::listen`], with `make_ring` making a ring at a path, of a size in
    /// bytes.
    fn listen_with(
        path: &Path,
        sizes: RingSizes,
        waker: Option<&Path>,
        make_ring: impl Fn(&Path, u64) -> Result<RingWriter> + Send + 'static,
    ) -> Result<Self> {
        let socket = SocketFile::bind(path)?;
        let (wake, woken) = UnixStream::pair().context("failed to create the wake socket")?;
        wake.set_nonblocking(true)?;
        woken.set_nonblocking(true)?;
        let shared = Arc::new(Shared::default());
        let server = Server {
            readers: Vec::new(),
            next_reader: 1,
            accept_after: None,
            // Whoever reads its log knows the recorder by its socket.
            waker: waker.map(|waker| WakerLink::new(waker, path.display().to_string())),
            maker: RingMaker::spawn(make_ring, wake.try_clone()?)?,
            sizes,
            making: None,
            next_ring: now_unix_nanos(),
            woken,
            shared: shared.clone(),
            socket,
        };
        let server = thread::Builder::new()
            .name("live-direct".to_owned())
            .spawn(move || {
                crate::feed_thread::leave_feed_cpu();
                server.run()
            })
            .context("failed to spawn the direct readers' thread")?;
        Ok(Self {
            path: path.to_owned(),
            shared,
            wake,
            server: Some(server),
        })
    }

    /// Whether anyone reads `subject`.
    pub(super) fn wants(&self, subject: &str) -> bool {
        self.shared.count.load(Ordering::Acquire) > 0
            && self.shared.lock().rings.contains_key(subject)
    }

    /// Write the envelope for `subject`'s readers, if it has any, stamped as
    /// it goes out.
    pub(super) fn publish(&self, subject: &str, body: &EnvelopeBody) {
        self.publish_with_clock(subject, body, now_unix_nanos);
    }

    /// [`Self::publish`], with `now` telling the time.
    fn publish_with_clock(&self, subject: &str, body: &EnvelopeBody, now: impl FnOnce() -> u64) {
        if self.shared.count.load(Ordering::Acquire) == 0 {
            return;
        }
        let written = {
            let mut subjects = self.shared.lock();
            let Subjects {
                rings,
                payload,
                publish_order,
            } = &mut *subjects;
            let Some(ring) = rings.get(subject) else {
                return;
            };
            *publish_order += 1;
            payload.clear();
            body.write_payload(now(), payload);
            ring.write(*publish_order, payload)
                .then_some(())
                .ok_or(payload.len())
        };
        match written {
            // A server thread already on its way will see this envelope too.
            Ok(()) => {
                // Pairs with the fence in `Server::set_waker_covers`: either
                // this sees that the waker no longer covers every reader, or
                // the wakes sent then come after this envelope.
                fence(Ordering::SeqCst);
                if !self.shared.waker_covers.load(Ordering::Relaxed)
                    && !self.shared.woken.swap(true, Ordering::AcqRel)
                {
                    let _ = (&self.wake).write(&[0]);
                }
            }
            // Its readers see the gap in `publisher_sequence`.
            Err(bytes) => eprintln!(
                "dropped a {bytes}-byte envelope on {subject}: too long for direct readers"
            ),
        }
    }
}

impl Drop for DirectPublisher {
    fn drop(&mut self) {
        let _ = self.wake.shutdown(Shutdown::Both);
        if let Some(server) = self.server.take() {
            let _ = server.join();
        }
    }
}

/// The listening socket, whose file goes when it does.
pub(crate) struct SocketFile {
    pub(crate) listener: UnixListener,
    /// Absolute, since readers in other directories are told the rings' paths.
    path: PathBuf,
    inode: u64,
}

impl SocketFile {
    /// Listen at `path`, for this user only. Replaces the socket and rings a
    /// recorder that crashed left behind, but neither a socket still in use
    /// nor a file that is not one.
    pub(crate) fn bind(path: &Path) -> Result<Self> {
        match std::fs::symlink_metadata(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error).with_context(|| path.display().to_string()),
            Ok(found) if !found.file_type().is_socket() => {
                bail!("{} exists and is not a socket", path.display())
            }
            Ok(_) => match UnixStream::connect(path) {
                Ok(_) => bail!("{} is in use by another process", path.display()),
                Err(error) if error.kind() == ErrorKind::ConnectionRefused => {
                    std::fs::remove_file(path)
                        .with_context(|| format!("failed to replace {}", path.display()))?;
                }
                Err(error) => return Err(error).with_context(|| path.display().to_string()),
            },
        }
        // Bound as given: a relative path may be the only one short enough.
        let listener = UnixListener::bind(path)
            .with_context(|| format!("failed to listen at {}", path.display()))?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        let socket = Self {
            listener,
            path: std::path::absolute(path)?,
            inode: std::fs::symlink_metadata(path)?.ino(),
        };
        socket.remove_abandoned_rings()?;
        Ok(socket)
    }

    /// Where this socket's ring number `n` goes: beside it, under its name.
    fn ring_path(&self, n: u64) -> PathBuf {
        let mut name = self.path.clone().into_os_string();
        name.push(format!(".{n}{RING_SUFFIX}"));
        name.into()
    }

    /// Remove `<socket>.<number>.ring` files. The socket is this process's,
    /// so whoever made them is gone.
    fn remove_abandoned_rings(&self) -> Result<()> {
        let (Some(directory), Some(socket)) = (self.path.parent(), self.path.file_name()) else {
            return Ok(());
        };
        let prefix = format!("{}.", socket.to_string_lossy());
        for entry in std::fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let number = name
                .to_str()
                .and_then(|name| name.strip_prefix(&prefix)?.strip_suffix(RING_SUFFIX));
            if number.is_some_and(|number| number.parse::<u64>().is_ok()) {
                std::fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        // Leave a socket that has since replaced this one.
        if std::fs::symlink_metadata(&self.path).is_ok_and(|found| found.ino() == self.inode) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// The server thread: it accepts readers, gives them rings, and wakes them.
/// Fields drop in order: the socket goes last, once the rings are gone, so
/// that nobody replaces it before.
struct Server {
    readers: Vec<Reader>,
    /// The next reader's [`Reader::id`].
    next_reader: u64,
    /// When to look for new readers again, after failing to accept one.
    accept_after: Option<Instant>,
    /// The host's waker, if this recorder is to use one.
    waker: Option<WakerLink>,
    maker: RingMaker,
    sizes: RingSizes,
    /// The subject whose ring is being made. One at a time, so that a reader
    /// that leaves takes the requests not started with it.
    making: Option<String>,
    /// The next ring file's number. Counts from the time this started, so that
    /// a path given out by an earlier run never names another subject's ring.
    next_ring: u64,
    woken: UnixStream,
    shared: Arc<Shared>,
    socket: SocketFile,
}

struct Reader {
    /// Names it to the waker. Never reused.
    id: u64,
    /// As its `HELLO` names it, for logs; empty until then.
    name: String,
    stream: UnixStream,
    /// The start of a line still arriving.
    partial: Vec<u8>,
    /// Subjects it asked for and has no answer to yet, in the order asked,
    /// which is the order they are answered in.
    pending: VecDeque<String>,
    /// The number of the last ring made on its turn, 0 before the first.
    last_ring: u64,
    subscriptions: Vec<Subscription>,
    /// How many of its subscriptions, from the first, the waker was given.
    handed_over: usize,
    /// How many of those the waker said it wakes this reader for.
    waker_covers: usize,
    /// The connection is over, and this is about to be removed.
    ended: bool,
}

struct Subscription {
    subject: String,
    ring: Arc<RingWriter>,
    /// How far the ring had been written when its reader was last woken.
    woken_at: u64,
}

impl Server {
    fn run(mut self) {
        loop {
            let ready = match self.wait() {
                Ok(ready) => ready,
                Err(error) => {
                    eprintln!("direct market data stopped: {error}");
                    break;
                }
            };
            // Waking readers comes before anything slower.
            if ready[0] != 0 && !self.wake_readers() {
                break;
            }
            // Ended readers are removed below, so the indices hold until then.
            for (index, _) in ready[3..].iter().enumerate().filter(|(_, r)| **r != 0) {
                if let Err(reason) = self.serve(index) {
                    self.readers[index].end(&reason);
                }
            }
            self.take_made_ring();
            self.answer_readers();
            if self.readers.iter().any(|reader| reader.ended) {
                self.take_back_ended_readers();
                self.readers.retain(|reader| !reader.ended);
                self.drop_unread_rings();
            }
            self.use_waker();
            self.make_next_ring();
            if ready[1] != 0 {
                self.accept();
            }
        }
        self.shared.lock().rings.clear();
        self.shared.count.store(0, Ordering::Release);
    }

    /// Wait until something is ready: the wake, the listener, the waker, then
    /// each reader, in that order in the events returned. Ends early when the
    /// waker's connection is due for a look. The listener is left out
    /// until `accept_after`: a connection it could not accept keeps it ready.
    fn wait(&self) -> std::io::Result<Vec<libc::c_short>> {
        let paused = self
            .accept_after
            .map(|after| after.saturating_duration_since(Instant::now()))
            .filter(|left| !left.is_zero());
        // `poll` skips a negative descriptor.
        let listener = match paused {
            Some(_) => -1,
            None => self.socket.listener.as_raw_fd(),
        };
        let waker_due = self
            .waker
            .as_ref()
            .map(|waker| waker.due_at().saturating_duration_since(Instant::now()));
        // Rounded up, so as not to wake just before the time comes.
        let timeout = paused
            .into_iter()
            .chain(waker_due)
            .min()
            .map_or(-1, |left| left.as_millis() as libc::c_int + 1);
        let entry = |fd: RawFd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let mut waker = entry(self.waker.as_ref().map_or(-1, WakerLink::fd));
        if self.waker.as_ref().is_some_and(WakerLink::has_unsent) {
            waker.events |= libc::POLLOUT;
        }
        let mut fds = vec![entry(self.woken.as_raw_fd()), entry(listener), waker];
        fds.extend(self.readers.iter().map(|r| entry(r.stream.as_raw_fd())));
        // SAFETY: `fds` is a live slice of pollfd for the call.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout) };
        if rc < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != ErrorKind::Interrupted {
                return Err(error);
            }
            return Ok(vec![0; fds.len()]);
        }
        Ok(fds.iter().map(|fd| fd.revents).collect())
    }

    /// Wake every reader whose rings were written since its last wake, but for
    /// those the waker sees to. False once the publisher is gone.
    fn wake_readers(&mut self) -> bool {
        let mut bytes = [0; 64];
        match self.woken.read(&mut bytes) {
            Ok(0) => return false,
            Ok(_) => {}
            Err(error) if is_transient(&error) => {}
            Err(_) => return false,
        }
        // Cleared before looking at the rings: a publisher that writes after
        // the look finds it clear, and wakes this thread again.
        self.shared.woken.swap(false, Ordering::AcqRel);
        for reader in &mut self.readers {
            let mut news = false;
            for subscription in &mut reader.subscriptions[reader.waker_covers..] {
                let committed = subscription.ring.committed();
                news |= committed != subscription.woken_at;
                subscription.woken_at = committed;
            }
            if news {
                reader.wake();
            }
        }
        true
    }

    /// Hear from the waker, give it what readers have subscribed to since, and
    /// go without it if it is gone.
    fn use_waker(&mut self) {
        let Some(waker) = &mut self.waker else {
            return;
        };
        for answer in waker.tend() {
            // A reader that has since left is not found.
            match answer {
                Answer::Watching { id, rings } => {
                    if let Some(reader) = self.readers.iter_mut().find(|r| r.id == id) {
                        reader.waker_covers = rings.min(reader.handed_over);
                    }
                }
                Answer::Failed { id, reason } => {
                    if let Some(reader) = self.readers.iter().find(|r| r.id == id) {
                        eprintln!(
                            "the waker cannot wake direct reader {:?}: {reason}",
                            reader.name
                        );
                    }
                }
            }
        }
        if waker.is_connected() {
            for reader in &mut self.readers {
                let new = &reader.subscriptions[reader.handed_over..];
                if new.is_empty() {
                    continue;
                }
                let socket = (reader.handed_over == 0).then_some(&reader.stream);
                waker.watch(reader.id, socket, new.iter().map(|s| s.ring.path()));
                reader.handed_over = reader.subscriptions.len();
            }
        }
        waker.flush();
        // Also when handing over just failed.
        let mut lost_cover = false;
        if !waker.is_connected() {
            for reader in &mut self.readers {
                lost_cover |= reader.waker_covers > 0;
                (reader.handed_over, reader.waker_covers) = (0, 0);
            }
        }
        let covers = self.readers.iter().all(Reader::is_covered);
        self.set_waker_covers(covers, lost_cover);
    }

    /// Say whether the waker covers every reader. `lost_cover` is whether it
    /// covered any that it no longer does.
    fn set_waker_covers(&mut self, covers: bool, lost_cover: bool) {
        let changed = self.shared.waker_covers.swap(covers, Ordering::Relaxed) != covers;
        // Losing cover matters even when nothing changed: while the waker
        // covers only some readers, `wake_readers` leaves those to it.
        if covers || !(changed || lost_cover) {
            return;
        }
        // Pairs with the fence in `publish_with_clock`. An envelope published
        // before the change was seen woke nobody, so wake everybody for it.
        fence(Ordering::SeqCst);
        for reader in self.readers.iter().filter(|reader| !reader.is_covered()) {
            reader.wake();
        }
    }

    /// Have the waker let go of the readers that are about to be removed.
    fn take_back_ended_readers(&mut self) {
        let Some(waker) = &mut self.waker else {
            return;
        };
        for reader in self.readers.iter().filter(|r| r.ended && r.handed_over > 0) {
            waker.end(reader.id);
        }
    }

    fn accept(&mut self) {
        let accepted = self.socket.listener.accept().and_then(|(stream, _)| {
            stream.set_nonblocking(true)?;
            Ok(stream)
        });
        self.add_reader(accepted);
    }

    fn add_reader(&mut self, accepted: std::io::Result<UnixStream>) {
        match accepted {
            Ok(stream) => {
                self.readers.push(Reader {
                    id: self.next_reader,
                    name: String::new(),
                    stream,
                    partial: Vec::new(),
                    pending: VecDeque::new(),
                    last_ring: 0,
                    subscriptions: Vec::new(),
                    handed_over: 0,
                    waker_covers: 0,
                    ended: false,
                });
                self.next_reader += 1;
            }
            Err(error) if is_transient(&error) => {}
            Err(error) => {
                eprintln!("direct reader failed to connect: {error}");
                self.accept_after = Some(Instant::now() + ACCEPT_RETRY_DELAY);
            }
        }
    }

    /// Read what reader `index` sent and act on it. An error says why the
    /// connection ends.
    fn serve(&mut self, index: usize) -> Result<(), String> {
        let reader = &mut self.readers[index];
        let mut bytes = [0; 4096];
        match (&reader.stream).read(&mut bytes) {
            Ok(0) => return Err("disconnected".to_owned()),
            Ok(count) => reader.partial.extend_from_slice(&bytes[..count]),
            Err(error) if is_transient(&error) => return Ok(()),
            Err(error) => return Err(format!("lost: {error}")),
        }
        let received = std::mem::take(&mut reader.partial);
        let mut rest = received.as_slice();
        let mut handled = Ok(());
        while let Some(end) = rest.iter().position(|byte| *byte == b'\n') {
            let line = String::from_utf8_lossy(&rest[..end]);
            rest = &rest[end + 1..];
            handled = self.handle_line(index, line.trim_end());
            if handled.is_err() {
                break;
            }
        }
        if handled.is_ok() && rest.len() > MAX_LINE_BYTES {
            handled = Err("line too long".to_owned());
        }
        let reader = &mut self.readers[index];
        if let Err(reason) = handled {
            return Err(reader.refuse(&reason));
        }
        reader.partial = rest.to_vec();
        Ok(())
    }

    /// Act on one line of the protocol, or say why it is refused.
    fn handle_line(&mut self, index: usize, line: &str) -> Result<(), String> {
        let tokens: Vec<&str> = line.split_ascii_whitespace().collect();
        let reader = &mut self.readers[index];
        match tokens.as_slice() {
            ["HELLO", version, name] => {
                if version.parse() != Ok(PROTOCOL_VERSION) {
                    return Err(format!(
                        "protocol version {version}, this recorder speaks {PROTOCOL_VERSION}: \
                         run both from one build"
                    ));
                }
                reader.name = (*name).to_owned();
                Ok(())
            }
            _ if reader.name.is_empty() => Err("expected HELLO".to_owned()),
            ["SUB", subject] => self.subscribe(index, subject),
            _ => Err("unknown command".to_owned()),
        }
    }

    fn subscribe(&mut self, index: usize, subject: &str) -> Result<(), String> {
        if subject.split('.').any(|token| matches!(token, "*" | ">")) {
            return Err(format!("wildcard {subject}: name each subject"));
        }
        let reader = &mut self.readers[index];
        if reader.subscriptions.iter().any(|s| s.subject == subject)
            || reader.pending.iter().any(|pending| pending == subject)
        {
            return Err(format!("{subject} subscribed twice"));
        }
        reader.pending.push_back(subject.to_owned());
        Ok(())
    }

    /// Start writing the ring that was being made, if it is done and someone
    /// still wants it.
    fn take_made_ring(&mut self) {
        let Some(made) = self.maker.made() else {
            return;
        };
        let Some(subject) = self.making.take() else {
            return;
        };
        let mut waiting = self
            .readers
            .iter_mut()
            .filter(|reader| !reader.ended && reader.pending.contains(&subject))
            .peekable();
        match made {
            Ok(ring) if waiting.peek().is_none() => self.maker.free(vec![Arc::new(ring)]),
            Ok(ring) => {
                let mut subjects = self.shared.lock();
                subjects.rings.insert(subject, Arc::new(ring));
                self.shared
                    .count
                    .store(subjects.rings.len(), Ordering::Release);
            }
            Err(error) => {
                for reader in waiting {
                    let reason = reader.refuse(&format!("{subject}: {error:#}"));
                    reader.end(&reason);
                }
            }
        }
    }

    /// Answer each reader's requests, up to the first whose ring is not made.
    fn answer_readers(&mut self) {
        for reader in self.readers.iter_mut().filter(|reader| !reader.ended) {
            while let Some(subject) = reader.pending.front() {
                let Some(ring) = self.shared.lock().rings.get(subject).cloned() else {
                    break;
                };
                if let Err(reason) = reader.answer(ring) {
                    reader.end(&reason);
                    break;
                }
            }
        }
    }

    /// Have the next ring a reader waits for made, unless one already is.
    /// Call it after [`Self::answer_readers`], which leaves at the front of
    /// `pending` only subjects without a ring. Readers take turns, so that one
    /// asking for many does not keep the others waiting for all of them.
    fn make_next_ring(&mut self) {
        if self.making.is_some() {
            return;
        }
        let waiting = self.readers.iter_mut().filter(|r| !r.pending.is_empty());
        let Some(reader) = waiting.min_by_key(|reader| reader.last_ring) else {
            return;
        };
        reader.last_ring = self.next_ring;
        let Some(subject) = reader.pending.front().cloned() else {
            return;
        };
        self.maker.make(
            self.socket.ring_path(self.next_ring),
            self.sizes.bytes(&subject),
        );
        self.making = Some(subject);
        self.next_ring += 1;
    }

    /// Stop writing the subjects whose last reader has gone.
    fn drop_unread_rings(&mut self) {
        // Found without the lock, which a publisher would wait for.
        let read: HashSet<&str> = self
            .readers
            .iter()
            .flat_map(|reader| {
                let subscribed = reader.subscriptions.iter().map(|s| s.subject.as_str());
                subscribed.chain(reader.pending.iter().map(String::as_str))
            })
            .collect();
        let mut subjects = self.shared.lock();
        let unread: Vec<_> = subjects
            .rings
            .extract_if(|subject, _| !read.contains(subject.as_str()))
            .map(|(_, ring)| ring)
            .collect();
        self.shared
            .count
            .store(subjects.rings.len(), Ordering::Release);
        drop(subjects);
        if !unread.is_empty() {
            self.maker.free(unread);
        }
    }
}

impl Reader {
    /// Whether the waker wakes it for everything it reads.
    fn is_covered(&self) -> bool {
        self.waker_covers == self.subscriptions.len()
    }

    fn wake(&self) {
        // A full socket already holds wakes it has not read, and a closed one
        // shows when it is next polled.
        let _ = (&self.stream).write(b"\n");
    }

    /// Give it `ring` for the subject it has waited longest for.
    fn answer(&mut self, ring: Arc<RingWriter>) -> Result<(), String> {
        let Some(subject) = self.pending.pop_front() else {
            return Ok(());
        };
        let answer = format!("RING {subject} {}\n", ring.path().display());
        // A reader has room for these: it reads them before anything else.
        (&self.stream)
            .write_all(answer.as_bytes())
            .map_err(|error| format!("lost: {subject}: {error}"))?;
        eprintln!(
            "direct reader {:?} reads {subject} from a {} MiB ring",
            self.name,
            ring.capacity() >> 20
        );
        // From the start, so its first wake covers what is already there.
        self.subscriptions.push(Subscription {
            subject,
            ring,
            woken_at: 0,
        });
        Ok(())
    }

    /// Tell it why its connection is about to end. Returns that for the log.
    fn refuse(&self, reason: &str) -> String {
        let _ = (&self.stream).write_all(format!("ERR {reason}\n").as_bytes());
        format!("refused: {reason}")
    }

    /// Mark the connection over, for the server to remove.
    fn end(&mut self, reason: &str) {
        eprintln!("direct reader {:?} {reason}", self.name);
        self.ended = true;
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        // The waker may hold a copy, which would keep the connection open.
        let _ = self.stream.shutdown(Shutdown::Both);
    }
}

fn is_transient(error: &std::io::Error) -> bool {
    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted)
}

mod ring_maker;
use ring_maker::RingMaker;

#[cfg(test)]
#[path = "direct_tests.rs"]
mod tests;
