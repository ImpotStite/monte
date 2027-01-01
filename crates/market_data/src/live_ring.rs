//! One subject's live envelopes in shared memory: a recorder writes each
//! once, and any number of processes on the host read it.
//!
//! A ring is a file both sides map: a page of counters, then `capacity` bytes
//! of frames. Positions count bytes since the ring was made and only grow; a
//! position's place in the file is its remainder by `capacity`. The writer
//! never waits for readers. A reader that falls a whole ring behind finds its
//! next frame overwritten, says so ([`RingRead::Lapped`]), and carries on from
//! the newest.
//!
//! A frame is its payload's length and its publish order, a word each, then
//! the payload padded to a word. The publish order is the writer's to choose: a
//! reader of several rings compares it to tell which frame came first.
//!
//! The reader copies a frame while the writer may be overwriting it, then
//! checks whether it was: `reserved` moves before the first byte of a frame is
//! written, `committed` after the last. Both sides copy whole atomic words, so
//! the race is defined.
use anyhow::{Context, Result, ensure};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicU64, Ordering, fence},
    },
};

const WORD: usize = 8;
const HEADER_BYTES: usize = 4096;
/// Names the layout; change it when the layout changes.
const MAGIC: u64 = u64::from_le_bytes(*b"MONTERG1");
/// Word offsets into the header, each counter on a cache line of its own.
const MAGIC_WORD: usize = 0;
const CAPACITY_WORD: usize = 1;
const RESERVED_WORD: usize = 16;
const COMMITTED_WORD: usize = 32;
/// The words of a frame before its payload.
const FRAME_HEADER_BYTES: u64 = 2 * WORD as u64;

/// The most a new ring must leave free on its filesystem: `/run`, in a
/// deployment, which other services need too. A small one keeps a quarter.
const MAX_RESERVE_BYTES: u64 = 1 << 30;

/// A mapped ring file.
struct Mapping {
    words: *const AtomicU64,
    bytes: usize,
    capacity: u64,
}

// SAFETY: the mapping is only reached through atomic words, and is unmapped
// once, when its one owner drops.
unsafe impl Send for Mapping {}
// SAFETY: as above.
unsafe impl Sync for Mapping {}

impl Mapping {
    fn new(file: &File, capacity: u64, writable: bool) -> Result<Self> {
        let bytes = HEADER_BYTES + capacity as usize;
        let protection = if writable {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        // SAFETY: a new shared mapping of an open file of at least `bytes`,
        // which nothing truncates.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                bytes,
                protection,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if address == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error()).context("failed to map a live ring");
        }
        Ok(Self {
            words: address.cast(),
            bytes,
            capacity,
        })
    }

    fn header(&self, word: usize) -> &AtomicU64 {
        debug_assert!(word < HEADER_BYTES / WORD);
        // SAFETY: inside the header page, aligned, and mapped while `self` is.
        unsafe { &*self.words.add(word) }
    }

    /// The word at `position`, which is a multiple of the word size.
    fn word(&self, position: u64) -> &AtomicU64 {
        let offset = (position % self.capacity) as usize;
        // SAFETY: `offset` is below `capacity`, a multiple of the word size
        // like `position`, so the word is aligned and inside the mapping.
        unsafe { &*self.words.add((HEADER_BYTES + offset) / WORD) }
    }

    /// Whether the frame at `position` may have been written over. Call it
    /// after reading the frame's words.
    fn overwritten(&self, position: u64) -> bool {
        // Pairs with the fence in `write`: a reader that saw any byte of a
        // newer frame sees that frame's reservation.
        fence(Ordering::Acquire);
        self.header(RESERVED_WORD).load(Ordering::Relaxed) - position > self.capacity
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: the mapping `new` made, which nothing uses after this.
        unsafe { libc::munmap(self.words.cast_mut().cast(), self.bytes) };
    }
}

fn frame_bytes(payload: usize) -> u64 {
    FRAME_HEADER_BYTES + payload.next_multiple_of(WORD) as u64
}

/// Refuse `bytes` more on `file`'s filesystem if that would leave too little
/// for everything else that writes there.
fn ensure_room(file: &File, bytes: u64) -> Result<()> {
    // SAFETY: all zeros is a valid `statvfs`, which the call fills in.
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: an open descriptor and a live `statvfs` for the call.
    if unsafe { libc::fstatvfs(file.as_raw_fd(), &raw mut stat) } != 0 {
        return Err(std::io::Error::last_os_error()).context("failed to check for room");
    }
    let unit = stat.f_frsize as u64;
    let (total, free) = (stat.f_blocks as u64 * unit, stat.f_bavail as u64 * unit);
    ensure!(
        has_room(total, free, bytes),
        "too little room: {} of {} MiB free, some of which is kept for other services",
        free >> 20,
        total >> 20
    );
    Ok(())
}

fn has_room(total: u64, free: u64, bytes: u64) -> bool {
    // A tmpfs without a size limit reports no size.
    total == 0 || free >= bytes + (total / 4).min(MAX_RESERVE_BYTES)
}

/// The recorder's end. Dropping it removes the file; readers keep what they
/// mapped.
pub(crate) struct RingWriter {
    mapping: Mapping,
    path: PathBuf,
    /// Where the next frame goes.
    position: Mutex<u64>,
}

impl RingWriter {
    /// Make a ring file at `path`, for this user only, with room for
    /// `capacity` bytes of frames. Fails if the filesystem would be left with
    /// too little free.
    pub(crate) fn create(path: &Path, capacity: u64) -> Result<Self> {
        ensure!(
            capacity > 0 && capacity.is_multiple_of(WORD as u64),
            "a ring's capacity must be whole words"
        );
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("failed to create {}", path.display()))?;
        let filled = || -> Result<Mapping> {
            ensure_room(&file, HEADER_BYTES as u64 + capacity)?;
            // Take the memory now: a page the filesystem has no room for
            // would otherwise kill the recorder when it is first written.
            let zeros = vec![0; 1 << 20];
            let mut left = HEADER_BYTES + capacity as usize;
            while left > 0 {
                let count = left.min(zeros.len());
                file.write_all(&zeros[..count])
                    .with_context(|| format!("no room for {}", path.display()))?;
                left -= count;
            }
            Mapping::new(&file, capacity, true)
        }();
        let mapping = match filled {
            Ok(mapping) => mapping,
            Err(error) => {
                let _ = std::fs::remove_file(path);
                return Err(error);
            }
        };
        mapping
            .header(CAPACITY_WORD)
            .store(capacity, Ordering::Relaxed);
        mapping.header(MAGIC_WORD).store(MAGIC, Ordering::Release);
        Ok(Self {
            mapping,
            path: path.to_owned(),
            position: Mutex::new(0),
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Append `payload`. False if it is too long for the ring: more than half
    /// of it, which would lap readers that are barely behind.
    pub(crate) fn write(&self, publish_order: u64, payload: &[u8]) -> bool {
        let mapping = &self.mapping;
        let size = frame_bytes(payload.len());
        if size > mapping.capacity / 2 {
            return false;
        }
        let mut position = self.position.lock().unwrap_or_else(PoisonError::into_inner);
        let mut at = *position;
        let end = at + size;
        mapping.header(RESERVED_WORD).store(end, Ordering::Relaxed);
        // The reservation is visible before any byte of the frame.
        fence(Ordering::Release);
        let mut push = |word: u64| {
            mapping.word(at).store(word, Ordering::Relaxed);
            at += WORD as u64;
        };
        push(payload.len() as u64);
        push(publish_order);
        let (words, tail) = payload.as_chunks::<WORD>();
        for word in words {
            push(u64::from_ne_bytes(*word));
        }
        if !tail.is_empty() {
            let mut last = [0; WORD];
            last[..tail.len()].copy_from_slice(tail);
            push(u64::from_ne_bytes(last));
        }
        mapping.header(COMMITTED_WORD).store(end, Ordering::Release);
        *position = end;
        true
    }

    /// How many bytes of frames it holds.
    pub(crate) fn capacity(&self) -> u64 {
        self.mapping.capacity
    }

    /// How far the ring has been written.
    pub(crate) fn committed(&self) -> u64 {
        self.mapping.header(COMMITTED_WORD).load(Ordering::Acquire)
    }
}

impl Drop for RingWriter {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Open the ring file at `path` to read, with its capacity.
fn open_ring(path: &Path) -> Result<(File, u64)> {
    let mut file =
        File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut header = [0; 2 * WORD];
    file.read_exact(&mut header)
        .with_context(|| format!("{} is too short for a live ring", path.display()))?;
    let word = |index: usize| {
        u64::from_ne_bytes(header[index * WORD..][..WORD].try_into().expect("a word"))
    };
    ensure!(
        word(MAGIC_WORD) == MAGIC,
        "{} is not a live ring this build reads",
        path.display()
    );
    let capacity = word(CAPACITY_WORD);
    ensure!(
        capacity > 0
            && capacity.is_multiple_of(WORD as u64)
            && file.metadata()?.len() == HEADER_BYTES as u64 + capacity,
        "{} has the wrong size for a live ring",
        path.display()
    );
    Ok((file, capacity))
}

/// Sees whether a ring has been written, without reading it: maps only its
/// counters.
pub(crate) struct RingWatch {
    /// Holds no frames, so its capacity is 0.
    counters: Mapping,
    seen: u64,
}

impl RingWatch {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let (file, _) = open_ring(path)?;
        Ok(Self {
            counters: Mapping::new(&file, 0, false)?,
            seen: 0,
        })
    }

    /// Whether the ring was written since the last call, or for the first call,
    /// ever.
    pub(crate) fn moved(&mut self) -> bool {
        let committed = self.counters.header(COMMITTED_WORD).load(Ordering::Acquire);
        std::mem::replace(&mut self.seen, committed) != committed
    }
}

/// What a reader found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RingRead<T> {
    Empty,
    Frame(T),
    /// The writer overwrote frames this reader had not read. It continues
    /// from the newest.
    Lapped,
}

/// One reader of a ring, at its own place in it.
pub(crate) struct RingReader {
    mapping: Mapping,
    position: u64,
}

impl RingReader {
    /// Open the ring at `path`, to read what is written from now on.
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let (file, capacity) = open_ring(path)?;
        let mapping = Mapping::new(&file, capacity, false)?;
        let position = mapping.header(COMMITTED_WORD).load(Ordering::Acquire);
        Ok(Self { mapping, position })
    }

    /// Whether everything written has been read.
    pub(crate) fn is_empty(&self) -> bool {
        self.mapping.header(COMMITTED_WORD).load(Ordering::Acquire) == self.position
    }

    /// The next frame's publish order, leaving the frame to be read.
    pub(crate) fn peek(&mut self) -> RingRead<u64> {
        match self.next_header() {
            RingRead::Frame((_, publish_order)) => RingRead::Frame(publish_order),
            RingRead::Empty => RingRead::Empty,
            RingRead::Lapped => RingRead::Lapped,
        }
    }

    /// Read the next frame's payload.
    pub(crate) fn read(&mut self) -> RingRead<Vec<u8>> {
        let length = match self.next_header() {
            RingRead::Frame((length, _)) => length,
            RingRead::Empty => return RingRead::Empty,
            RingRead::Lapped => return RingRead::Lapped,
        };
        let mut payload = vec![0; length.next_multiple_of(WORD)];
        let mut at = self.position + FRAME_HEADER_BYTES;
        for bytes in payload.as_chunks_mut::<WORD>().0 {
            *bytes = self.mapping.word(at).load(Ordering::Relaxed).to_ne_bytes();
            at += WORD as u64;
        }
        if self.mapping.overwritten(self.position) {
            return self.lapped();
        }
        payload.truncate(length);
        self.position = at;
        RingRead::Frame(payload)
    }

    /// The next frame's payload length and publish order, both known to be whole.
    fn next_header(&mut self) -> RingRead<(usize, u64)> {
        let committed = self.mapping.header(COMMITTED_WORD).load(Ordering::Acquire);
        if committed == self.position {
            return RingRead::Empty;
        }
        let word = |at| self.mapping.word(at).load(Ordering::Relaxed);
        let length = word(self.position);
        let publish_order = word(self.position + WORD as u64);
        if self.mapping.overwritten(self.position) {
            return self.lapped();
        }
        RingRead::Frame((length as usize, publish_order))
    }

    fn lapped<T>(&mut self) -> RingRead<T> {
        self.position = self.mapping.header(COMMITTED_WORD).load(Ordering::Acquire);
        RingRead::Lapped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring(name: &str, capacity: u64) -> (RingWriter, RingReader) {
        let path = std::env::temp_dir().join(format!("ring_{name}_{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let writer = RingWriter::create(&path, capacity).unwrap();
        let reader = RingReader::open(&path).unwrap();
        (writer, reader)
    }

    /// Frames of every length come back whole and in order, including those
    /// that run past the end of the file and on from its start.
    #[test]
    fn frames_come_back_whole_across_the_wrap() {
        let (writer, mut reader) = ring("wrap", 1024);
        for n in 0..500_usize {
            let payload = vec![n as u8; n % 97];
            assert!(writer.write(n as u64, &payload));
            assert_eq!(reader.peek(), RingRead::Frame(n as u64));
            assert_eq!(reader.read(), RingRead::Frame(payload));
        }
        assert_eq!(reader.read(), RingRead::Empty);
    }

    /// A reader starts at the present, falls behind by up to a ring without
    /// loss, and past that is told it lost frames and carries on.
    #[test]
    fn a_reader_that_falls_a_ring_behind_is_told() {
        let (writer, mut reader) = ring("behind", 1024);
        // 48 bytes of payload and 16 of header: 16 frames fill the ring.
        let frame = |n: u8| [n; 48];
        for n in 0..16 {
            writer.write(0, &frame(n));
        }
        let mut late = RingReader::open(writer.path()).unwrap();
        assert_eq!(late.read(), RingRead::Empty);
        assert_eq!(reader.read(), RingRead::Frame(frame(0).to_vec()));
        for n in 16..18 {
            writer.write(0, &frame(n));
        }
        assert_eq!(reader.peek(), RingRead::Lapped);
        assert_eq!(reader.read(), RingRead::Empty);
        writer.write(0, &frame(18));
        assert_eq!(reader.read(), RingRead::Frame(frame(18).to_vec()));
        for n in 16..19 {
            assert_eq!(late.read(), RingRead::Frame(frame(n).to_vec()));
        }
    }

    /// A new ring leaves a quarter of a small filesystem free, and a fixed
    /// amount of a large one.
    #[test]
    fn a_ring_leaves_room_for_others() {
        const MIB: u64 = 1 << 20;
        for (total, least) in [(1600, 400 + 16), (64 << 10, 1024 + 16)] {
            assert!(has_room(total * MIB, least * MIB, 16 * MIB));
            assert!(!has_room(total * MIB, least * MIB - 1, 16 * MIB));
        }
        assert!(has_room(0, 0, 16 * MIB), "no size limit");
    }

    /// A watch sees each write once, starting with what was already there.
    #[test]
    fn a_watch_sees_writes_without_reading_them() {
        let (writer, mut reader) = ring("watch", 1024);
        assert!(!RingWatch::open(writer.path()).unwrap().moved());
        writer.write(0, &[1; 8]);
        let mut watch = RingWatch::open(writer.path()).unwrap();
        for _ in 0..3 {
            assert!(watch.moved());
            assert!(!watch.moved());
            writer.write(0, &[1; 8]);
        }
        assert_eq!(reader.read(), RingRead::Frame(vec![1; 8]));
    }

    #[test]
    fn a_frame_too_long_for_the_ring_is_refused() {
        let (writer, mut reader) = ring("long", 1024);
        assert!(!writer.write(0, &[1; 512]));
        assert!(writer.write(0, &[2; 496]));
        assert_eq!(reader.read(), RingRead::Frame(vec![2; 496]));
    }

    /// Readers racing a writer that keeps lapping them never see a torn or
    /// reordered frame: only whole ones, and laps.
    #[test]
    fn racing_readers_never_see_a_torn_frame() {
        const FRAMES: u64 = 200_000;
        let (writer, reader) = ring("race", 4096);
        let mut readers = vec![reader];
        readers.push(RingReader::open(writer.path()).unwrap());
        let threads: Vec<_> = readers
            .into_iter()
            .map(|mut reader| {
                std::thread::spawn(move || {
                    let (mut last, mut frames, mut laps) = (0, 0, 0);
                    // The last frame is written until everyone has seen it.
                    while last < FRAMES {
                        match reader.read() {
                            RingRead::Empty => std::hint::spin_loop(),
                            RingRead::Lapped => laps += 1,
                            RingRead::Frame(payload) => {
                                let words = payload.as_chunks::<WORD>().0;
                                let n = u64::from_ne_bytes(words[0]);
                                assert_eq!(payload.len(), (1 + n as usize % 60) * WORD);
                                assert!(words.iter().all(|word| *word == words[0]));
                                assert!(n >= last, "{n} after {last}");
                                (last, frames) = (n, frames + 1);
                            }
                        }
                    }
                    (frames, laps)
                })
            })
            .collect();
        let mut n = 1;
        while threads.iter().any(|thread| !thread.is_finished()) {
            writer.write(n, &n.to_ne_bytes().repeat(1 + n as usize % 60));
            if n < FRAMES {
                n += 1;
            } else {
                std::thread::yield_now();
            }
        }
        for thread in threads {
            let (frames, laps) = thread.join().unwrap();
            assert!(frames > 0, "{laps} laps");
        }
    }

    #[test]
    fn only_a_ring_opens_and_the_writer_removes_its_file() {
        let (writer, _reader) = ring("file", 1024);
        let path = writer.path().to_owned();
        assert!(RingWriter::create(&path, 1024).is_err(), "already there");
        drop(writer);
        assert!(!path.exists());
        std::fs::write(&path, [0; 8192]).unwrap();
        let error = RingReader::open(&path).err().unwrap();
        assert!(error.to_string().contains("not a live ring"), "{error:#}");
        std::fs::remove_file(&path).unwrap();
    }
}
