//! The waker by itself, and [`TestWaker`] for the recorder's tests, which cover
//! the two together (`live_publish/direct_tests.rs`).
use super::*;
use crate::live_ring::RingWriter;
use std::{
    io::{BufRead, BufReader},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize},
    },
    thread::JoinHandle,
};

/// A waker on a thread of this process.
pub(crate) struct TestWaker {
    path: PathBuf,
    stop: Arc<AtomicBool>,
    readers: Arc<AtomicUsize>,
    thread: Option<JoinHandle<()>>,
}

impl TestWaker {
    pub(crate) fn unstarted() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("waker_{}_{n}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self {
            path,
            stop: Arc::default(),
            readers: Arc::default(),
            thread: None,
        }
    }

    pub(crate) fn start() -> Self {
        Self::unstarted().restart()
    }

    pub(crate) fn restart(mut self) -> Self {
        let mut waker = Waker::listen(&self.path).unwrap();
        waker.reader_count = self.readers.clone();
        let stop = self.stop.clone();
        stop.store(false, Ordering::Relaxed);
        self.thread = Some(std::thread::spawn(move || waker.run(&stop)));
        self
    }

    pub(crate) fn stop(mut self) -> Self {
        self.join();
        self
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// How many readers it has.
    pub(crate) fn readers(&self) -> usize {
        self.readers.load(Ordering::Relaxed)
    }

    fn join(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

impl Drop for TestWaker {
    fn drop(&mut self) {
        self.join();
    }
}

/// What it does not understand ends the connection, with the reason.
#[test]
fn a_recorder_that_does_not_speak_the_protocol_is_refused() {
    let waker = TestWaker::start();
    for (sent, reason) in [
        ("HELLO 99 okx\n", "speaks version 1"),
        ("WATCH 1 /tmp/x\n", "expected HELLO"),
        ("HELLO 1 okx\nREADER 1\n", "without a socket"),
        ("HELLO 1 okx\nWATCH 1 /tmp/x\n", "no reader 1"),
        ("HELLO 1 okx\nEND x\n", "invalid line"),
        ("HELLO 1 okx\nJUMP 1\n", "unknown command"),
    ] {
        let mut stream = UnixStream::connect(waker.path()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(sent.as_bytes()).unwrap();
        let answer = BufReader::new(stream)
            .lines()
            .map(Result::unwrap)
            .find(|line| !line.is_empty())
            .unwrap();
        assert!(
            answer.starts_with("ERR ") && answer.contains(reason),
            "{sent:?}: {answer}"
        );
    }
}

/// A recorder that is slow to read still hears of every ring, once.
#[test]
fn an_answer_that_does_not_fit_is_sent_later() {
    use std::{io::Read, os::fd::AsFd};
    let file = std::env::temp_dir().join(format!("waker_answer_{}.ring", std::process::id()));
    let _ = std::fs::remove_file(&file);
    let ring = RingWriter::create(&file, 1024).unwrap();
    let (mut ours, theirs) = UnixStream::pair().unwrap();
    let (_reader, socket) = UnixStream::pair().unwrap();
    ours.set_nonblocking(true).unwrap();
    theirs.set_nonblocking(true).unwrap();
    while (&theirs).write(b"\n").is_ok() {}
    let mut recorder = Recorder::new(theirs, spawn_unmapper().unwrap());
    recorder.name = "slow".to_owned();
    let watch = format!("WATCH 1 {}\n", ring.path().display());
    let lines = format!("READER 1\n{watch}{watch}");
    pass_fd::send(&ours, lines.as_bytes(), socket.as_fd()).unwrap();
    let mut heard = || {
        let mut text = Vec::new();
        let error = ours.read_to_end(&mut text).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        String::from_utf8(text).unwrap().trim_start().to_owned()
    };
    assert_eq!(recorder.serve(), Ok(false));
    assert_eq!(recorder.readers[0].rings.len(), 2);
    assert_eq!(heard(), "");
    assert_eq!(recorder.serve(), Ok(false));
    assert_eq!(heard(), "WATCHING 1 2\n");
    assert_eq!(recorder.serve(), Ok(false));
    assert_eq!(heard(), "");
}

/// Rings are handed over to be unmapped elsewhere, and the socket is closed at
/// once, both when a reader leaves and when its recorder goes.
#[test]
fn rings_are_not_unmapped_on_the_wakers_thread() {
    use std::{io::Read, os::fd::AsFd};
    let file = std::env::temp_dir().join(format!("waker_unmap_{}.ring", std::process::id()));
    let _ = std::fs::remove_file(&file);
    let ring = RingWriter::create(&file, 1024).unwrap();
    let (ours, theirs) = UnixStream::pair().unwrap();
    theirs.set_nonblocking(true).unwrap();
    let (unmapper, unmapped) = mpsc::channel();
    let mut recorder = Recorder::new(theirs, unmapper);
    recorder.name = "leaves".to_owned();
    let watch = |recorder: &mut Recorder, id: u64| {
        let (reader, socket) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        let lines = format!("READER {id}\nWATCH {id} {}\n", ring.path().display());
        pass_fd::send(&ours, lines.as_bytes(), socket.as_fd()).unwrap();
        assert_eq!(recorder.serve(), Ok(false));
        reader
    };
    let mut leaves = watch(&mut recorder, 1);
    let mut stays = watch(&mut recorder, 2);
    (&ours).write_all(b"END 1\n").unwrap();
    assert_eq!(recorder.serve(), Ok(false));
    assert_eq!(leaves.read(&mut [0; 1]).unwrap(), 0);
    assert_eq!(unmapped.try_recv().unwrap().len(), 1);
    assert!(unmapped.try_recv().is_err());
    drop(recorder);
    assert_eq!(stays.read(&mut [0; 1]).unwrap(), 0);
    assert_eq!(unmapped.try_recv().unwrap().len(), 1);
}

/// Systemd hears from a waker that runs, and not from one that has stopped.
#[test]
fn systemd_hears_that_it_runs() {
    let path = std::env::temp_dir().join(format!("waker_notify_{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let systemd = std::os::unix::net::UnixDatagram::bind(&path).unwrap();
    systemd
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let unstarted = TestWaker::unstarted();
    let mut waker = Waker::listen(unstarted.path()).unwrap();
    waker.watchdog = Some(Watchdog::new(&path, Duration::from_millis(50)).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let thread = std::thread::spawn({
        let stop = stop.clone();
        move || waker.run(&stop)
    });
    let mut bytes = [0; 32];
    for _ in 0..3 {
        let count = systemd.recv(&mut bytes).unwrap();
        assert_eq!(&bytes[..count], b"WATCHDOG=1");
    }
    stop.store(true, Ordering::Relaxed);
    thread.join().unwrap();
    systemd.set_nonblocking(true).unwrap();
    while systemd.recv(&mut bytes).is_ok() {}
    std::thread::sleep(Duration::from_millis(50));
    assert!(systemd.recv(&mut bytes).is_err());
    std::fs::remove_file(&path).unwrap();
}

/// Sockets arrive with the lines they were sent with, however those are read.
#[test]
fn sockets_keep_their_order() {
    let (to, from) = UnixStream::pair().unwrap();
    let pairs = [(); 3].map(|()| UnixStream::pair().unwrap());
    for (n, (_, theirs)) in pairs.iter().enumerate() {
        use std::os::fd::AsFd;
        let line = format!("READER {n}\n");
        pass_fd::send(&to, line.as_bytes(), theirs.as_fd()).unwrap();
        (&to).write_all(b"plain\n").unwrap();
    }
    drop(to);
    let (mut text, mut sockets) = (Vec::new(), Vec::new());
    loop {
        let mut bytes = [0; 4];
        let (count, socket) = pass_fd::receive(&from, &mut bytes).unwrap();
        if count == 0 {
            break;
        }
        text.extend_from_slice(&bytes[..count]);
        sockets.extend(socket);
    }
    assert_eq!(text, b"READER 0\nplain\nREADER 1\nplain\nREADER 2\nplain\n");
    assert_eq!(sockets.len(), 3);
    for (n, (ours, _)) in pairs.iter().enumerate() {
        (&sockets[n]).write_all(&[n as u8]).unwrap();
        let mut byte = [9];
        std::io::Read::read_exact(&mut &*ours, &mut byte).unwrap();
        assert_eq!(byte, [n as u8]);
    }
}
