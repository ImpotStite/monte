use super::super::*;
use super::*;
use crate::live_consume::{DirectClient, DirectRead, parse_market_data_envelope};
use crate::live_waker::tests::TestWaker;
use std::io::{BufRead, BufReader};
use std::sync::mpsc;
use std::time::Instant;

const TIMEOUT: Duration = Duration::from_secs(5);
const TEST_RING_BYTES: u64 = 256 << 10;
const BTC: &str = "md.okx.btcusdt.default";
const ETH: &str = "md.okx.ethusdt.default";

fn socket_path(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("direct_{name}_{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

/// The ring files beside the socket at `path`, oldest first.
fn rings(path: &Path) -> Vec<PathBuf> {
    let prefix = format!("{}.", path.display());
    let mut found: Vec<_> = std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|file| {
            let file = file.to_str().unwrap_or_default();
            file.starts_with(&prefix) && file.ends_with(RING_SUFFIX)
        })
        .collect();
    found.sort();
    found
}

/// Subscribe to `subject` at `path` and stop at the answer: the connection,
/// and the ring it names.
fn ask_for_ring(path: &Path, subject: &str) -> (UnixStream, PathBuf) {
    let mut stream = UnixStream::connect(path).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    write!(stream, "HELLO 1 test\nSUB {subject}\n").unwrap();
    let mut answer = String::new();
    BufReader::new(&stream).read_line(&mut answer).unwrap();
    let ring = answer.trim_end().strip_prefix(&format!("RING {subject} "));
    let ring = PathBuf::from(ring.unwrap());
    (stream, ring)
}

fn listen(path: &Path) -> Option<Arc<DirectPublisher>> {
    Some(Arc::new(
        DirectPublisher::listen(path, RingSizes::all(TEST_RING_BYTES), None).unwrap(),
    ))
}

/// A recorder's publisher with no NATS server, serving `path`.
fn publisher(path: &Path) -> BestEffortNatsPublisher {
    BestEffortNatsPublisher {
        inner: None,
        direct: listen(path),
    }
}

fn send(publisher: &BestEffortNatsPublisher, instrument: &str, sequence: i64, padding: usize) {
    publisher.publish_envelope(
        LiveEnvelopeMeta::new("okx", instrument, sequence, "session-1", 1, 2),
        vec![LiveMarketDataUpdate::Status {
            message: "x".repeat(padding),
        }],
    );
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Whether the waker wakes all of the publisher's readers.
fn covered(publisher: &BestEffortNatsPublisher) -> bool {
    let shared = &publisher.direct.as_ref().unwrap().shared;
    shared.waker_covers.load(Ordering::SeqCst)
}

fn wants(publisher: &BestEffortNatsPublisher, subject: &str) -> bool {
    publisher.direct.as_ref().unwrap().wants(subject)
}

fn connect(path: &Path, subjects: &[&str]) -> Result<DirectClient> {
    let subjects: Vec<String> = subjects.iter().map(|s| (*s).to_owned()).collect();
    DirectClient::connect(path, "test-strategy", &subjects, TIMEOUT)
}

/// The next message's subject and publisher sequence.
fn next(client: &mut DirectClient) -> (String, u64) {
    match client.next_timeout(TIMEOUT).unwrap() {
        Some(DirectRead::Message(message)) => {
            let envelope = parse_market_data_envelope(&message.payload)
                .unwrap()
                .unwrap();
            (message.subject, envelope.meta.publisher_sequence.unwrap())
        }
        other => panic!("{other:?}"),
    }
}

/// Each reader gets the subjects it named and no others, in the order they
/// were published across subjects, from the moment it has connected.
#[test]
fn each_reader_gets_only_what_it_asked_for_in_order() {
    let path = socket_path("asked_for");
    let publisher = publisher(&path);
    let mut btc = connect(&path, &[BTC]).unwrap();
    let mut both = connect(&path, &[BTC, ETH]).unwrap();
    for n in 0..100 {
        send(&publisher, "ETHUSDT", n, 0);
        send(&publisher, "SOLUSDT", n, 0);
        send(&publisher, "BTCUSDT", n, 0);
    }
    for n in 0..100 {
        assert_eq!(next(&mut both), (ETH.to_owned(), n));
        assert_eq!(next(&mut both), (BTC.to_owned(), n));
        assert_eq!(next(&mut btc), (BTC.to_owned(), n));
    }
    assert_eq!(btc.next_timeout(Duration::ZERO).unwrap(), None);
    assert!(!wants(&publisher, "md.okx.solusdt.default"));
}

/// Messages stay in the order they were published in across subjects when the
/// clock steps back between them, each still stamped with the time it was.
#[test]
fn a_clock_that_steps_back_does_not_reorder_messages() {
    let path = socket_path("clock");
    let publisher = publisher(&path);
    let mut client = connect(&path, &[ETH, BTC]).unwrap();
    let direct = publisher.direct.as_ref().unwrap();
    let sent = [("BTCUSDT", BTC, 2_000), ("ETHUSDT", ETH, 1_000)];
    for (instrument, subject, now) in sent {
        let meta = LiveEnvelopeMeta::new("okx", instrument, 0, "session-1", 1, 2);
        let body = EnvelopeBody::encode_with_books(
            &LiveEnvelopeHeader::new(&meta),
            &LiveEnvelopeFields::from(&meta),
            &[],
            &[],
        )
        .unwrap();
        direct.publish_with_clock(subject, &body, || now);
    }
    for (_, subject, now) in sent {
        let Some(DirectRead::Message(message)) = client.next_timeout(TIMEOUT).unwrap() else {
            panic!("no message on {subject}");
        };
        assert_eq!(message.subject, subject);
        let envelope: JsonValue = serde_json::from_slice(&message.payload).unwrap();
        assert_eq!(envelope["published_ts_ns"], json!(now));
    }
}

/// Readers asleep when a message comes are woken for it, every time.
#[test]
fn sleeping_readers_are_woken_for_every_message() {
    let path = socket_path("woken");
    let publisher = publisher(&path);
    let readers: Vec<_> = (0..8)
        .map(|_| {
            let mut client = connect(&path, &[BTC]).unwrap();
            thread::spawn(move || {
                for n in 0..2000 {
                    assert_eq!(next(&mut client).1, n);
                }
            })
        })
        .collect();
    for n in 0..2000 {
        send(&publisher, "BTCUSDT", n, 0);
        // Varies whether readers are asleep, dropping off, or awake.
        let until = Instant::now() + Duration::from_micros(n as u64 % 150);
        while Instant::now() < until {
            std::hint::spin_loop();
        }
    }
    for reader in readers {
        reader.join().unwrap();
    }
}

/// Both paths carry the same envelope, apart from when each was sent, and
/// NATS still gets the ones a direct reader reads.
#[test]
fn direct_and_nats_carry_the_same_envelope() {
    let path = socket_path("same");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let nats = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer.write_all(b"INFO {}\r\nPONG\r\n").unwrap();
        loop {
            let mut line = String::new();
            assert!(reader.read_line(&mut line).unwrap() > 0);
            if let Some(header) = line.strip_prefix("PUB ") {
                let length = header.trim_end().rsplit(' ').next().unwrap();
                let mut payload = vec![0; length.parse::<usize>().unwrap() + 2];
                reader.read_exact(&mut payload).unwrap();
                if header.starts_with(BTC) {
                    return serde_json::from_slice::<JsonValue>(&payload).unwrap();
                }
            }
        }
    });
    let mut publisher = BestEffortNatsPublisher::connect(addr, "test", 1 << 20);
    publisher.direct = listen(&path);
    let mut client = connect(&path, &[BTC]).unwrap();
    let before = now_unix_nanos();
    send(&publisher, "BTCUSDT", 7, 10);

    let Some(DirectRead::Message(message)) = client.next_timeout(TIMEOUT).unwrap() else {
        panic!("no message");
    };
    let mut direct: JsonValue = serde_json::from_slice(&message.payload).unwrap();
    let mut nats = nats.join().unwrap();
    let sent = |envelope: &mut JsonValue| {
        let envelope = envelope.as_object_mut().unwrap();
        envelope
            .remove("published_ts_ns")
            .unwrap()
            .as_u64()
            .unwrap()
    };
    let (direct_sent, nats_sent) = (sent(&mut direct), sent(&mut nats));
    assert!(before <= direct_sent && direct_sent <= nats_sent);
    assert_eq!(direct, nats);
}

/// A reader that stops reading holds up neither the recorder nor the others.
/// It is told it lost messages, and carries on after them.
#[test]
fn a_stalled_reader_is_told_what_it_lost_and_holds_up_nobody() {
    let path = socket_path("stalled");
    let publisher = publisher(&path);
    let mut stalled = connect(&path, &[BTC]).unwrap();
    let mut reading = connect(&path, &[BTC]).unwrap();
    // Four times what the ring holds.
    for n in 0..256 {
        send(&publisher, "BTCUSDT", n, 4096);
        assert_eq!(next(&mut reading).1, n as u64);
    }
    assert_eq!(
        stalled.next_timeout(TIMEOUT).unwrap(),
        Some(DirectRead::Lapped {
            subject: BTC.to_owned()
        })
    );
    send(&publisher, "BTCUSDT", 256, 0);
    assert_eq!(next(&mut stalled).1, 256);
}

/// An envelope the ring cannot hold is left out, which its readers see as a
/// gap in the sequence.
#[test]
fn an_envelope_too_long_for_the_ring_is_left_out() {
    let path = socket_path("too_long");
    let publisher = publisher(&path);
    let mut client = connect(&path, &[BTC]).unwrap();
    send(&publisher, "BTCUSDT", 0, 0);
    send(&publisher, "BTCUSDT", 1, TEST_RING_BYTES as usize);
    send(&publisher, "BTCUSDT", 2, 0);
    assert_eq!(next(&mut client).1, 0);
    assert_eq!(next(&mut client).1, 2);
}

/// The recorder stops writing a subject once its last reader leaves, and
/// removes its ring; a reader can come back.
#[test]
fn a_subject_is_written_only_while_someone_reads_it() {
    let path = socket_path("leaves");
    let publisher = publisher(&path);
    assert!(!wants(&publisher, BTC));
    let first = connect(&path, &[BTC]).unwrap();
    let second = connect(&path, &[BTC, ETH]).unwrap();
    assert_eq!(rings(&path).len(), 2);
    drop(second);
    wait_until("ETH forgotten", || !wants(&publisher, ETH));
    assert!(wants(&publisher, BTC));
    drop(first);
    wait_until("BTC forgotten", || !wants(&publisher, BTC));
    wait_until("rings removed", || rings(&path).is_empty());
    send(&publisher, "BTCUSDT", 1, 0);
    let mut client = connect(&path, &[BTC]).unwrap();
    send(&publisher, "BTCUSDT", 2, 0);
    assert_eq!(next(&mut client).1, 2);
}

/// A recorder that stops ends its readers' connections, after what it had
/// published, and leaves no files.
#[test]
fn stopping_the_recorder_disconnects_its_readers() {
    let path = socket_path("stops");
    let publisher = publisher(&path);
    let mut client = connect(&path, &[BTC]).unwrap();
    let ring = rings(&path).remove(0);
    for file in [&path, &ring] {
        let mode = std::fs::metadata(file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    send(&publisher, "BTCUSDT", 1, 0);
    drop(publisher);
    assert_eq!(next(&mut client).1, 1);
    let error = client.next_timeout(TIMEOUT).unwrap_err();
    assert!(error.to_string().contains("closed"), "{error:#}");
    assert!(!path.exists() && !ring.exists());
}

/// A reader hears that the recorder is gone only once it has read what the
/// recorder published, however many wakes were waiting: 256 fill the buffer
/// they are read into, and none are left if `connect` read ahead.
#[test]
fn a_recorder_that_stops_loses_no_messages() {
    for wakes in [0, 1, 256] {
        let path = socket_path("last_words");
        let listener = UnixListener::bind(&path).unwrap();
        let ring_path = path.with_extension("ring");
        let _ = std::fs::remove_file(&ring_path);
        let ring = RingWriter::create(&ring_path, 1024).unwrap();
        let client = connect_in_background(&path, &[BTC]);
        let (mut stream, _) = listener.accept().unwrap();
        writeln!(stream, "RING {BTC} {}", ring_path.display()).unwrap();
        let mut client = client.join().unwrap().unwrap();

        assert!(ring.write(1, b"last"));
        stream.write_all(&vec![b'\n'; wakes]).unwrap();
        drop(stream);
        client.clear_wakes().unwrap();
        let Some(DirectRead::Message(message)) = client.try_next() else {
            panic!("lost the message behind {wakes} wakes");
        };
        assert_eq!(message.payload, b"last");
        assert_eq!(client.try_next(), None);
        assert!(client.clear_wakes().is_err());
        std::fs::remove_file(&path).unwrap();
    }
}

/// Failing to accept a reader, which leaves its connection waiting, neither
/// stops the server thread nor keeps it busy, and is tried again later.
#[test]
fn a_reader_that_cannot_be_accepted_holds_up_nobody() {
    let path = socket_path("accept");
    let (mut wake, woken) = UnixStream::pair().unwrap();
    let mut server = Server {
        readers: Vec::new(),
        next_reader: 1,
        accept_after: None,
        waker: None,
        maker: RingMaker::spawn(|_, _| bail!("unused"), wake.try_clone().unwrap()).unwrap(),
        sizes: RingSizes::all(TEST_RING_BYTES),
        making: None,
        next_ring: 0,
        woken,
        shared: Arc::default(),
        socket: SocketFile::bind(&path).unwrap(),
    };
    let _waiting = UnixStream::connect(&path).unwrap();
    assert_ne!(server.wait().unwrap()[1], 0);

    let started = Instant::now();
    server.add_reader(Err(std::io::Error::from_raw_os_error(libc::EMFILE)));
    let retry = server.accept_after.unwrap();
    assert!(retry >= started + ACCEPT_RETRY_DELAY);
    // Far enough off that a slow machine does not reach it.
    server.accept_after = Some(started + Duration::from_secs(60));
    wake.write_all(&[0]).unwrap();
    let ready = server.wait().unwrap();
    assert!(ready[0] != 0 && ready[1] == 0, "{ready:?}");
    assert!(server.wake_readers());

    // With nothing else to do, it sleeps out the pause and then looks again.
    server.accept_after = Some(Instant::now() + Duration::from_millis(200));
    assert_eq!(server.wait().unwrap(), [0, 0, 0]);
    assert_ne!(server.wait().unwrap()[1], 0);
    server.accept();
    assert_eq!(server.readers.len(), 1);
}

/// A recorder given a relative path tells readers, who may run in another
/// directory, the whole path of each ring.
#[test]
fn a_relative_socket_path_serves_readers_elsewhere() {
    let path = socket_path("relative");
    let up = std::env::current_dir().unwrap().components().count() - 1;
    let relative = Path::new(&"../".repeat(up)).join(path.strip_prefix("/").unwrap());
    let _publisher = publisher(&relative);
    let (_stream, ring) = ask_for_ring(&path, BTC);
    assert!(ring.is_absolute() && ring.exists(), "{}", ring.display());
}

/// A reader told of a ring just before the recorder restarts cannot open one
/// that the new run made for another subject.
#[test]
fn a_restart_does_not_reuse_ring_paths() {
    let path = socket_path("restart");
    let before = publisher(&path);
    let (_stream, offered) = ask_for_ring(&path, BTC);
    drop(before);
    let _after = publisher(&path);
    let _eth = connect(&path, &[ETH]).unwrap();
    assert_eq!(rings(&path).len(), 1);
    assert!(!offered.exists(), "{}", offered.display());
}

/// Wakes for a subject already answered do not put off giving up on one that
/// is not.
#[test]
fn wakes_do_not_extend_the_wait_for_an_answer() {
    let path = socket_path("wait");
    let (publisher, asks, go) = publisher_making_rings_on_demand(&path);
    go.send(true).unwrap();
    let (done, result) = mpsc::channel();
    let socket = path.clone();
    let client = thread::spawn(move || {
        let subjects = [BTC.to_owned(), ETH.to_owned()];
        let timeout = Duration::from_millis(300);
        done.send(DirectClient::connect(&socket, "test", &subjects, timeout).err())
    });
    // ETH's ring is asked for only once BTC's is answered, and never made.
    for _ in 0..2 {
        asks.recv_timeout(TIMEOUT).unwrap();
    }
    let deadline = Instant::now() + TIMEOUT;
    let error = loop {
        assert!(Instant::now() < deadline, "still waiting");
        send(&publisher, "BTCUSDT", 0, 0);
        if let Ok(error) = result.recv_timeout(Duration::from_millis(5)) {
            break error.expect("ETH was never answered");
        }
    };
    assert!(error.to_string().contains("no answer"), "{error:#}");
    client.join().unwrap().unwrap();
}

/// A publisher whose rings are made only when the test says so: it sends the
/// path of each ring asked for, and waits for whether to make it.
fn publisher_making_rings_on_demand(
    path: &Path,
) -> (
    BestEffortNatsPublisher,
    mpsc::Receiver<PathBuf>,
    mpsc::Sender<bool>,
) {
    let (asked, asks) = mpsc::channel();
    let (go, allowed) = mpsc::channel();
    let direct = DirectPublisher::listen_with(
        path,
        RingSizes::all(TEST_RING_BYTES),
        None,
        move |ring, bytes| {
            asked.send(ring.to_owned())?;
            match allowed.recv() {
                Ok(false) => bail!("no room"),
                // Also once the test has ended, so that the publisher can stop.
                _ => RingWriter::create(ring, bytes),
            }
        },
    )
    .unwrap();
    let publisher = BestEffortNatsPublisher {
        inner: None,
        direct: Some(Arc::new(direct)),
    };
    (publisher, asks, go)
}

fn connect_in_background(
    path: &Path,
    subjects: &'static [&'static str],
) -> thread::JoinHandle<Result<DirectClient>> {
    let path = path.to_owned();
    thread::spawn(move || connect(&path, subjects))
}

/// While a ring is being made, which takes as long as it takes, readers
/// asleep on other subjects are still woken and others can still subscribe.
#[test]
fn making_a_ring_holds_up_nobody_else() {
    let path = socket_path("making");
    let (publisher, asks, go) = publisher_making_rings_on_demand(&path);
    go.send(true).unwrap();
    let mut btc = connect(&path, &[BTC]).unwrap();
    asks.recv_timeout(TIMEOUT).unwrap();

    let eth = connect_in_background(&path, &[ETH, BTC]);
    asks.recv_timeout(TIMEOUT).unwrap();
    for n in 0..10 {
        send(&publisher, "BTCUSDT", n, 0);
        assert_eq!(next(&mut btc).1, n as u64);
    }
    let mut late = connect(&path, &[BTC]).unwrap();
    send(&publisher, "BTCUSDT", 10, 0);
    assert_eq!(next(&mut late).1, 10);
    assert!(!eth.is_finished());

    go.send(true).unwrap();
    let mut eth = eth.join().unwrap().unwrap();
    send(&publisher, "ETHUSDT", 0, 0);
    send(&publisher, "BTCUSDT", 11, 0);
    assert_eq!(next(&mut eth), (ETH.to_owned(), 0));
    assert_eq!(next(&mut eth), (BTC.to_owned(), 11));
}

/// A reader that asks for one subject waits for the ring being made and its
/// own, not for everything a reader before it asked for.
#[test]
fn readers_take_turns_having_rings_made() {
    let path = socket_path("turns");
    let (_publisher, asks, go) = publisher_making_rings_on_demand(&path);
    let mut long = UnixStream::connect(&path).unwrap();
    let subs: String = (0..20)
        .map(|n| format!("SUB md.okx.{n}.default\n"))
        .collect();
    write!(long, "HELLO 1 long\n{subs}").unwrap();
    asks.recv_timeout(TIMEOUT).unwrap();

    let mut short = UnixStream::connect(&path).unwrap();
    short.set_read_timeout(Some(TIMEOUT)).unwrap();
    write!(short, "HELLO 1 short\nSUB {BTC}\n").unwrap();
    // Once a later reader is refused, the recorder has read `short`'s request.
    assert!(connect(&path, &[ETH, ETH]).is_err());

    for _ in 0..2 {
        go.send(true).unwrap();
    }
    let mut answer = String::new();
    BufReader::new(&short).read_line(&mut answer).unwrap();
    assert!(answer.starts_with(&format!("RING {BTC} ")), "{answer}");
}

/// Readers that ask for a subject while its ring is being made share it.
#[test]
fn readers_waiting_for_one_subject_share_its_ring() {
    let path = socket_path("waiting");
    let (publisher, asks, go) = publisher_making_rings_on_demand(&path);
    let readers = [(); 3].map(|()| connect_in_background(&path, &[BTC]));
    asks.recv_timeout(TIMEOUT).unwrap();
    go.send(true).unwrap();
    let mut readers = readers.map(|reader| reader.join().unwrap().unwrap());
    send(&publisher, "BTCUSDT", 1, 0);
    for reader in &mut readers {
        assert_eq!(next(reader).1, 1);
    }
    assert!(asks.try_recv().is_err(), "a second ring");
}

/// A reader that leaves before its rings are made leaves no ring behind, and
/// those not started are never made.
#[test]
fn a_reader_that_leaves_early_leaves_no_rings() {
    let path = socket_path("early");
    let (publisher, asks, go) = publisher_making_rings_on_demand(&path);
    let mut stream = UnixStream::connect(&path).unwrap();
    write!(stream, "HELLO 1 test\nSUB {BTC}\nSUB {ETH}\n").unwrap();
    let abandoned = asks.recv_timeout(TIMEOUT).unwrap();
    drop(stream);
    let sol = connect_in_background(&path, &["md.okx.solusdt.default"]);
    go.send(true).unwrap();
    let made = asks.recv_timeout(TIMEOUT).unwrap();
    go.send(true).unwrap();
    let client = sol.join().unwrap().unwrap();
    wait_until("abandoned ring removed", || !abandoned.exists());
    assert!(made.exists());
    assert!(!wants(&publisher, BTC) && !wants(&publisher, ETH));
    assert!(asks.try_recv().is_err(), "ETH was made for nobody");
    drop(client);
    wait_until("ring removed", || !made.exists());
}

/// A ring that cannot be made is refused to whoever waits for it, and nobody
/// else.
#[test]
fn a_ring_that_cannot_be_made_is_refused() {
    let path = socket_path("no_room");
    let (publisher, asks, go) = publisher_making_rings_on_demand(&path);
    go.send(true).unwrap();
    let mut btc = connect(&path, &[BTC]).unwrap();
    asks.recv_timeout(TIMEOUT).unwrap();
    go.send(false).unwrap();
    let error = connect(&path, &[BTC, ETH]).err().unwrap();
    assert!(error.to_string().contains("no room"), "{error:#}");
    send(&publisher, "BTCUSDT", 1, 0);
    assert_eq!(next(&mut btc).1, 1);
    go.send(true).unwrap();
    assert!(connect(&path, &[ETH]).is_ok());
}

/// A recorder can stop while a ring is being made, and leaves no files.
#[test]
fn stopping_while_a_ring_is_made_leaves_no_files() {
    let path = socket_path("stop_making");
    let (publisher, asks, go) = publisher_making_rings_on_demand(&path);
    let reader = connect_in_background(&path, &[BTC]);
    let ring = asks.recv_timeout(TIMEOUT).unwrap();
    let stopping = thread::spawn(move || drop(publisher));
    assert!(reader.join().unwrap().is_err());
    go.send(true).unwrap();
    stopping.join().unwrap();
    assert!(!path.exists() && !ring.exists());
}

/// What the recorder does not support it refuses with a reason, and goes on
/// serving others.
#[test]
fn what_it_does_not_support_is_refused() {
    let path = socket_path("refused");
    let publisher = publisher(&path);
    let error = connect(&path, &[BTC, BTC]).err().unwrap();
    assert!(error.to_string().contains("subscribed twice"), "{error:#}");
    assert!(connect(&path, &["md.okx.>"]).is_err());

    let endless = "x".repeat(MAX_LINE_BYTES * 2);
    for (sent, reason) in [
        ("SUB md.okx.btcusdt.default\n", "expected HELLO"),
        ("HELLO 2 test\n", "protocol version 2"),
        ("HELLO 1 test\nSUB md.okx.>\n", "wildcard"),
        (
            "HELLO 1 test\nPUB md.okx.btcusdt.default\n",
            "unknown command",
        ),
        (&endless, "line too long"),
    ] {
        let mut stream = UnixStream::connect(&path).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        // The recorder may hang up before it has read all of it.
        let _ = stream.write_all(sent.as_bytes());
        let mut answer = String::new();
        BufReader::new(stream).read_line(&mut answer).unwrap();
        assert!(
            answer.starts_with("ERR ") && answer.contains(reason),
            "{answer}"
        );
    }
    let mut client = connect(&path, &[BTC]).unwrap();
    send(&publisher, "BTCUSDT", 1, 0);
    assert_eq!(next(&mut client).1, 1);
}

/// It replaces the socket and rings a crashed recorder left, but not a socket
/// in use or a file that is something else.
#[test]
fn only_what_a_recorder_abandoned_is_replaced() {
    let path = socket_path("abandoned");
    let beside = |suffix: &str| PathBuf::from(format!("{}.{suffix}", path.display()));
    drop(UnixListener::bind(&path).unwrap());
    std::fs::write(beside("7.ring"), "old").unwrap();
    std::fs::write(beside("notes.ring"), "kept").unwrap();
    let first = DirectPublisher::listen(&path, RingSizes::all(TEST_RING_BYTES), None).unwrap();
    assert!(!beside("7.ring").exists() && beside("notes.ring").exists());
    let error = DirectPublisher::listen(&path, RingSizes::all(TEST_RING_BYTES), None)
        .err()
        .unwrap();
    assert!(error.to_string().contains("in use"), "{error:#}");
    drop(first);

    std::fs::write(&path, "notes").unwrap();
    let error = DirectPublisher::listen(&path, RingSizes::all(TEST_RING_BYTES), None)
        .err()
        .unwrap();
    assert!(error.to_string().contains("not a socket"), "{error:#}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "notes");
    for file in [path.clone(), beside("notes.ring")] {
        std::fs::remove_file(file).unwrap();
    }
}

/// An on-chain recorder's two publishers share one socket, which closes with
/// the last of them.
#[test]
fn publishers_in_one_process_share_a_socket() {
    let path = socket_path("shared");
    let finalized = DirectPublisher::shared(&path, RingSizes::all(TEST_RING_BYTES), None).unwrap();
    let proposed = DirectPublisher::shared(&path, RingSizes::all(TEST_RING_BYTES), None).unwrap();
    assert!(Arc::ptr_eq(&finalized, &proposed));
    drop(finalized);
    assert!(path.exists());
    drop(proposed);
    assert!(!path.exists());
    drop(DirectPublisher::shared(&path, RingSizes::all(TEST_RING_BYTES), None).unwrap());
}

/// Delivery time from the recorder's publish to each reader's read, and how
/// long publishing keeps the recorder's thread, for readers that sleep
/// between messages. Set `BENCH_NATS_ADDR=127.0.0.1:4222` to measure a NATS
/// server the same way. Run with
/// `cargo test -p monte-market-data --release direct_delivery_cost -- --ignored --nocapture`.
#[test]
#[ignore = "benchmark"]
fn direct_delivery_cost() {
    use crate::live_consume::NatsClient;
    let quantiles = |mut nanos: Vec<u64>| {
        nanos.sort_unstable();
        let at = |q: f64| nanos[((nanos.len() - 1) as f64 * q) as usize] as f64 / 1e3;
        format!(
            "p50 {:.1} p90 {:.1} p99 {:.1} us",
            at(0.5),
            at(0.9),
            at(0.99)
        )
    };
    let nats = std::env::var("BENCH_NATS_ADDR").ok();
    for transport in ["direct", "waker", "nats"] {
        if transport == "nats" && nats.is_none() {
            continue;
        }
        for readers in [1, 5, 30] {
            for (shape, rounds, burst) in [("spaced", 1000, 1), ("burst ", 60, 100)] {
                let path = socket_path("bench");
                let waker = (transport == "waker").then(TestWaker::start);
                let publisher = match (&nats, transport) {
                    (Some(addr), "nats") => {
                        BestEffortNatsPublisher::connect(addr.clone(), "bench", 8 << 20)
                    }
                    _ => BestEffortNatsPublisher {
                        inner: None,
                        direct: Some(
                            DirectPublisher::shared(
                                &path,
                                RingSizes::from_settings(None, None).unwrap(),
                                waker.as_ref().map(TestWaker::path),
                            )
                            .unwrap(),
                        ),
                    },
                };
                let count = rounds * burst;
                let ready = Arc::new(AtomicUsize::new(0));
                let threads: Vec<_> = (0..readers)
                    .map(|_| {
                        let (path, ready) = (path.clone(), ready.clone());
                        let nats = nats.clone().filter(|_| transport == "nats");
                        thread::spawn(move || {
                            let subjects = [BTC.to_owned()];
                            let mut next: Box<dyn FnMut() -> Vec<u8>> = match nats {
                                Some(addr) => {
                                    let mut client =
                                        NatsClient::connect(&addr, "bench", &subjects).unwrap();
                                    Box::new(move || client.next_message().unwrap().payload)
                                }
                                None => {
                                    let mut client =
                                        DirectClient::connect(&path, "bench", &subjects, TIMEOUT)
                                            .unwrap();
                                    Box::new(move || match client.next_timeout(TIMEOUT).unwrap() {
                                        Some(DirectRead::Message(message)) => message.payload,
                                        other => panic!("{other:?}"),
                                    })
                                }
                            };
                            ready.fetch_add(1, Ordering::SeqCst);
                            let mut payloads = Vec::with_capacity(count);
                            for _ in 0..count {
                                let payload = next();
                                payloads.push((now_unix_nanos(), payload));
                            }
                            // Parsed afterwards, to time only delivery.
                            payloads
                                .iter()
                                .map(|(read, payload)| {
                                    let meta =
                                        parse_market_data_envelope(payload).unwrap().unwrap().meta;
                                    read.saturating_sub(meta.published_ts_ns.unwrap())
                                })
                                .collect::<Vec<u64>>()
                        })
                    })
                    .collect();
                wait_until("readers", || ready.load(Ordering::SeqCst) == readers);
                thread::sleep(Duration::from_millis(200));
                if waker.is_some() {
                    wait_until("the waker", || covered(&publisher));
                }
                let mut busy = Vec::new();
                for _ in 0..rounds {
                    for _ in 0..burst {
                        let start = Instant::now();
                        send(&publisher, "BTCUSDT", 0, 700);
                        busy.push(start.elapsed().as_nanos() as u64);
                        while start.elapsed() < Duration::from_micros(50) {
                            std::hint::spin_loop();
                        }
                    }
                    thread::sleep(Duration::from_millis(if burst > 1 { 15 } else { 2 }));
                }
                let delivery = threads
                    .into_iter()
                    .flat_map(|thread| thread.join().unwrap())
                    .collect();
                println!(
                    "{transport:6} readers={readers:<2} {shape} publish {} | delivery {}",
                    quantiles(busy),
                    quantiles(delivery)
                );
            }
        }
    }
}

#[test]
fn ring_sizes_come_from_the_settings_within_limits() {
    let sizes = RingSizes::from_settings;
    let unset = sizes(None, None).unwrap();
    assert_eq!(unset.bytes(BTC), 16 << 20);
    let set = sizes(Some("4"), Some("OKX.BTCUSDT=256,KURU1.MONUSDC=8")).unwrap();
    assert_eq!(set.bytes(BTC), 256 << 20);
    // Every channel of the market, under the name its recorder publishes.
    assert_eq!(set.bytes("md.kuru.monusdc.default"), 8 << 20);
    assert_eq!(set.bytes("md.kuru.monusdc.proposed"), 8 << 20);
    // Another market, even one whose name starts the same.
    assert_eq!(set.bytes(ETH), 4 << 20);
    assert_eq!(set.bytes("md.okx.btcusdtp.default"), 4 << 20);

    for bad in ["0", "3", "257", "-4", "4.5", "4MiB", "x"] {
        let error = format!("{:#}", sizes(Some(bad), None).err().unwrap());
        assert!(error.contains(RING_MIB_ENV), "{bad}: {error}");
        let entry = format!("OKX.BTCUSDT={bad}");
        let error = format!("{:#}", sizes(None, Some(&entry)).err().unwrap());
        assert!(error.contains(RING_MIB_OVERRIDES_ENV), "{bad}: {error}");
    }
    for bad in [
        "OKX.BTCUSDT",
        "BTCUSDT=8",
        "OKX.BTCUSDT=8,",
        "OKX.BTCUSDT=8,OKX.BTCUSDT=8",
    ] {
        assert!(sizes(None, Some(bad)).is_err(), "{bad}");
    }
}

/// Each subject's ring has its own size, which a reader learns from the ring.
/// An envelope of 2 MB fits the smallest allowed.
#[test]
fn an_instrument_gets_the_ring_size_set_for_it() {
    let path = socket_path("ring_sizes");
    let sizes = RingSizes::from_settings(Some("4"), Some("OKX.ETHUSDT=8")).unwrap();
    let publisher = BestEffortNatsPublisher {
        inner: None,
        direct: Some(Arc::new(
            DirectPublisher::listen(&path, sizes, None).unwrap(),
        )),
    };
    let mut client = connect(&path, &[BTC, ETH]).unwrap();
    let made: Vec<u64> = rings(&path)
        .iter()
        .map(|ring| std::fs::metadata(ring).unwrap().len() - 4096)
        .collect();
    assert_eq!(made, [4 << 20, 8 << 20]);
    send(&publisher, "BTCUSDT", 7, 2_000_000);
    assert_eq!(next(&mut client), (BTC.to_owned(), 7));
    // Over half of BTC's ring, but not of ETH's.
    send(&publisher, "BTCUSDT", 8, 3_000_000);
    send(&publisher, "ETHUSDT", 9, 3_000_000);
    assert_eq!(next(&mut client), (ETH.to_owned(), 9));
}

/// A recorder's publisher whose readers `waker` wakes.
fn publisher_with_waker(path: &Path, waker: &Path) -> BestEffortNatsPublisher {
    let sizes = RingSizes::all(TEST_RING_BYTES);
    BestEffortNatsPublisher {
        inner: None,
        direct: Some(Arc::new(
            DirectPublisher::listen(path, sizes, Some(waker)).unwrap(),
        )),
    }
}

/// Publish `count` messages to `client`, which sleeps before each, and fail if
/// it was not woken promptly for one.
fn deliver_to_sleeper(
    publisher: &BestEffortNatsPublisher,
    client: &mut DirectClient,
    sequences: std::ops::Range<i64>,
) {
    for n in sequences {
        thread::scope(|scope| {
            scope.spawn(|| {
                thread::sleep(Duration::from_micros(500));
                send(publisher, "BTCUSDT", n, 0);
            });
            assert_eq!(next(client).1, n as u64);
        });
    }
}

/// With a waker, one for several recorders, readers asleep are woken for every
/// message while the recorders' own threads are not.
#[test]
fn a_waker_wakes_the_readers_of_every_recorder() {
    let waker = TestWaker::start();
    let recorders: Vec<_> = ["waker_a", "waker_b"]
        .map(|name| {
            let path = socket_path(name);
            let publisher = publisher_with_waker(&path, waker.path());
            let clients = [(); 2].map(|()| connect(&path, &[ETH, BTC]).unwrap());
            wait_until("the waker", || covered(&publisher));
            (publisher, clients)
        })
        .into_iter()
        .collect();
    let sent = AtomicUsize::new(0);
    thread::scope(|scope| {
        for (publisher, clients) in recorders {
            let sent = &sent;
            for mut client in clients {
                scope.spawn(move || {
                    for n in 0..2000 {
                        assert_eq!(next(&mut client).1, n);
                    }
                });
            }
            scope.spawn(move || {
                for n in 0..2000 {
                    send(&publisher, "BTCUSDT", n, 0);
                    let until = Instant::now() + Duration::from_micros(n as u64 % 150);
                    while Instant::now() < until {
                        std::hint::spin_loop();
                    }
                }
                let shared = &publisher.direct.as_ref().unwrap().shared;
                assert!(!shared.woken.load(Ordering::SeqCst));
                assert!(covered(&publisher));
                sent.fetch_add(1, Ordering::SeqCst);
                // Its readers finish before their recorder stops.
                thread::sleep(Duration::from_millis(200));
            });
        }
    });
    assert_eq!(sent.into_inner(), 2);
}

/// A recorder can start before its waker, lose it, and get it back. Its readers
/// miss nothing, and stay connected.
#[test]
fn a_recorder_wakes_its_readers_while_there_is_no_waker() {
    let path = socket_path("no_waker");
    let waker = TestWaker::unstarted();
    let publisher = publisher_with_waker(&path, waker.path());
    let mut client = connect(&path, &[BTC]).unwrap();
    deliver_to_sleeper(&publisher, &mut client, 0..20);
    assert!(!covered(&publisher));

    let waker = waker.restart();
    wait_until("the waker", || covered(&publisher));
    deliver_to_sleeper(&publisher, &mut client, 20..40);

    let waker = waker.stop();
    deliver_to_sleeper(&publisher, &mut client, 40..60);
    assert!(!covered(&publisher));

    let _waker = waker.restart();
    wait_until("the waker again", || covered(&publisher));
    deliver_to_sleeper(&publisher, &mut client, 60..80);
}

/// A waker that is stopped but still connected is given up on. A message that
/// came meanwhile, and woke nobody, is delivered then.
#[test]
fn a_waker_that_hangs_is_given_up_on() {
    let path = socket_path("hung_waker");
    let waker_path = path.with_extension("waker");
    let _ = std::fs::remove_file(&waker_path);
    let listener = UnixListener::bind(&waker_path).unwrap();
    let publisher = publisher_with_waker(&path, &waker_path);
    let (mut hung, _) = listener.accept().unwrap();
    let mut client = connect(&path, &[BTC]).unwrap();
    // Reader 1 has one ring. After saying so it does nothing.
    let mut lines = BufReader::new(hung.try_clone().unwrap()).lines();
    lines.find(|line| line.as_ref().unwrap().starts_with("WATCH 1 "));
    hung.write_all(b"WATCHING 1 1\n").unwrap();
    wait_until("covered", || covered(&publisher));
    deliver_to_sleeper(&publisher, &mut client, 0..1);
    wait_until("given up on", || !covered(&publisher));
    std::fs::remove_file(&waker_path).unwrap();
}

/// The same while the waker covers only some of the readers, as when one has
/// just subscribed: those it did cover are woken for what it slept through.
#[test]
fn a_waker_that_hangs_while_a_reader_joins_is_given_up_on() {
    let path = socket_path("hung_joining");
    let waker_path = path.with_extension("waker");
    let _ = std::fs::remove_file(&waker_path);
    let listener = UnixListener::bind(&waker_path).unwrap();
    let publisher = publisher_with_waker(&path, &waker_path);
    let (mut hung, _) = listener.accept().unwrap();
    let mut covered_client = connect(&path, &[BTC]).unwrap();
    let mut lines = BufReader::new(hung.try_clone().unwrap()).lines();
    lines.find(|line| line.as_ref().unwrap().starts_with("WATCH 1 "));
    hung.write_all(b"WATCHING 1 1\n").unwrap();
    wait_until("covered", || covered(&publisher));
    let _joining = connect(&path, &[ETH]).unwrap();
    wait_until("one not covered", || !covered(&publisher));
    covered_client.clear_wakes().unwrap();
    send(&publisher, "BTCUSDT", 0, 0);
    // `next` would find the message without a wake, once its time is up.
    let fds: Vec<_> = covered_client.fds().collect();
    assert!(crate::live_consume::wait_readable(&fds, TIMEOUT).unwrap());
    assert_eq!(next(&mut covered_client).1, 0);
    std::fs::remove_file(&waker_path).unwrap();
}

/// Readers see that their recorder was killed even if the waker hangs, which
/// keeps their connections open.
#[cfg(target_os = "linux")]
#[test]
fn readers_see_a_killed_recorder_while_the_waker_hangs() {
    const RECORDER: &str = "TEST_KILLED_RECORDER";
    if let Some(path) = std::env::var_os(RECORDER) {
        // The recorder, in a process of its own.
        let path = PathBuf::from(path);
        let _publisher = publisher_with_waker(&path, &path.with_extension("waker"));
        thread::sleep(Duration::from_secs(60));
        return;
    }
    let path = socket_path("killed");
    let waker_path = path.with_extension("waker");
    let _ = std::fs::remove_file(&waker_path);
    let listener = UnixListener::bind(&waker_path).unwrap();
    let name = thread::current().name().unwrap().to_owned();
    let mut recorder = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name])
        .env(RECORDER, &path)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let (hung, _) = listener.accept().unwrap();
    let mut client = None;
    wait_until("the recorder", || {
        client = connect(&path, &[BTC]).ok();
        client.is_some()
    });
    let mut client = client.unwrap();
    // Read up to the reader's socket, and hold on to it.
    let mut held = None;
    let mut received = Vec::new();
    while !String::from_utf8_lossy(&received).contains("WATCH 1 ") {
        let mut bytes = [0; 4096];
        let (count, socket) = crate::live_waker::pass_fd::receive(&hung, &mut bytes).unwrap();
        assert!(count > 0);
        received.extend_from_slice(&bytes[..count]);
        held = held.or(socket);
    }
    assert!(held.is_some());
    assert_eq!(
        client.next_timeout(Duration::from_millis(50)).unwrap(),
        None
    );
    recorder.kill().unwrap();
    recorder.wait().unwrap();
    let error = client.next_timeout(TIMEOUT).unwrap_err();
    assert!(error.to_string().contains("process ended"), "{error:#}");
    for file in rings(&path).into_iter().chain([path, waker_path]) {
        std::fs::remove_file(file).unwrap();
    }
}

/// A strategy that could not tell that its recorder was killed does not read
/// from it. Here that is because the process that listens has already ended.
#[cfg(target_os = "linux")]
#[test]
fn a_recorder_whose_process_cannot_be_watched_is_refused() {
    use std::os::{fd::AsRawFd, unix::process::CommandExt};
    let path = socket_path("unwatched");
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path).unwrap();
    let fd = listener.as_raw_fd();
    let mut child = std::process::Command::new("true");
    // A socket names the last process that called `listen` on it.
    // SAFETY: `listen` is safe to call between fork and exec, and `fd` is open.
    unsafe {
        child.pre_exec(move || match libc::listen(fd, 8) {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        })
    };
    assert!(child.status().unwrap().success());
    let error = connect(&path, &[BTC]).err().unwrap();
    assert!(error.to_string().contains("can't watch"), "{error:#}");
    std::fs::remove_file(&path).unwrap();
}

/// More rings than a socket holds lines for are handed over all the same, and
/// what is sent after them arrives in order.
#[test]
fn a_waker_is_handed_more_than_its_socket_holds() {
    const RINGS: usize = 6000;
    let waker = TestWaker::start();
    let file = socket_path("many").with_extension("ring");
    let _ = std::fs::remove_file(&file);
    let ring = RingWriter::create(&file, 1024).unwrap();
    let (_first, first) = UnixStream::pair().unwrap();
    let (mut second, theirs) = UnixStream::pair().unwrap();
    let mut link = WakerLink::new(waker.path(), "many".to_owned());
    assert_eq!(link.tend(), []);
    link.watch(1, Some(&first), std::iter::repeat_n(ring.path(), RINGS));
    link.watch(2, Some(&theirs), std::iter::once(ring.path()));
    link.end(1);
    link.flush();
    assert!(link.has_unsent());
    let mut last = Vec::new();
    wait_until("answers", || {
        link.flush();
        for answer in link.tend() {
            last.push(answer);
        }
        assert!(link.is_connected());
        last.contains(&Answer::Watching { id: 2, rings: 1 })
    });
    assert!(last.contains(&Answer::Watching {
        id: 1,
        rings: RINGS
    }));
    wait_until("the first let go of", || waker.readers() == 1);
    ring.write(1, b"x");
    second.set_read_timeout(Some(TIMEOUT)).unwrap();
    assert_eq!(second.read(&mut [0; 1]).unwrap(), 1);
}

/// The waker's copy of a reader's connection does not keep it open: not when
/// the recorder stops, and not when it is killed.
#[test]
fn readers_see_a_recorder_with_a_waker_go() {
    let waker = TestWaker::start();
    let path = socket_path("waker_stops");
    let publisher = publisher_with_waker(&path, waker.path());
    let mut client = connect(&path, &[BTC]).unwrap();
    wait_until("the waker", || covered(&publisher));
    send(&publisher, "BTCUSDT", 1, 0);
    drop(publisher);
    assert_eq!(next(&mut client).1, 1);
    let error = client.next_timeout(TIMEOUT).unwrap_err();
    assert!(error.to_string().contains("closed"), "{error:#}");

    // Killed: every descriptor closes, and nothing is shut down.
    let (mut reader, handed_over) = UnixStream::pair().unwrap();
    reader.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut link = WakerLink::new(waker.path(), "killed".to_owned());
    link.tend();
    link.watch(1, Some(&handed_over), std::iter::empty());
    link.flush();
    drop((link, handed_over));
    assert_eq!(reader.read(&mut [0; 8]).unwrap(), 0);
}

/// A reader that leaves is let go of, and those that stay are still covered.
#[test]
fn a_reader_that_leaves_is_let_go_of() {
    let waker = TestWaker::start();
    let path = socket_path("waker_leaves");
    let publisher = publisher_with_waker(&path, waker.path());
    let mut stays = connect(&path, &[BTC]).unwrap();
    let leaves = connect(&path, &[BTC, ETH]).unwrap();
    wait_until("the waker", || covered(&publisher));
    drop(leaves);
    wait_until("ETH dropped", || !wants(&publisher, ETH));
    wait_until("one reader", || waker.readers() == 1);
    deliver_to_sleeper(&publisher, &mut stays, 0..20);
    assert!(covered(&publisher));
}

/// A ring the waker cannot open is left to the recorder, with those after it.
#[test]
fn a_ring_the_waker_cannot_open_is_left_to_the_recorder() {
    let waker = TestWaker::start();
    let path = socket_path("unopened");
    let file = path.with_extension("ring");
    let _ = std::fs::remove_file(&file);
    let ring = RingWriter::create(&file, 1024).unwrap();
    let (_reader, socket) = UnixStream::pair().unwrap();
    let mut link = WakerLink::new(waker.path(), "test".to_owned());
    assert_eq!(link.tend(), []);
    let rings = [ring.path(), Path::new("/nonexistent"), ring.path()];
    link.watch(7, Some(&socket), rings.into_iter());
    link.flush();
    let mut answers = Vec::new();
    wait_until("answers", || {
        answers.extend(link.tend());
        answers.len() == 2
    });
    assert_eq!(answers[0], Answer::Watching { id: 7, rings: 1 });
    assert!(
        matches!(&answers[1], Answer::Failed { id: 7, .. }),
        "{answers:?}"
    );
    thread::sleep(Duration::from_millis(20));
    assert_eq!(link.tend(), []);
}
