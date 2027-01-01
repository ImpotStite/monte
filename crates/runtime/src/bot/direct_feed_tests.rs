use super::*;
use crate::bot::tests::runtime_config_json;
use monte_market_data::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate, LiveSide,
};
use std::sync::atomic::AtomicUsize;

pub(in crate::bot) const OKX: &str = "OKX.XAUUSDTP";
pub(in crate::bot) const BINANCE: &str = "BINANCE.XAUTUSDTP";

/// A socket path of its own for each test.
pub(in crate::bot) fn socket_path() -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "md-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    dir.join("md.sock")
}

/// A recorder run: it serves its socket until dropped, as a process does
/// until it exits.
pub(in crate::bot) struct Recorder {
    publisher: BestEffortNatsPublisher,
    session: String,
    sequence: std::cell::Cell<i64>,
}

impl Recorder {
    pub(in crate::bot) fn start(path: &Path, session: &str) -> Self {
        Self {
            publisher: BestEffortNatsPublisher::direct_only(path).unwrap(),
            session: session.to_owned(),
            sequence: std::cell::Cell::new(0),
        }
    }

    pub(in crate::bot) fn publish(&self, instrument: &str, updates: Vec<LiveMarketDataUpdate>) {
        let now = now_timestamp_ns() as i64;
        let (exchange, symbol) = instrument.split_once('.').unwrap();
        self.publisher.publish_envelope(
            LiveEnvelopeMeta::new(
                exchange,
                symbol,
                self.sequence.replace(self.sequence.get() + 1),
                &self.session,
                now,
                now,
            ),
            updates,
        );
    }

    pub(in crate::bot) fn publish_book(&self, instrument: &str, bid: f64, ask: f64) {
        self.publish(
            instrument,
            vec![LiveMarketDataUpdate::BookSnapshot {
                bids: vec![LiveBookLevel::new(bid, 1.0)],
                asks: vec![LiveBookLevel::new(ask, 1.0)],
            }],
        );
    }

    pub(in crate::bot) fn publish_level(&self, instrument: &str, price: f64, quantity: f64) {
        self.publish(
            instrument,
            vec![LiveMarketDataUpdate::BookDelta {
                side: LiveSide::Buy,
                price,
                qty_before: None,
                qty_after: quantity,
                level: None,
            }],
        );
    }
}

pub(in crate::bot) fn source(path: &Path, instruments: &[&str]) -> DirectSource {
    DirectSource {
        path: path.to_owned(),
        subjects: instruments
            .iter()
            .map(|instrument| {
                let instrument = InstrumentId::from(*instrument);
                (
                    market_data_subject_for_instrument(&instrument, "default"),
                    vec![instrument],
                )
            })
            .collect(),
    }
}

/// The feed's next read that is not idle. Another test's venue wake can end a
/// wait, so those are read past too.
pub(in crate::bot) fn next_read(feed: &mut DirectFeed) -> LiveRead {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < deadline, "nothing to read");
        match feed.next_message(Duration::from_millis(50), false).unwrap() {
            LiveRead::Idle => {}
            LiveRead::VenueWoke => {
                live_wake::installed().unwrap().take();
            }
            read => return read,
        }
    }
}

pub(in crate::bot) fn expect_connected(feed: &mut DirectFeed) {
    let read = next_read(feed);
    assert!(
        matches!(read, LiveRead::Direct(DirectEvent::Connected { .. })),
        "{read:?}"
    );
}

/// What a direct message says: its subject and publisher sequence.
fn direct_message(read: LiveRead) -> (String, u64) {
    let LiveRead::DirectMessage(message) = read else {
        panic!("not a direct message: {read:?}");
    };
    let envelope = parse_market_data_envelope(&message.payload)
        .unwrap()
        .unwrap();
    (message.subject, envelope.meta.publisher_sequence.unwrap())
}

fn config_with(overrides: Value) -> RuntimeConfig {
    let mut config: Value = serde_json::from_str(runtime_config_json()).unwrap();
    config["feed_overrides"] = overrides;
    RuntimeConfig::from_json(&config.to_string()).unwrap()
}

#[test]
fn direct_feeds_leave_the_nats_subscriptions() {
    let config = config_with(serde_json::json!({
        OKX: {"direct_socket": "/run/okx/md.sock"},
        BINANCE: {"direct_socket": "/run/binance/md.sock", "channel": "bbo"},
    }));
    let subjects = live_subjects(&config, &[]).unwrap();
    assert_eq!(subjects.nats, ["md.kuru2.xaut0usdc.default"]);
    let mut binance = source(Path::new("/run/binance/md.sock"), &[BINANCE]);
    binance.subjects[0].0 = "md.binance.xautusdtp.bbo".to_owned();
    assert_eq!(
        subjects.direct,
        [binance, source(Path::new("/run/okx/md.sock"), &[OKX])]
    );
    assert_eq!(
        subjects.describe(),
        "md.kuru2.xaut0usdc.default,md.binance.xautusdtp.bbo@/run/binance/md.sock,\
         md.okx.xauusdtp.default@/run/okx/md.sock"
    );

    // `--subject` then names only what still comes through NATS.
    let configured = ["md.kuru2.*.default".to_owned()];
    assert_eq!(
        live_subjects(&config, &configured).unwrap().nats,
        configured
    );
}

#[test]
fn feeds_that_share_a_recorder_share_a_connection() {
    let config = config_with(serde_json::json!({
        OKX: {"direct_socket": "/run/md.sock"},
        BINANCE: {"direct_socket": "/run/md.sock"},
        "KURU2.XAUT0USDC": {"direct_socket": "/run/md.sock"},
    }));
    let subjects = live_subjects(&config, &[]).unwrap();
    assert!(subjects.nats.is_empty(), "no NATS market data is left");
    assert_eq!(
        subjects.direct,
        [source(
            Path::new("/run/md.sock"),
            &[BINANCE, "KURU2.XAUT0USDC", OKX]
        )]
    );
}

/// A feed that arrived both ways would apply every message twice.
#[test]
fn a_nats_subject_that_delivers_a_direct_feed_is_refused() {
    let config = config_with(serde_json::json!({OKX: {"direct_socket": "/run/md.sock"}}));
    for overlap in [
        "md.okx.xauusdtp.default",
        "md.okx.*.*",
        "md.okx.>",
        // Another channel of the same market is a second stream too.
        "md.okx.xauusdtp.bbo",
    ] {
        let configured = [
            "md.kuru2.*.default".to_owned(),
            "md.binance.*.default".to_owned(),
            overlap.to_owned(),
        ];
        let error = live_subjects(&config, &configured).unwrap_err().to_string();
        assert!(
            error.contains(overlap) && error.contains("direct_socket"),
            "{overlap}: {error}"
        );
    }

    let twice = config_with(serde_json::json!({
        OKX: {"direct_socket": "/run/a.sock", "subject": "md.shared.x.default"},
        BINANCE: {"direct_socket": "/run/b.sock", "subject": "md.shared.x.default"},
    }));
    let error = live_subjects(&twice, &[]).unwrap_err().to_string();
    assert!(error.contains("more than one direct_socket"), "{error}");
}

#[test]
fn shadow_live_refuses_direct_sockets() {
    let config = config_with(serde_json::json!({OKX: {"direct_socket": "/run/md.sock"}}));
    let error = shadow_subjects(&config, &[]).unwrap_err().to_string();
    assert!(error.contains("--live-sim"), "{error}");
}

/// A strategy can start before its recorder, and outlives the recorder's
/// restarts: it says what happened and reads on.
#[test]
fn a_recorder_can_start_late_and_restart() {
    let path = socket_path();
    let mut feed = DirectFeed::start(None, vec![source(&path, &[OKX])], "test").unwrap();
    assert!(matches!(
        feed.next_message(Duration::from_millis(50), false).unwrap(),
        LiveRead::Idle | LiveRead::VenueWoke
    ));

    for session in ["first", "second"] {
        let recorder = Recorder::start(&path, session);
        expect_connected(&mut feed);
        recorder.publish_book(OKX, 100.0, 101.0);
        recorder.publish_level(OKX, 99.0, 1.0);
        for sequence in [0, 1] {
            assert_eq!(
                direct_message(next_read(&mut feed)),
                ("md.okx.xauusdtp.default".to_owned(), sequence),
                "{session}"
            );
        }
        drop(recorder);
        let read = next_read(&mut feed);
        let LiveRead::Direct(DirectEvent::Lost { instruments, .. }) = read else {
            panic!("{read:?}");
        };
        assert_eq!(instruments, [InstrumentId::from(OKX)]);
    }
}

/// The recorder's absence is reported once it lasts, with what was wrong.
#[test]
fn a_socket_nobody_serves_is_reported() {
    let path = socket_path();
    let mut feed = DirectFeed::start(None, vec![source(&path, &[OKX])], "test").unwrap();
    let read = next_read(&mut feed);
    let LiveRead::Direct(DirectEvent::Unavailable { error, .. }) = read else {
        panic!("{read:?}");
    };
    assert!(error.contains("md.sock"), "{error}");
}

/// One source with a long backlog does not hold up the others, whichever way
/// they arrive.
#[test]
fn a_busy_source_does_not_starve_the_others() {
    use std::io::Write;
    let (busy_path, quiet_path) = (socket_path(), socket_path());
    let busy = Recorder::start(&busy_path, "busy");
    let quiet = Recorder::start(&quiet_path, "quiet");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream.write_all(b"INFO {}\r\n").unwrap();
        stream
    });
    let nats = NatsClient::connect(&addr, "test", &[]).unwrap();
    let mut server = server.join().unwrap();
    let mut feed = DirectFeed::start(
        Some(nats),
        vec![source(&busy_path, &[OKX]), source(&quiet_path, &[BINANCE])],
        "test",
    )
    .unwrap();
    expect_connected(&mut feed);
    expect_connected(&mut feed);

    for _ in 0..500 {
        busy.publish_level(OKX, 99.0, 1.0);
    }
    quiet.publish_level(BINANCE, 99.0, 1.0);
    server
        .write_all(b"MSG md.x.y.default 1 2\r\nhi\r\n")
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert!(feed.has_pending_data().unwrap());

    let first: Vec<_> = (0..4)
        .map(|_| match next_read(&mut feed) {
            LiveRead::Message(_) => "nats".to_owned(),
            read => direct_message(read).0,
        })
        .collect();
    assert!(first.contains(&"nats".to_owned()), "{first:?}");
    assert!(
        first.contains(&"md.binance.xautusdtp.default".to_owned()),
        "{first:?}"
    );
    // Nothing is lost for being taken in turns.
    let rest = (0..498).map(|_| direct_message(next_read(&mut feed)).1);
    assert_eq!(rest.last(), Some(499));
    assert!(!feed.has_pending_data().unwrap());
}

/// A message published while the loop sleeps wakes it, rather than waiting
/// for the timeout.
#[test]
fn a_message_ends_the_wait() {
    for busy_poll in [false, true] {
        let path = socket_path();
        let recorder = Recorder::start(&path, "one");
        let mut feed = DirectFeed::start(None, vec![source(&path, &[OKX])], "test").unwrap();
        expect_connected(&mut feed);
        let publisher = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            recorder.publish_level(OKX, 99.0, 1.0);
            recorder
        });
        let start = Instant::now();
        let read = loop {
            match feed
                .next_message(Duration::from_secs(20), busy_poll)
                .unwrap()
            {
                LiveRead::VenueWoke => {
                    live_wake::installed().unwrap().take();
                }
                read => break read,
            }
        };
        assert_eq!(direct_message(read).1, 0);
        assert!(start.elapsed() < Duration::from_secs(10));
        drop(publisher.join().unwrap());
    }
}

/// A loop that falls a whole buffer behind is told which subject lost messages,
/// also when it asked first whether anything was waiting, as it does before a
/// timed event.
#[test]
fn falling_a_buffer_behind_is_reported() {
    let path = socket_path();
    let recorder = Recorder::start(&path, "one");
    let mut feed = DirectFeed::start(None, vec![source(&path, &[OKX])], "test").unwrap();
    expect_connected(&mut feed);
    let deep = || LiveMarketDataUpdate::BookSnapshot {
        bids: vec![LiveBookLevel::new(100.0, 1.0); 5_000],
        asks: vec![],
    };
    for _ in 0..200 {
        recorder.publish(OKX, vec![deep()]);
    }
    assert!(feed.has_pending_data().unwrap());
    let read = next_read(&mut feed);
    let LiveRead::Direct(DirectEvent::Lapped { subject }) = read else {
        panic!("not told: {read:?}");
    };
    assert_eq!(subject, "md.okx.xauusdtp.default");
    recorder.publish_level(OKX, 99.0, 1.0);
    let sequence = loop {
        let (_, sequence) = direct_message(next_read(&mut feed));
        if sequence >= 200 {
            break sequence;
        }
    };
    assert_eq!(sequence, 200, "it reads on from there");
}

/// A subject its recorder never publishes, such as a mistyped channel, is
/// pointed out once.
#[test]
fn a_feed_that_never_sends_is_pointed_out() {
    let path = socket_path();
    let recorder = Recorder::start(&path, "one");
    let mut feed = DirectFeed::start(None, vec![source(&path, &[OKX, BINANCE])], "test").unwrap();
    expect_connected(&mut feed);
    recorder.publish_level(OKX, 99.0, 1.0);
    direct_message(next_read(&mut feed));

    assert!(feed.readers[0].quiet_at.is_some());
    feed.readers[0].quiet_at = Some(Instant::now());
    let read = next_read(&mut feed);
    let LiveRead::Direct(DirectEvent::Quiet { subject, .. }) = read else {
        panic!("{read:?}");
    };
    assert_eq!(subject, "md.binance.xautusdtp.default");
    assert!(feed.readers[0].events.is_empty() && feed.readers[0].quiet_at.is_none());
}

/// A recorder that answers but whose rings can't be opened, as when a container
/// has the socket and not the files beside it, makes rings for every attempt. So
/// attempts back off, and the reports do not repeat for each ring's new name.
#[test]
fn rings_that_cannot_be_opened_are_retried_slowly() {
    use std::io::{BufRead, BufReader, Write};
    let path = socket_path();
    let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let attempt = counted.fetch_add(1, Ordering::Relaxed);
            let subscribe = BufReader::new(&stream).lines().nth(1).unwrap().unwrap();
            let subject = subscribe.strip_prefix("SUB ").unwrap();
            writeln!(stream, "RING {subject} /nonexistent/md.sock.{attempt}.ring").unwrap();
        }
    });
    let mut feed = DirectFeed::start(None, vec![source(&path, &[OKX])], "test").unwrap();
    let LiveRead::Direct(DirectEvent::Unavailable { error, .. }) = next_read(&mut feed) else {
        panic!("no report");
    };
    assert!(
        error.contains("shared memory") && error.contains(".ring"),
        "{error}"
    );

    // From 20 ms, doubling: the sixth retry comes 1.26 s after the first try.
    let end = Instant::now() + Duration::from_secs(1);
    while Instant::now() < end {
        match feed.next_message(Duration::from_millis(50), false).unwrap() {
            LiveRead::Idle => {}
            LiveRead::VenueWoke => {
                live_wake::installed().unwrap().take();
            }
            read => panic!("reported again: {read:?}"),
        }
    }
    let attempts = attempts.load(Ordering::Relaxed);
    assert!((2..=7).contains(&attempts), "{attempts} attempts");
}
