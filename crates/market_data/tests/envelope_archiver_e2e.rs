//! End-to-end integration test for `envelope_archiver` and
//! `GenericHistoricalSource`.
//!
//! Runs in its own integration-test process so setting
//! `MARKET_DATA_SEGMENT_SPOOL` cannot race with unrelated library unit tests.

use apache_avro::{Reader as AvroReader, types::Value as AvroValue};
use monte_core::{InstrumentId, Side};
use monte_engine::{BookSnapshot, MarketDataEngine, MarketDataPacket, MarketDataUpdate};
use monte_feed::{FeedBookLevel, ScalarUpdate};
use monte_market_data::generic_archive::{ArchiverConfig, EXTERNAL_ARCHIVE_DIR, run_archiver_loop};
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_market_data::live_publish::{
    LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate, LiveSide, encode_envelope_payload,
    live_updates_from_market_data_updates, market_data_subject,
};
use monte_market_data::recorder_common::AvroCodecChoice;
use monte_market_data::replay::{
    HistoricalFeedSource, HistoricalMarketDataReader, HistoricalReplayRun,
};
use monte_signals::{SignalRegistry, SignalValue};
use serde_json::json;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};

static SPOOL_ENV_LOCK: Mutex<()> = Mutex::new(());

fn with_spool_env<T>(spool_dir: Option<&Path>, f: impl FnOnce() -> T) -> T {
    let _guard = SPOOL_ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // SAFETY: serialized across tests in this integration binary by SPOOL_ENV_LOCK.
    unsafe {
        match spool_dir {
            Some(dir) => std::env::set_var("MARKET_DATA_SEGMENT_SPOOL", dir),
            None => std::env::set_var("MARKET_DATA_SEGMENT_SPOOL", "none"),
        }
    }
    let result = f();
    // SAFETY: restore process env before releasing SPOOL_ENV_LOCK.
    unsafe {
        std::env::remove_var("MARKET_DATA_SEGMENT_SPOOL");
    }
    result
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "monte-generic-archive-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn collect_files(root: &Path, extension: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some(extension) {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

fn spawn_fake_nats(
    messages: Vec<(String, Vec<u8>)>,
    drop_connection: bool,
    done: Arc<AtomicBool>,
) -> (String, thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer
            .write_all(b"INFO {\"server_id\":\"fake\",\"version\":\"2.10.0\"}\r\n")
            .unwrap();
        writer.flush().unwrap();

        let mut subscribed = Vec::new();
        loop {
            let mut line = String::new();
            let read = reader.read_line(&mut line).unwrap();
            if read == 0 {
                break;
            }
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.starts_with("CONNECT ") {
                continue;
            }
            if let Some(rest) = trimmed.strip_prefix("SUB ") {
                let subject = rest.split_whitespace().next().unwrap().to_owned();
                subscribed.push(subject);
                continue;
            }
            if trimmed == "PING" {
                writer.write_all(b"PONG\r\n").unwrap();
                writer.flush().unwrap();
                break;
            }
        }

        for (subject, payload) in messages {
            write!(writer, "MSG {subject} 1 {}\r\n", payload.len()).unwrap();
            writer.write_all(&payload).unwrap();
            writer.write_all(b"\r\n").unwrap();
        }
        writer.flush().unwrap();

        if !drop_connection {
            while !done.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(20));
            }
        }
        subscribed
    });
    (addr, handle)
}

#[test]
fn envelope_archiver_writes_segments_spool_events_and_replays_with_exact_parity() {
    let root = temp_dir("e2e-parity");
    let spool_dir = root.join("spool");
    let instrument = InstrumentId::from("EXT_MODEL.MONUSDC");
    let subject = market_data_subject("ext_model", "monusdc", "default");

    // 2026-11-23T20:59:50Z .. 21:00:05Z, crossing the 21:00:00Z 60s window boundary.
    const T0: u64 = 1_795_467_590_000_000_000;
    const T1: u64 = 1_795_467_592_000_000_000;
    const T2: u64 = 1_795_467_595_000_000_000;
    const T3: u64 = 1_795_467_601_000_000_000;
    const T4: u64 = 1_795_467_603_000_000_000;
    const END: u64 = 1_795_467_610_000_000_000;

    let envelopes: Vec<Vec<u8>> = vec![
        // Heartbeat / instrument announcement must be ignored.
        json!({
            "schema_version": 1,
            "packet_type": "Heartbeat",
            "instruments": [{"subject": subject, "exchange": "EXT_MODEL", "instrument": "MONUSDC"}]
        })
        .to_string()
        .into_bytes(),
        // 1. Flat BookSnapshot + Scalar in window 1.
        encode_envelope_payload(
            &LiveEnvelopeMeta::new("EXT_MODEL", "MONUSDC", 0, "sess-1", T0 as i64, T0 as i64)
                .with_market_type("spot"),
            &[
                LiveMarketDataUpdate::BookSnapshot {
                    bids: vec![LiveBookLevel::new(0.0250, 1000.0)],
                    asks: vec![LiveBookLevel::new(0.0252, 1200.0)],
                },
                LiveMarketDataUpdate::Scalar {
                    key: "fair_value".to_owned(),
                    value: Some(0.02512),
                },
            ],
            T0,
        )
        .unwrap(),
        // 2. Flat BookDelta + Trade in window 1.
        encode_envelope_payload(
            &LiveEnvelopeMeta::new("EXT_MODEL", "MONUSDC", 1, "sess-1", T1 as i64, T1 as i64),
            &[
                LiveMarketDataUpdate::BookDelta {
                    side: LiveSide::Buy,
                    price: 0.0250,
                    qty_before: Some(1000.0),
                    qty_after: 850.0,
                    level: Some(0),
                },
                LiveMarketDataUpdate::Trade {
                    side: LiveSide::Sell,
                    price: 0.0250,
                    quantity: 150.0,
                    trade_id: Some("t-1".to_owned()),
                },
            ],
            T1,
        )
        .unwrap(),
        // 3. Explicit scalar invalidation via MarketDataUpdate in window 1.
        encode_envelope_payload(
            &LiveEnvelopeMeta::new("EXT_MODEL", "MONUSDC", 2, "sess-1", T2 as i64, T2 as i64),
            &live_updates_from_market_data_updates(vec![MarketDataUpdate::scalar_update(
                ScalarUpdate::new(T2, instrument.clone(), "fair_value", None),
            )]),
            T2,
        )
        .unwrap(),
        // 4. Window 2: full MarketDataUpdate BookSnapshot + scalar recovery.
        encode_envelope_payload(
            &LiveEnvelopeMeta::new("EXT_MODEL", "MONUSDC", 3, "sess-1", T3 as i64, T3 as i64),
            &live_updates_from_market_data_updates(vec![
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    T3,
                    instrument.clone(),
                    vec![FeedBookLevel::aggregate(0.0251, 900.0)],
                    vec![FeedBookLevel::aggregate(0.0253, 1100.0)],
                )),
                MarketDataUpdate::scalar_update(ScalarUpdate::new(
                    T3,
                    instrument.clone(),
                    "fair_value",
                    Some(0.02521),
                )),
            ]),
            T3,
        )
        .unwrap(),
        // 5. Window 2: flat scalar with explicit null then another key.
        json!({
            "schema_version": 1,
            "exchange": "EXT_MODEL",
            "instrument": "MONUSDC",
            "channel": "default",
            "publisher_sequence": 4,
            "publisher_session_id": "sess-1",
            "packet_type": "Data",
            "event_ts_ns": T4,
            "received_ts_ns": T4,
            "updates": [
                {"type": "Scalar", "key": "confidence", "value": 0.95},
                {"type": "Scalar", "key": "stale_flag", "value": null}
            ]
        })
        .to_string()
        .into_bytes(),
    ];

    // Expected packets directly from live_consume (exact live parity baseline).
    let expected_packets: Vec<MarketDataPacket> = envelopes
        .iter()
        .filter_map(|payload| expected_packet(payload))
        .collect();
    assert_eq!(expected_packets.len(), 5);

    let messages: Vec<(String, Vec<u8>)> = envelopes
        .iter()
        .map(|payload| (subject.clone(), payload.clone()))
        .collect();

    let done = Arc::new(AtomicBool::new(false));
    let (addr, server_handle) = spawn_fake_nats(messages, true, Arc::clone(&done));

    let config = ArchiverConfig {
        market_data_root: root.clone(),
        archive_dir: root.join(EXTERNAL_ARCHIVE_DIR),
        nats_addr: addr,
        subjects: vec!["md.ext_model.>".to_owned()],
        segment_duration: Some(Duration::from_secs(60)),
        codec: AvroCodecChoice::Null,
        run_seconds: None,
    };
    let stop = AtomicBool::new(false);

    let run_result = with_spool_env(Some(&spool_dir), || run_archiver_loop(&config, &stop));

    // Dropping the fake NATS connection must cause fail-fast Err exit.
    let err = run_result.expect_err("archiver must exit with error on NATS disconnect");
    assert!(
        format!("{err:#}").contains("NATS"),
        "unexpected disconnect error: {err:#}"
    );
    let subscribed = server_handle.join().unwrap();
    assert_eq!(subscribed, vec!["md.ext_model.>"]);

    // Verify two finalized Avro segments under external/ext_model/monusdc/default/2026/11/23/.
    let expected_day_dir = root.join("external/ext_model/monusdc/default/2026/11/23");
    let avro_files = collect_files(&expected_day_dir, "avro");
    assert_eq!(
        avro_files.len(),
        2,
        "expected two rotated finalized segments, got {avro_files:?}"
    );
    let mut session_ids = Vec::new();
    let mut archived_update_types = Vec::new();
    for path in &avro_files {
        let stem = path.file_stem().unwrap().to_str().unwrap();
        assert!(
            stem.contains('_'),
            "segment must be finalized (<start>_<end>.avro), got {}",
            path.display()
        );
        let reader = AvroReader::new(fs::File::open(path).unwrap()).unwrap();
        for record in reader {
            let AvroValue::Record(fields) = record.unwrap() else {
                panic!("expected Avro record");
            };
            let mut session = None;
            let mut updates_json = None;
            for (name, value) in fields {
                if name == "publisherSessionId" {
                    session = Some(value);
                } else if name == "updatesJson" {
                    let AvroValue::String(text) = value else {
                        panic!("updatesJson must be string");
                    };
                    updates_json = Some(text);
                }
            }
            session_ids.push(session.expect("publisherSessionId field must exist"));
            let updates_json = updates_json.expect("updatesJson field must exist");
            let parsed_updates: Vec<serde_json::Value> =
                serde_json::from_str(&updates_json).unwrap();
            let types: Vec<String> = parsed_updates
                .iter()
                .map(|entry| {
                    // Must be canonical wire objects (type-tagged), never internal Rust MarketDataUpdate JSON.
                    assert!(
                        entry.get("header").is_none() && entry.get("payload").is_none(),
                        "updatesJson must store canonical wire updates, not raw MarketDataUpdate: {updates_json}"
                    );
                    entry["type"]
                        .as_str()
                        .expect("canonical wire update must carry string type")
                        .to_owned()
                })
                .collect();
            archived_update_types.push(types);
        }
    }
    assert_eq!(
        session_ids,
        vec![AvroValue::Union(1, Box::new(AvroValue::String("sess-1".to_owned()))); 5]
    );
    assert_eq!(
        archived_update_types,
        vec![
            vec!["BookSnapshot", "Scalar"],
            vec!["BookDelta", "Trade"],
            vec!["Scalar"],
            vec!["BookSnapshot", "Scalar"],
            vec!["Scalar", "Scalar"],
        ]
    );

    // Verify spool received one announcement per finalized segment.
    let spool_events = collect_files(&spool_dir, "json");
    assert_eq!(spool_events.len(), 2, "spool events: {spool_events:?}");
    let mut announced_paths: Vec<PathBuf> = spool_events
        .iter()
        .map(|path| {
            let payload: serde_json::Value =
                serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            assert_eq!(payload["schema_version"], 1);
            PathBuf::from(payload["local_path"].as_str().unwrap())
        })
        .collect();
    announced_paths.sort();
    assert_eq!(announced_paths, avro_files);

    // Verify GenericHistoricalSource replays exact packets (one-shot and continuous).
    let reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let replayed = reader.load_packets(&instrument, T0, END).unwrap();
    assert_eq!(replayed, expected_packets);

    let run =
        HistoricalReplayRun::from_paths(Some(root.clone()), [instrument.clone()], T0, END).unwrap();
    let mut continuous_stream = run.load_continuous_packet_stream(5_000_000_000).unwrap();
    let continuous_packets: Vec<MarketDataPacket> = continuous_stream.by_ref().collect();
    continuous_stream.take_error().unwrap();
    assert_eq!(continuous_packets, expected_packets);

    // Feed replayed packets through MarketDataEngine with Midpoint + ExternalScalar.
    let signal_configs = vec![
        serde_json::from_value(json!({
            "id": "Midpoint:m",
            "type": "Midpoint",
            "instrument": "EXT_MODEL.MONUSDC"
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "id": "ExternalScalar:fv",
            "type": "ExternalScalar",
            "instrument": "EXT_MODEL.MONUSDC",
            "key": "fair_value"
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "id": "ExternalScalar:conf",
            "type": "ExternalScalar",
            "instrument": "EXT_MODEL.MONUSDC",
            "key": "confidence"
        }))
        .unwrap(),
    ];
    let mut engine = MarketDataEngine::from_signal_configs(
        &signal_configs,
        [instrument.clone()],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    for packet in replayed {
        engine.on_packet(packet);
        engine.on_before_end_of_packet();
        engine.on_after_packet();
    }
    assert!(engine.feed_is_valid(&instrument));
    assert_eq!(
        engine
            .signal_snapshot(&monte_core::SignalId::from("ExternalScalar:fv"))
            .unwrap()
            .value,
        SignalValue::Number(0.02521)
    );
    assert_eq!(
        engine
            .signal_snapshot(&monte_core::SignalId::from("ExternalScalar:conf"))
            .unwrap()
            .value,
        SignalValue::Number(0.95)
    );
    assert_eq!(engine.feeds[&instrument].best_bid().unwrap().price, 0.0251);
    assert_eq!(engine.feeds[&instrument].best_ask().unwrap().price, 0.0253);

    // Unknown non-external exchange with no archive still errors as unsupported.
    let unknown = reader
        .load_packets(&InstrumentId::from("UNKNOWNVENUE.FOO"), T0, END)
        .unwrap_err();
    assert!(
        format!("{unknown:#}").contains("unsupported historical market data exchange UNKNOWNVENUE"),
        "{unknown:#}"
    );
    assert_eq!(
        expected_packets[1].updates()[1]
            .as_trade_update()
            .unwrap()
            .side,
        Side::Sell
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn envelope_archiver_fails_fast_on_archive_write_error() {
    let root = temp_dir("fail-fast-write");
    let archive_dir = root.join(EXTERNAL_ARCHIVE_DIR);
    fs::create_dir_all(&archive_dir).unwrap();
    // Place a regular file where external/binance/ must be created so writing fails.
    fs::write(archive_dir.join("binance"), b"not-a-directory").unwrap();

    const T0: u64 = 1_795_467_590_000_000_000;
    let subject = market_data_subject("binance", "btcusdt", "bbo");
    let mut meta = LiveEnvelopeMeta::new("BINANCE", "BTCUSDT", 0, "sess-err", T0 as i64, T0 as i64);
    meta.channel = "bbo".to_owned();
    let payload = encode_envelope_payload(
        &meta,
        &[LiveMarketDataUpdate::BookSnapshot {
            bids: vec![LiveBookLevel::new(90_000.0, 1.5)],
            asks: vec![LiveBookLevel::new(90_001.0, 2.0)],
        }],
        T0,
    )
    .unwrap();

    let done = Arc::new(AtomicBool::new(false));
    // Keep the NATS connection open so the error must come from storage failure, not disconnect.
    let (addr, server_handle) = spawn_fake_nats(vec![(subject, payload)], false, Arc::clone(&done));

    let config = ArchiverConfig {
        market_data_root: root.clone(),
        archive_dir,
        nats_addr: addr,
        subjects: vec!["md.binance.>".to_owned()],
        segment_duration: Some(Duration::from_secs(60)),
        codec: AvroCodecChoice::Null,
        run_seconds: None,
    };
    let stop = AtomicBool::new(false);
    let result = with_spool_env(None, || run_archiver_loop(&config, &stop));
    done.store(true, Ordering::Release);
    server_handle.join().unwrap();

    let err = result.expect_err("archiver must fail fast on filesystem write failure");
    let rendered = format!("{err:#}");
    assert!(
        rendered.contains("failed to archive message")
            && rendered.contains("md.binance.btcusdt.bbo"),
        "expected fail-fast archive write error, got: {rendered}"
    );
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn generic_replay_preserves_exact_live_packet_boundaries_for_same_timestamp_envelopes() {
    let root = temp_dir("exact-packet-boundaries");
    let instrument = InstrumentId::from("EXT_MODEL.MONUSDC");
    let subject = market_data_subject("ext_model", "monusdc", "default");

    const T0: u64 = 1_795_467_590_000_000_000;
    const T1: u64 = T0 + 100_000;
    const END: u64 = T0 + 5_000_000_000;

    // Three independently published envelopes with receive timestamps [T0, T0, T0 + 100_000].
    let envelopes = vec![
        encode_envelope_payload(
            &LiveEnvelopeMeta::new("EXT_MODEL", "MONUSDC", 0, "sess-b", T0 as i64, T0 as i64),
            &[LiveMarketDataUpdate::Scalar {
                key: "fair_value".to_owned(),
                value: Some(0.0250),
            }],
            T0,
        )
        .unwrap(),
        encode_envelope_payload(
            &LiveEnvelopeMeta::new("EXT_MODEL", "MONUSDC", 1, "sess-b", T0 as i64, T0 as i64),
            &[LiveMarketDataUpdate::Scalar {
                key: "fair_value".to_owned(),
                value: Some(0.0251),
            }],
            T0,
        )
        .unwrap(),
        encode_envelope_payload(
            &LiveEnvelopeMeta::new("EXT_MODEL", "MONUSDC", 2, "sess-b", T1 as i64, T1 as i64),
            &[LiveMarketDataUpdate::Scalar {
                key: "fair_value".to_owned(),
                value: Some(0.0252),
            }],
            T1,
        )
        .unwrap(),
    ];

    let expected_packets: Vec<MarketDataPacket> = envelopes
        .iter()
        .filter_map(|payload| expected_packet(payload))
        .collect();
    assert_eq!(expected_packets.len(), 3);

    let messages: Vec<(String, Vec<u8>)> = envelopes
        .into_iter()
        .map(|payload| (subject.clone(), payload))
        .collect();
    let done = Arc::new(AtomicBool::new(false));
    let (addr, server_handle) = spawn_fake_nats(messages, true, Arc::clone(&done));

    let config = ArchiverConfig {
        market_data_root: root.clone(),
        archive_dir: root.join(EXTERNAL_ARCHIVE_DIR),
        nats_addr: addr,
        subjects: vec!["md.ext_model.>".to_owned()],
        segment_duration: Some(Duration::from_secs(60)),
        codec: AvroCodecChoice::Null,
        run_seconds: None,
    };
    let stop = AtomicBool::new(false);
    let _ = with_spool_env(None, || run_archiver_loop(&config, &stop));
    server_handle.join().unwrap();

    let reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let replayed = reader.load_packets(&instrument, T0, END).unwrap();
    assert_eq!(
        replayed.len(),
        3,
        "distinct envelopes sharing timestamp T0 must not be merged into one packet"
    );
    assert_eq!(replayed, expected_packets);

    let run = HistoricalReplayRun::from_paths(Some(root.clone()), [instrument], T0, END).unwrap();
    let mut stream = run.load_continuous_packet_stream(1_000_000_000).unwrap();
    let continuous: Vec<MarketDataPacket> = stream.by_ref().collect();
    stream.take_error().unwrap();
    assert_eq!(continuous, expected_packets);

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn explicit_archive_source_and_channel_selects_external_over_native_binance() {
    let root = temp_dir("explicit-source-channel");

    // Copy real native BINANCE.BTCUSDT fixture into temp_root/binance/spot/events/BTCUSDT/.
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let native_src = repo_root.join("tests/fixtures/market_data/binance/spot/events/BTCUSDT");
    let native_dst = root.join("binance/spot/events/BTCUSDT");
    fs::create_dir_all(native_dst.join("2026/10/25")).unwrap();
    fs::copy(
        native_src.join("legacy-market.json"),
        native_dst.join("legacy-market.json"),
    )
    .unwrap();
    fs::copy(
        native_src.join("2026/10/25/1792966930000000000_1792967000000000000.avro"),
        native_dst.join("2026/10/25/1792966930000000000_1792967000000000000.avro"),
    )
    .unwrap();

    // Archive external BINANCE.BTCUSDT on channel "bbo" in the exact same time window,
    // plus an EXT_MODEL.MONUSDC archive to test explicit native rejection.
    const START: u64 = 1_792_966_930_000_000_000;
    const T_EXT: u64 = 1_792_966_940_000_000_000;
    const END: u64 = 1_792_967_000_000_000_000;

    let mut bbo_meta = LiveEnvelopeMeta::new(
        "BINANCE",
        "BTCUSDT",
        0,
        "sess-bbo",
        T_EXT as i64,
        T_EXT as i64,
    );
    bbo_meta.channel = "bbo".to_owned();
    let bbo_payload = encode_envelope_payload(
        &bbo_meta,
        &[
            LiveMarketDataUpdate::BookSnapshot {
                bids: vec![LiveBookLevel::new(123_456.0, 2.5)],
                asks: vec![LiveBookLevel::new(123_457.0, 3.5)],
            },
            LiveMarketDataUpdate::Scalar {
                key: "bbo_signal".to_owned(),
                value: Some(0.42),
            },
        ],
        T_EXT,
    )
    .unwrap();
    let expected_external = expected_packet(&bbo_payload).unwrap();

    let ext_model_payload = encode_envelope_payload(
        &LiveEnvelopeMeta::new(
            "EXT_MODEL",
            "MONUSDC",
            0,
            "sess-ext",
            T_EXT as i64,
            T_EXT as i64,
        ),
        &[LiveMarketDataUpdate::Scalar {
            key: "fair_value".to_owned(),
            value: Some(0.025),
        }],
        T_EXT,
    )
    .unwrap();

    let messages = vec![
        (
            market_data_subject("binance", "btcusdt", "bbo"),
            bbo_payload,
        ),
        (
            market_data_subject("ext_model", "monusdc", "default"),
            ext_model_payload,
        ),
    ];
    let done = Arc::new(AtomicBool::new(false));
    let (addr, server_handle) = spawn_fake_nats(messages, true, Arc::clone(&done));
    let config = ArchiverConfig {
        market_data_root: root.clone(),
        archive_dir: root.join(EXTERNAL_ARCHIVE_DIR),
        nats_addr: addr,
        subjects: vec!["md.>".to_owned()],
        segment_duration: Some(Duration::from_secs(60)),
        codec: AvroCodecChoice::Null,
        run_seconds: None,
    };
    let stop = AtomicBool::new(false);
    let _ = with_spool_env(None, || run_archiver_loop(&config, &stop));
    server_handle.join().unwrap();

    let btc = InstrumentId::from("BINANCE.BTCUSDT");
    let ext_mon = InstrumentId::from("EXT_MODEL.MONUSDC");

    // 1. Explicit external + channel "bbo" replays the external archive even with native present.
    let external_reader = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .with_feed_source(
            btc.clone(),
            HistoricalFeedSource::external(Some("bbo".to_owned())),
        );
    let external_packets = external_reader.load_packets(&btc, START, END).unwrap();
    assert_eq!(external_packets, vec![expected_external.clone()]);

    // 2. Default reader (no feed_sources override) still dispatches BINANCE.BTCUSDT to native.
    let default_reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let native_packets = default_reader.load_packets(&btc, START, END).unwrap();
    assert!(
        !native_packets.is_empty(),
        "expected native Binance packets from fixture"
    );
    assert_ne!(
        native_packets, external_packets,
        "default reader must read native Binance archive, not external"
    );

    // 3. Explicit native matches default native for BINANCE.BTCUSDT.
    let explicit_native = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .with_feed_source(btc.clone(), HistoricalFeedSource::native());
    assert_eq!(
        explicit_native.load_packets(&btc, START, END).unwrap(),
        native_packets
    );

    // 4. Requesting a missing external channel fails clearly.
    let missing_channel_err = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .with_feed_source(
            btc.clone(),
            HistoricalFeedSource::external(Some("trades".to_owned())),
        )
        .load_packets(&btc, START, END)
        .unwrap_err();
    assert!(
        format!("{missing_channel_err:#}").contains("trades"),
        "expected error naming missing channel, got: {missing_channel_err:#}"
    );

    // 5. Explicit native on an external-only venue never falls back to external/.
    let forced_native_ext_err = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .with_feed_source(ext_mon.clone(), HistoricalFeedSource::native())
        .load_packets(&ext_mon, START, END)
        .unwrap_err();
    assert!(
        format!("{forced_native_ext_err:#}")
            .contains("unsupported historical market data exchange EXT_MODEL"),
        "unexpected error: {forced_native_ext_err:#}"
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn envelope_archiver_rotates_expired_idle_partition_during_steady_traffic() {
    let root = temp_dir("steady-traffic-rotation");

    // 1s UTC segment boundary: place the idle partition's single row 250 ms
    // before the boundary so its segment expires while the active partition
    // keeps receiving a message every 40 ms (never hitting IDLE_POLL_TIMEOUT).
    const WINDOW_END: u64 = 1_795_467_601_000_000_000;
    const IDLE_TS: u64 = WINDOW_END - 250_000_000;
    const ACTIVE_BASE_TS: u64 = WINDOW_END - 240_000_000;

    let idle_subject = market_data_subject("ext_model", "idle", "default");
    let active_subject = market_data_subject("ext_model", "active", "default");
    let idle_payload = encode_envelope_payload(
        &LiveEnvelopeMeta::new(
            "EXT_MODEL",
            "IDLE",
            0,
            "sess-idle",
            IDLE_TS as i64,
            IDLE_TS as i64,
        ),
        &[LiveMarketDataUpdate::Scalar {
            key: "score".to_owned(),
            value: Some(1.0),
        }],
        IDLE_TS,
    )
    .unwrap();

    let expected_finalized = root
        .join("external/ext_model/idle/default/2026/11/23")
        .join(format!("{IDLE_TS}_{WINDOW_END}.avro"));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let archiver_done = Arc::new(AtomicBool::new(false));
    let rotated_during_traffic = Arc::new(AtomicBool::new(false));

    let server_stop = Arc::clone(&stop);
    let server_archiver_done = Arc::clone(&archiver_done);
    let server_rotated = Arc::clone(&rotated_during_traffic);
    let expected_path_for_server = expected_finalized.clone();

    let server_handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer
            .write_all(b"INFO {\"server_id\":\"fake\",\"version\":\"2.10.0\"}\r\n")
            .unwrap();
        writer.flush().unwrap();

        loop {
            let mut line = String::new();
            let read = reader.read_line(&mut line).unwrap();
            if read == 0 {
                break;
            }
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed == "PING" {
                writer.write_all(b"PONG\r\n").unwrap();
                writer.flush().unwrap();
                break;
            }
        }

        // Send one message for the idle partition.
        write!(writer, "MSG {idle_subject} 1 {}\r\n", idle_payload.len()).unwrap();
        writer.write_all(&idle_payload).unwrap();
        writer.write_all(b"\r\n").unwrap();
        writer.flush().unwrap();

        // Stream steady messages on the active partition every 40 ms so
        // next_message_timeout(200ms) never times out with Ok(None).
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut seq = 0u64;
        while Instant::now() < deadline {
            if expected_path_for_server.is_file() {
                server_rotated.store(true, Ordering::Release);
                server_stop.store(true, Ordering::Release);
                break;
            }
            let ts = ACTIVE_BASE_TS + seq * 40_000_000;
            let payload = encode_envelope_payload(
                &LiveEnvelopeMeta::new(
                    "EXT_MODEL",
                    "ACTIVE",
                    seq as i64,
                    "sess-active",
                    ts as i64,
                    ts as i64,
                ),
                &[LiveMarketDataUpdate::Scalar {
                    key: "score".to_owned(),
                    value: Some(seq as f64),
                }],
                ts,
            )
            .unwrap();
            write!(writer, "MSG {active_subject} 1 {}\r\n", payload.len()).unwrap();
            writer.write_all(&payload).unwrap();
            writer.write_all(b"\r\n").unwrap();
            writer.flush().unwrap();
            seq += 1;
            thread::sleep(Duration::from_millis(40));
        }
        server_stop.store(true, Ordering::Release);
        while !server_archiver_done.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(10));
        }
    });

    let config = ArchiverConfig {
        market_data_root: root.clone(),
        archive_dir: root.join(EXTERNAL_ARCHIVE_DIR),
        nats_addr: addr,
        subjects: vec!["md.ext_model.>".to_owned()],
        segment_duration: Some(Duration::from_secs(1)),
        codec: AvroCodecChoice::Null,
        run_seconds: None,
    };
    let result = with_spool_env(None, || run_archiver_loop(&config, &stop));
    archiver_done.store(true, Ordering::Release);
    server_handle.join().unwrap();

    result.expect("archiver must shut down cleanly once stop is set");
    assert!(
        rotated_during_traffic.load(Ordering::Acquire),
        "idle partition segment {} should have rotated while active traffic was streaming",
        expected_finalized.display()
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn run_archiver_loop_rejects_overlapping_subjects_before_connecting() {
    let root = temp_dir("overlapping-subjects");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let config = ArchiverConfig {
        market_data_root: root.clone(),
        archive_dir: root.join(EXTERNAL_ARCHIVE_DIR),
        nats_addr: addr,
        subjects: vec!["md.>".to_owned(), "md.binance.*.bbo".to_owned()],
        segment_duration: Some(Duration::from_secs(60)),
        codec: AvroCodecChoice::Null,
        run_seconds: None,
    };
    let stop = AtomicBool::new(false);
    let err = run_archiver_loop(&config, &stop)
        .expect_err("overlapping ArchiverConfig subjects must be rejected immediately");
    assert!(
        format!("{err:#}").contains("overlapping"),
        "unexpected error: {err:#}"
    );
    assert!(
        matches!(
            listener.accept(),
            Err(io_err) if io_err.kind() == std::io::ErrorKind::WouldBlock
        ),
        "run_archiver_loop must fail before connecting to NATS"
    );
    assert!(
        !config.archive_dir.exists(),
        "no archive directory or duplicate records should be written"
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn canonical_wire_archive_preserves_unscaled_quantities_delta_batches_and_scales_once_on_replay() {
    let root = temp_dir("wire-scale-and-deltas");
    // GATE.ADAUSDTP has quantity_multiplier = 10 in instrument-metadata.json.
    let instrument = InstrumentId::from("GATE.ADAUSDTP");
    let subject = market_data_subject("gate", "adausdtp", "bbo");

    const T0: u64 = 1_795_467_590_000_000_000;
    const T1: u64 = 1_795_467_591_000_000_000;
    const END: u64 = 1_795_467_595_000_000_000;

    let mut meta0 = LiveEnvelopeMeta::new("GATE", "ADAUSDTP", 0, "sess-gate", T0 as i64, T0 as i64);
    meta0.channel = "bbo".to_owned();
    let mut meta1 = LiveEnvelopeMeta::new("GATE", "ADAUSDTP", 1, "sess-gate", T1 as i64, T1 as i64);
    meta1.channel = "bbo".to_owned();

    let envelopes = vec![
        encode_envelope_payload(
            &meta0,
            &[LiveMarketDataUpdate::BookSnapshot {
                bids: vec![LiveBookLevel::new(0.50, 3.0)],
                asks: vec![LiveBookLevel::new(0.51, 4.0)],
            }],
            T0,
        )
        .unwrap(),
        // Two consecutive BookDeltas, a RowBoundary, another BookDelta, a Trade, and a Scalar.
        encode_envelope_payload(
            &meta1,
            &[
                LiveMarketDataUpdate::BookDelta {
                    side: LiveSide::Buy,
                    price: 0.50,
                    qty_before: Some(3.0),
                    qty_after: 5.0,
                    level: None,
                },
                LiveMarketDataUpdate::BookDelta {
                    side: LiveSide::Sell,
                    price: 0.51,
                    qty_before: None,
                    qty_after: 2.0,
                    level: None,
                },
                LiveMarketDataUpdate::RowBoundary,
                LiveMarketDataUpdate::BookDelta {
                    side: LiveSide::Buy,
                    price: 0.49,
                    qty_before: None,
                    qty_after: 7.0,
                    level: None,
                },
                LiveMarketDataUpdate::Trade {
                    side: LiveSide::Buy,
                    price: 0.51,
                    quantity: 2.0,
                    trade_id: Some("t-42".to_owned()),
                },
                LiveMarketDataUpdate::Scalar {
                    key: "skew_bps".to_owned(),
                    value: Some(-1.5),
                },
            ],
            T1,
        )
        .unwrap(),
    ];

    // Live consumer scales each contract quantity by 10x once.
    let expected_packets: Vec<MarketDataPacket> = envelopes
        .iter()
        .map(|payload| expected_packet(payload).unwrap())
        .collect();
    assert_eq!(
        expected_packets[0].updates()[0]
            .as_book_snapshot()
            .unwrap()
            .bids[0]
            .quantity(),
        30.0
    );
    assert_eq!(expected_packets[1].updates().len(), 4); // MultiLevel(2), MultiLevel(1), Trade, Scalar

    let messages: Vec<(String, Vec<u8>)> = envelopes
        .into_iter()
        .map(|payload| (subject.clone(), payload))
        .collect();
    let done = Arc::new(AtomicBool::new(false));
    let (addr, server_handle) = spawn_fake_nats(messages, true, Arc::clone(&done));
    let config = ArchiverConfig {
        market_data_root: root.clone(),
        archive_dir: root.join(EXTERNAL_ARCHIVE_DIR),
        nats_addr: addr,
        subjects: vec!["md.gate.*.bbo".to_owned()],
        segment_duration: Some(Duration::from_secs(60)),
        codec: AvroCodecChoice::Null,
        run_seconds: None,
    };
    let stop = AtomicBool::new(false);
    let _ = with_spool_env(None, || run_archiver_loop(&config, &stop));
    server_handle.join().unwrap();

    // Verify archived Avro rows retain UNSCALED wire quantities (3.0 contracts, not 30.0).
    let avro_files = collect_files(&root.join("external/gate/adausdtp/bbo"), "avro");
    assert_eq!(avro_files.len(), 1);
    let mut archived_rows = Vec::new();
    for record in AvroReader::new(fs::File::open(&avro_files[0]).unwrap()).unwrap() {
        let AvroValue::Record(fields) = record.unwrap() else {
            panic!("expected Avro record");
        };
        let updates_json = fields
            .into_iter()
            .find_map(|(name, value)| match (name.as_str(), value) {
                ("updatesJson", AvroValue::String(text)) => Some(text),
                _ => None,
            })
            .unwrap();
        archived_rows.push(serde_json::from_str::<serde_json::Value>(&updates_json).unwrap());
    }
    assert_eq!(archived_rows.len(), 2);
    assert_eq!(archived_rows[0][0]["type"], "BookSnapshot");
    assert_eq!(archived_rows[0][0]["bids"][0]["quantity"], 3.0);
    assert_eq!(archived_rows[1][2]["type"], "RowBoundary");
    assert_eq!(archived_rows[1][4]["quantity"], 2.0);
    assert_eq!(archived_rows[1][5]["value"], -1.5);

    // Replay scales ONCE via quantity_scaling and matches live packets identically!
    let reader = HistoricalMarketDataReader::new(Some(root.clone()))
        .unwrap()
        .with_feed_source(
            instrument.clone(),
            HistoricalFeedSource::external(Some("bbo".to_owned())),
        );
    let replayed = reader.load_packets(&instrument, T0, END).unwrap();
    assert_eq!(replayed, expected_packets);

    let _ = fs::remove_dir_all(&root);
}

/// Live delivery holds the identity alongside the packet. Replay carries
/// it on the packet itself, so compare both the updates and their origin.
fn expected_packet(payload: &[u8]) -> Option<MarketDataPacket> {
    let parsed = parse_market_data_envelope(payload).unwrap()?;
    let mut packet = parsed.packet?;
    packet.archived_trigger = Some(Arc::new(parsed.meta.market_data_trigger()));
    Some(packet)
}
