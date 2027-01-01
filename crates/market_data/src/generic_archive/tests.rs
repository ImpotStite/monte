use super::config::{
    ArchiverConfig, parse_subjects, subjects_overlap, validate_non_overlapping_subjects,
};
use super::writer::{
    EnvelopeArchiveWriters, SequenceGap, SequenceTracker, WritePacketError,
    sanitize_channel_component, sanitize_path_component,
};
use crate::live_consume::EnvelopeMeta;
use crate::recorder_common::AvroCodecChoice;
use crate::replay::generic::{GenericHistoricalSource, resolve_partition_dir};
use monte_core::InstrumentId;
use monte_engine::MarketDataPacket;
use monte_feed::ScalarUpdate;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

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

#[test]
fn parse_subjects_dedupes_and_rejects_invalid_entries() {
    assert_eq!(
        parse_subjects(" md.ext.>, md.binance.*.bbo, md.ext.> , ").unwrap(),
        vec!["md.ext.>", "md.binance.*.bbo"]
    );
    for invalid in [
        "",
        "   ,  ",
        "md.ext.> bad",
        "md.>.bbo",
        ">.a",
        "a..b",
        ".a",
        "a.",
    ] {
        assert!(
            parse_subjects(invalid).is_err(),
            "expected invalid pattern {invalid:?} to fail"
        );
    }
}

#[test]
fn subjects_overlap_matches_nats_wildcard_semantics() {
    for (a, b) in [
        ("md.>", "md.binance.*.bbo"),
        ("md.a.*", "md.*.b"),
        (">", "md.a"),
        ("md.ext.>", "md.*.*.bbo"),
        ("md.>", "md.a.>"),
        ("*", ">"),
        ("md.a.b", "md.a.b"),
    ] {
        assert!(
            subjects_overlap(a, b),
            "expected {a:?} and {b:?} to overlap"
        );
        assert!(
            subjects_overlap(b, a),
            "expected {b:?} and {a:?} to overlap"
        );
    }

    for (a, b) in [
        ("md.>", "md"),
        ("md.ext.>", "md.*"),
        ("md.*.>", "md.a"),
        ("md.binance.*.default", "md.binance.*.bbo"),
        ("md.binance.>", "md.okx.>"),
        ("md.a.b", "md.a"),
    ] {
        assert!(
            !subjects_overlap(a, b),
            "expected {a:?} and {b:?} to be disjoint"
        );
        assert!(
            !subjects_overlap(b, a),
            "expected {b:?} and {a:?} to be disjoint"
        );
    }
}

#[test]
fn parse_subjects_rejects_overlapping_wildcards_and_accepts_disjoint_sets() {
    for overlapping in [
        "md.>,md.binance.*.bbo",
        "md.a.*,md.*.b",
        "md.ext.>,md.*.*.bbo",
        ">,md.a",
    ] {
        let err = parse_subjects(overlapping).unwrap_err();
        assert!(
            format!("{err:#}").contains("overlapping"),
            "expected overlap error for {overlapping:?}, got: {err:#}"
        );
    }

    assert_eq!(
        parse_subjects("md.binance.*.default,md.binance.*.bbo").unwrap(),
        vec!["md.binance.*.default", "md.binance.*.bbo"]
    );
    assert_eq!(
        parse_subjects("md.binance.>,md.okx.>").unwrap(),
        vec!["md.binance.>", "md.okx.>"]
    );
    assert_eq!(parse_subjects("md.>,md").unwrap(), vec!["md.>", "md"]);

    // Direct validation rejects exact repeats too (parse_subjects deduplicates them first).
    let dup_err =
        validate_non_overlapping_subjects(&["md.ext.>".to_owned(), "md.ext.>".to_owned()])
            .unwrap_err();
    assert!(format!("{dup_err:#}").contains("overlapping"));
}

#[test]
fn sanitize_path_component_blocks_traversal_and_lowercases() {
    assert_eq!(
        sanitize_path_component("EXT_MODEL", "exchange").unwrap(),
        "ext_model"
    );
    assert_eq!(
        sanitize_path_component("Equity.US.SPYUSD", "instrument").unwrap(),
        "equity.us.spyusd"
    );
    assert!(sanitize_path_component("", "channel").is_err());
    assert!(sanitize_path_component(".", "channel").is_err());
    assert!(sanitize_path_component("..", "channel").is_err());
    assert!(sanitize_path_component(".writer.lock", "exchange").is_err());
    assert!(sanitize_path_component(".hidden", "channel").is_err());
    assert!(sanitize_path_component("../foo", "exchange").is_err());
    assert!(sanitize_channel_component("v1.0").is_err());
    assert_eq!(sanitize_channel_component("_bbo_").unwrap(), "_bbo_");
    assert_eq!(sanitize_channel_component("bbo-v1").unwrap(), "bbo-v1");
    assert!(sanitize_channel_component(".").is_err());
    assert!(sanitize_channel_component("...").is_err());
}

#[test]
fn env_config_requires_spool_nats_url_and_subjects() {
    let root = temp_dir("env-config");
    crate::test_env::with_env(
        &[
            ("MARKET_DATA_ROOT", Some(root.to_str().unwrap())),
            ("MARKET_DATA_SEGMENT_SPOOL", None),
            ("MARKET_DATA_NATS_URL", Some("nats://127.0.0.1:4222")),
            ("NATS_URL", None),
            ("NATS_ADDR", None),
            ("ARCHIVE_NATS_SUBJECTS", Some("md.ext.>")),
        ],
        || {
            assert!(ArchiverConfig::from_env().is_err());
        },
    );
    crate::test_env::with_env(
        &[
            ("MARKET_DATA_ROOT", Some(root.to_str().unwrap())),
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("MARKET_DATA_NATS_URL", None),
            ("NATS_URL", None),
            ("NATS_ADDR", None),
            ("ARCHIVE_NATS_SUBJECTS", Some("md.ext.>")),
        ],
        || {
            assert!(ArchiverConfig::from_env().is_err());
        },
    );
    crate::test_env::with_env(
        &[
            ("MARKET_DATA_ROOT", Some(root.to_str().unwrap())),
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("MARKET_DATA_NATS_URL", None),
            ("NATS_URL", Some("nats://127.0.0.1:4222")),
            ("ARCHIVE_NATS_SUBJECTS", Some("md.ext.>,md.binance.*.bbo")),
            ("SEGMENT_SECONDS", Some("60")),
            ("AVRO_CODEC", Some("null")),
        ],
        || {
            let cfg = ArchiverConfig::from_env().unwrap();
            assert_eq!(cfg.nats_addr, "127.0.0.1:4222");
            assert_eq!(cfg.subjects, vec!["md.ext.>", "md.binance.*.bbo"]);
            assert_eq!(cfg.segment_duration, Some(Duration::from_secs(60)));
            assert_eq!(cfg.codec, AvroCodecChoice::Null);
        },
    );
    crate::test_env::with_env(
        &[
            ("MARKET_DATA_ROOT", Some(root.to_str().unwrap())),
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("MARKET_DATA_NATS_URL", None),
            ("NATS_URL", Some("nats://127.0.0.1:4222")),
            ("ARCHIVE_NATS_SUBJECTS", Some("md.>,md.binance.*.bbo")),
        ],
        || {
            let err = ArchiverConfig::from_env().unwrap_err();
            assert!(format!("{err:#}").contains("overlapping"));
        },
    );
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn sequence_tracker_detects_gaps_ignores_reorders_and_resets_on_session_change() {
    let mut tracker = SequenceTracker::default();
    assert_eq!(tracker.observe(Some("sess-1"), Some(0)), None);
    assert_eq!(tracker.observe(Some("sess-1"), Some(1)), None);
    // Out-of-order / duplicate does not report a gap or rewind the high-water mark.
    assert_eq!(tracker.observe(Some("sess-1"), Some(1)), None);
    assert_eq!(tracker.observe(Some("sess-1"), Some(0)), None);
    assert_eq!(tracker.observe(Some("sess-1"), Some(2)), None);
    // Jumping from 2 to 5 reports 2 missed envelopes (3 and 4) and advances to 5.
    assert_eq!(
        tracker.observe(Some("sess-1"), Some(5)),
        Some(SequenceGap {
            expected: 3,
            actual: 5,
            missed: 2,
        })
    );
    assert_eq!(tracker.observe(Some("sess-1"), Some(6)), None);

    // Session change resets cleanly even if the new session restarts at 0 or higher.
    assert_eq!(tracker.observe(Some("sess-2"), Some(0)), None);
    assert_eq!(tracker.observe(Some("sess-2"), Some(1)), None);
    assert_eq!(tracker.observe(Some("sess-3"), Some(10)), None);
    assert_eq!(
        tracker.observe(Some("sess-3"), Some(13)),
        Some(SequenceGap {
            expected: 11,
            actual: 13,
            missed: 2,
        })
    );
}

#[test]
fn renamed_exchange_has_the_same_live_and_replayed_trigger() {
    use crate::live_publish::{LiveEnvelopeMeta, LiveMarketDataUpdate, encode_envelope_payload};

    const T0: u64 = 1_795_467_590_000_000_000;
    let root = temp_dir("renamed-exchange");
    let payload = encode_envelope_payload(
        &LiveEnvelopeMeta::new("KURU", "MONUSDC", 0, "session", T0 as i64, T0 as i64)
            .with_source_sequence(Some(42)),
        &[LiveMarketDataUpdate::Scalar {
            key: "fair_value".to_owned(),
            value: Some(0.025),
        }],
        T0,
    )
    .unwrap();
    let parsed = crate::live_consume::parse_unscaled_market_data_envelope(&payload)
        .unwrap()
        .unwrap();
    let trigger = parsed.meta.market_data_trigger();
    assert_eq!(trigger.instrument.as_str(), "KURU1.MONUSDC");
    assert_eq!(trigger.exchange, "KURU1");

    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let mut writers = EnvelopeArchiveWriters::new(
            root.join("external"),
            Some(Duration::from_secs(60)),
            AvroCodecChoice::Null,
        );
        writers
            .write_packet(&parsed.meta, &parsed.packet.unwrap(), T0 as i64)
            .unwrap();
        writers.close_all((T0 + 1_000) as i64).unwrap();
        let packets = GenericHistoricalSource
            .load_packets(
                &root,
                &trigger.instrument,
                None,
                T0,
                T0 + 1_000,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].archived_trigger.as_deref(), Some(&trigger));
    });
    let _ = fs::remove_dir_all(root);
}

#[test]
fn envelope_archive_writers_tracks_sequence_gaps_and_resets_across_sessions() {
    let root = temp_dir("sequence-gaps");
    let make_meta = |session: &str, seq: u64, ts: u64| EnvelopeMeta {
        feed_id: "EXT_MODEL.MONUSDC.default".to_owned(),
        exchange: "EXT_MODEL".to_owned(),
        instrument: InstrumentId::from("EXT_MODEL.MONUSDC"),
        channel: "default".to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(seq),
        publisher_session_id: Some(session.to_owned()),
        event_ts_ns: Some(ts),
        received_ts_ns: Some(ts),
        normalized_ts_ns: Some(ts),
        published_ts_ns: Some(ts),
    };
    let make_packet = |ts: u64, val: f64| {
        MarketDataPacket::scalar_update(ScalarUpdate::new(
            ts,
            "EXT_MODEL.MONUSDC",
            "alpha",
            Some(val),
        ))
    };

    const T0: u64 = 1_795_467_590_000_000_000;
    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let mut writers = EnvelopeArchiveWriters::new(
            root.join("external"),
            Some(Duration::from_secs(60)),
            AvroCodecChoice::Null,
        );
        writers
            .write_packet(
                &make_meta("sess-1", 0, T0),
                &make_packet(T0, 1.0),
                T0 as i64,
            )
            .unwrap();
        // Empty-updates envelope consumes sequence 1 cleanly.
        writers.observe_empty_envelope(&make_meta("sess-1", 1, T0 + 1));
        writers
            .write_packet(
                &make_meta("sess-1", 2, T0 + 2),
                &make_packet(T0 + 2, 2.0),
                (T0 + 2) as i64,
            )
            .unwrap();
        assert_eq!(writers.sequence_gaps_detected(), 0);

        // Skipping sequence 3 and 4 triggers one gap warning.
        writers
            .write_packet(
                &make_meta("sess-1", 5, T0 + 5),
                &make_packet(T0 + 5, 3.0),
                (T0 + 5) as i64,
            )
            .unwrap();
        assert_eq!(writers.sequence_gaps_detected(), 1);

        // Session change resets tracking cleanly without incrementing gap count.
        writers
            .write_packet(
                &make_meta("sess-2", 0, T0 + 6),
                &make_packet(T0 + 6, 4.0),
                (T0 + 6) as i64,
            )
            .unwrap();
        writers
            .write_packet(
                &make_meta("sess-2", 1, T0 + 7),
                &make_packet(T0 + 7, 5.0),
                (T0 + 7) as i64,
            )
            .unwrap();
        assert_eq!(writers.sequence_gaps_detected(), 1);

        writers.close_all((T0 + 10) as i64).unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn write_packet_classifies_invalid_messages_and_guards_finalized_windows() {
    let root = temp_dir("invalid-and-late");
    const T0: u64 = 1_795_467_540_000_000_000;
    const SEGMENT_NS: u64 = 60_000_000_000;
    let make_meta = |exchange: &str, instrument: &str, channel: &str, ts: u64| EnvelopeMeta {
        feed_id: format!("{instrument}.{channel}"),
        exchange: exchange.to_owned(),
        instrument: InstrumentId::from(instrument),
        channel: channel.to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(0),
        publisher_session_id: Some("sess-1".to_owned()),
        event_ts_ns: Some(ts),
        received_ts_ns: Some(ts),
        normalized_ts_ns: Some(ts),
        published_ts_ns: Some(ts),
    };
    let packet = MarketDataPacket::scalar_update(ScalarUpdate::new(
        T0,
        "EXT_MODEL.MONUSDC",
        "alpha",
        Some(1.0),
    ));

    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let mut writers = EnvelopeArchiveWriters::new(
            root.join("external"),
            Some(Duration::from_secs(60)),
            AvroCodecChoice::Null,
        );

        // Poison-pill path components and >i64::MAX timestamps are InvalidMessage, not ArchiveIo.
        assert!(matches!(
            writers.write_packet(
                &make_meta(".writer.lock", ".writer.lock.MONUSDC", "default", T0),
                &packet,
                T0 as i64,
            ),
            Err(WritePacketError::InvalidMessage(_))
        ));
        assert!(matches!(
            writers.write_packet(
                &make_meta("EXT_MODEL", "EXT_MODEL.MONUSDC", "..", T0),
                &packet,
                T0 as i64,
            ),
            Err(WritePacketError::InvalidMessage(_))
        ));
        assert!(matches!(
            writers.write_packet(
                &make_meta("EXT_MODEL", "EXT_MODEL.MONUSDC", "default", u64::MAX),
                &packet,
                T0 as i64,
            ),
            Err(WritePacketError::InvalidMessage(_))
        ));

        // Healthy write succeeds, expires and finalizes, then a late packet in the closed window is InvalidMessage.
        writers
            .write_packet(
                &make_meta("EXT_MODEL", "EXT_MODEL.MONUSDC", "default", T0),
                &packet,
                T0 as i64,
            )
            .unwrap();
        writers.close_expired((T0 + SEGMENT_NS) as i64).unwrap();
        assert!(matches!(
            writers.write_packet(
                &make_meta("EXT_MODEL", "EXT_MODEL.MONUSDC", "default", T0 + 1_000),
                &packet,
                (T0 + SEGMENT_NS + 1_000) as i64,
            ),
            Err(WritePacketError::InvalidMessage(_))
        ));
        // Next window continues cleanly.
        let next_ts = T0 + SEGMENT_NS + 5_000;
        let next_packet = MarketDataPacket::scalar_update(ScalarUpdate::new(
            next_ts,
            "EXT_MODEL.MONUSDC",
            "alpha",
            Some(2.0),
        ));
        writers
            .write_packet(
                &make_meta("EXT_MODEL", "EXT_MODEL.MONUSDC", "default", next_ts),
                &next_packet,
                next_ts as i64,
            )
            .unwrap();
        // A late packet arriving while the newer segment is open is also rejected
        // as InvalidMessage instead of inverting the open segment filename.
        let mut poison_seq_meta =
            make_meta("EXT_MODEL", "EXT_MODEL.MONUSDC", "default", T0 + 2_000);
        poison_seq_meta.publisher_sequence = Some(u64::MAX);
        assert!(matches!(
            writers.write_packet(&poison_seq_meta, &packet, (next_ts + 1_000) as i64),
            Err(WritePacketError::InvalidMessage(_))
        ));
        assert_eq!(writers.sequence_gaps_detected(), 0);
        // Mixed-timestamp NATS envelope returns Err rather than panicking.
        let mut mixed_payload = serde_json::json!({
            "schema_version": 1,
            "feed_id": "EXT_MODEL.MONUSDC.default",
            "exchange": "EXT_MODEL",
            "instrument": "EXT_MODEL.MONUSDC",
            "channel": "default",
            "publisher_sequence": 1,
            "publisher_session_id": "sess-1",
            "packet_type": "Data",
            "event_ts_ns": next_ts,
            "received_ts_ns": next_ts,
            "updates": [
                {"type": "Scalar", "key": "alpha", "value": 1.0},
                {
                    "type": "MarketDataUpdate",
                    "update": monte_engine::MarketDataUpdate::scalar_update(
                        ScalarUpdate::new(next_ts + 100, "EXT_MODEL.MONUSDC", "beta", Some(2.0))
                    )
                }
            ]
        });
        let mixed_err = crate::live_consume::parse_unscaled_market_data_envelope(
            mixed_payload.to_string().as_bytes(),
        )
        .unwrap_err();
        assert!(format!("{mixed_err:#}").contains("mixes update timestamps"));
        mixed_payload["updates"][1]["update"] =
            serde_json::json!(monte_engine::MarketDataUpdate::scalar_update(
                ScalarUpdate::new(next_ts, "EXT_MODEL.OTHER", "beta", Some(2.0))
            ));
        let error = crate::live_consume::parse_unscaled_market_data_envelope(
            mixed_payload.to_string().as_bytes(),
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("another instrument"));
        writers.close_all((next_ts + 2_000) as i64).unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn startup_recovers_unfinalized_segments_for_quiet_streams() {
    let root = temp_dir("startup-recovery");
    const T0: u64 = 1_795_467_540_000_000_000;
    let meta = EnvelopeMeta {
        feed_id: "EXT_QUIET.MONUSDC.default".to_owned(),
        exchange: "EXT_QUIET".to_owned(),
        instrument: InstrumentId::from("EXT_QUIET.MONUSDC"),
        channel: "default".to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(0),
        publisher_session_id: Some("sess-1".to_owned()),
        event_ts_ns: Some(T0),
        received_ts_ns: Some(T0),
        normalized_ts_ns: Some(T0),
        published_ts_ns: Some(T0),
    };
    let packet = MarketDataPacket::scalar_update(ScalarUpdate::new(
        T0,
        "EXT_QUIET.MONUSDC",
        "alpha",
        Some(42.0),
    ));

    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        // Write a row, flush it to disk, then rename back to an unfinalized
        // `<start_ns>.avro` filename to simulate a crash after flushing a block.
        let day_dir = root.join("external/ext_quiet/monusdc/default/2026/11/23");
        {
            let mut writers = EnvelopeArchiveWriters::new(
                root.join("external"),
                Some(Duration::from_secs(60)),
                AvroCodecChoice::Null,
            );
            writers.write_packet(&meta, &packet, T0 as i64).unwrap();
            writers.close_all((T0 + 1_000) as i64).unwrap();
        }
        let finalized = fs::read_dir(&day_dir)
            .unwrap()
            .flatten()
            .map(|entry| entry.path())
            .find(|path| path.extension().and_then(|ext| ext.to_str()) == Some("avro"))
            .expect("finalized avro file");
        let unfinalized = day_dir.join(format!("{T0}.avro"));
        fs::rename(&finalized, &unfinalized).unwrap();
        assert!(unfinalized.exists());

        // Restarting EnvelopeArchiveWriters recovers the leftover file immediately without new traffic.
        let _restarted = EnvelopeArchiveWriters::new(
            root.join("external"),
            Some(Duration::from_secs(60)),
            AvroCodecChoice::Null,
        );
        assert!(!unfinalized.exists());
        let packets = GenericHistoricalSource
            .load_packets(
                &root,
                &InstrumentId::from("EXT_QUIET.MONUSDC"),
                None,
                T0,
                T0 + 1_000,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].timestamp(), T0);
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn replay_preserves_distinct_update_timestamps_and_filters_without_truncating() {
    let root = temp_dir("distinct-ts-and-window");
    const START: u64 = 1_795_467_540_000_000_000;
    const END: u64 = START + 10_000_000_000;
    let instrument = InstrumentId::from("EXT_SKEW.MONUSDC");
    let make_meta = |seq: u64, recv_ts: u64| EnvelopeMeta {
        feed_id: "EXT_SKEW.MONUSDC.default".to_owned(),
        exchange: "EXT_SKEW".to_owned(),
        instrument: instrument.clone(),
        channel: "default".to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(seq),
        publisher_session_id: Some("sess-1".to_owned()),
        event_ts_ns: Some(recv_ts),
        received_ts_ns: Some(recv_ts),
        normalized_ts_ns: Some(recv_ts),
        published_ts_ns: Some(recv_ts),
    };

    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let mut writers = EnvelopeArchiveWriters::new(
            root.join("external"),
            Some(Duration::from_secs(60)),
            AvroCodecChoice::Null,
        );
        // Row 1: received inside [START, END), but embedded update timestamp >= END (clock skew).
        let skewed_packet = MarketDataPacket::scalar_update(ScalarUpdate::new(
            END + 5_000,
            instrument.as_str(),
            "alpha",
            Some(1.0),
        ));
        writers
            .write_packet(
                &make_meta(0, START + 1_000),
                &skewed_packet,
                (START + 1_000) as i64,
            )
            .unwrap();
        // Row 2: subsequent in-window row with distinct embedded timestamp < received_ts_ns.
        let in_window_ts = START + 2_000;
        let in_window_packet = MarketDataPacket::scalar_update(ScalarUpdate::new(
            in_window_ts,
            instrument.as_str(),
            "alpha",
            Some(2.0),
        ));
        writers
            .write_packet(
                &make_meta(1, START + 3_000),
                &in_window_packet,
                (START + 3_000) as i64,
            )
            .unwrap();
        // A distinct envelope at the same packet time has its own identity.
        let mut second = make_meta(2, START + 3_000);
        second.source_sequence = Some(u64::MAX);
        writers
            .write_packet(&second, &in_window_packet, (START + 3_000) as i64)
            .unwrap();
        // A delayed envelope received in the next segment still belongs to
        // the first segment according to its embedded timestamp.
        let delayed_ts = START + 59_000_000_000;
        let received = START + 61_000_000_000;
        let delayed = MarketDataPacket::scalar_update(ScalarUpdate::new(
            delayed_ts,
            instrument.as_str(),
            "alpha",
            Some(3.0),
        ));
        writers
            .write_packet(&make_meta(3, received), &delayed, received as i64)
            .unwrap();
        writers
            .close_all((received + 2_000_000_000) as i64)
            .unwrap();
        let replay = GenericHistoricalSource
            .load_packets(
                &root,
                &instrument,
                None,
                delayed_ts,
                START + 60_000_000_000,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].timestamp(), delayed_ts);

        let packets = GenericHistoricalSource
            .load_packets(
                &root,
                &instrument,
                None,
                START,
                END,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        // Row 1 is filtered out (not emitted, and does NOT truncate Row 2), and Row 2 preserves its own timestamp.
        assert_eq!(packets.len(), 2);
        for (index, packet) in packets.into_iter().enumerate() {
            let packet = crate::quantity_scaling::scale_packet(packet, 2.0);
            assert_eq!(packet.timestamp(), in_window_ts);
            let trigger = packet.archived_trigger.unwrap();
            assert_eq!(trigger.instrument, instrument);
            assert_eq!(trigger.channel.as_deref(), Some("default"));
            assert_eq!(trigger.publisher_session_id.as_deref(), Some("sess-1"));
            assert_eq!(trigger.publisher_sequence, Some(1 + index as u64));
            assert_eq!(trigger.source_sequence, (index == 1).then_some(u64::MAX));
        }
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn resolve_partition_dir_rejects_ambiguous_multi_channel_without_default() {
    let root = temp_dir("ambiguous-channels");
    let inst_dir = root.join("external/ext_multi/monusdc");
    fs::create_dir_all(inst_dir.join("alpha")).unwrap();
    fs::create_dir_all(inst_dir.join("beta")).unwrap();
    let instrument = InstrumentId::from("EXT_MULTI.MONUSDC");

    let err = resolve_partition_dir(&root, &instrument, None).unwrap_err();
    assert!(format!("{err:#}").contains("multiple channels"));
    assert_eq!(
        resolve_partition_dir(&root, &instrument, Some("beta")).unwrap(),
        inst_dir.join("beta")
    );
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn writer_rejects_sanitized_partition_collision_between_distinct_instruments() {
    let root = temp_dir("partition-collision");
    const T0: u64 = 1_795_467_540_000_000_000;
    let make_meta = |instrument: &str| EnvelopeMeta {
        feed_id: format!("{instrument}.default"),
        exchange: "EXT_MODEL".to_owned(),
        instrument: InstrumentId::from(instrument),
        channel: "default".to_owned(),
        market_type: None,
        source_sequence: None,
        publisher_sequence: Some(0),
        publisher_session_id: Some("sess-1".to_owned()),
        event_ts_ns: Some(T0),
        received_ts_ns: Some(T0),
        normalized_ts_ns: Some(T0),
        published_ts_ns: Some(T0),
    };
    let pkt1 = MarketDataPacket::scalar_update(ScalarUpdate::new(
        T0,
        "EXT_MODEL.BTC/USDT",
        "alpha",
        Some(1.0),
    ));
    let pkt2 = MarketDataPacket::scalar_update(ScalarUpdate::new(
        T0 + 1_000,
        "EXT_MODEL.BTC_USDT",
        "alpha",
        Some(2.0),
    ));

    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let mut writers = EnvelopeArchiveWriters::new(
            root.join("external"),
            Some(Duration::from_secs(60)),
            AvroCodecChoice::Null,
        );
        writers
            .write_packet(&make_meta("EXT_MODEL.BTC/USDT"), &pkt1, T0 as i64)
            .expect("first instrument writes cleanly");
        let err = writers
            .write_packet(&make_meta("EXT_MODEL.BTC_USDT"), &pkt2, (T0 + 1_000) as i64)
            .expect_err("colliding canonical instrument must be rejected");
        assert!(
            matches!(err, WritePacketError::InvalidMessage(_)),
            "expected InvalidMessage, got {err:?}"
        );
        writers.close_all((T0 + 2_000) as i64).unwrap();
    });
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn bitget_gap_before_a_trade_unseeds_external_replay_until_the_image() {
    use serde_json::json;

    let root = temp_dir("bitget-gap");
    let id = InstrumentId::from("BITGET.ETHUSDTP");
    let start = 1_795_467_590_000_000_000_u64;
    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let mut parser = crate::live_consume::MarketDataParser::default();
        let mut writers = EnvelopeArchiveWriters::new(
            root.join("external"),
            Some(Duration::from_secs(60)),
            AvroCodecChoice::Null,
        );
        let snapshot = json!({"type":"BookSnapshot","bids":[{"price":99,"quantity":1}],"asks":[]});
        let trade = json!({"type":"Trade","side":"buy","price":100,"quantity":1});
        for (seq, mode, update) in [
            (0, "start", snapshot.clone()),
            (2, "", trade.clone()),
            (3, "", trade),
            (4, "image_only", snapshot.clone()),
            (6, "image_only", snapshot),
        ] {
            let ts = start + seq;
            let rows = if mode.is_empty() {
                json!([])
            } else {
                json!([{"book_mode":mode,"source_channel":"books50","source_sequence":10,
                    "update_index":0,"update_count":1}])
            };
            let msg = json!({
                "exchange":"BITGET","instrument":"ETHUSDTP","channel":"default",
                "publisher_sequence":seq,"publisher_session_id":"s1",
                "received_ts_ns":ts,"event_ts_ns":ts,
                "source":{"book_rows":rows},"updates":[update]
            });
            let parsed = parser
                .parse_unscaled(msg.to_string().as_bytes())
                .unwrap()
                .unwrap();
            writers
                .write_packet(&parsed.meta, &parsed.packet.unwrap(), ts as i64)
                .unwrap();
        }
        writers.close_all((start + 1000) as i64).unwrap();
        let packets = GenericHistoricalSource
            .load_packets(
                &root,
                &id,
                None,
                start,
                start + 1000,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap();
        assert_eq!(packets.len(), 5);
        let gap = packets[1].updates();
        assert_eq!(gap.len(), 2);
        let reset = gap[0].as_book_snapshot().unwrap();
        assert!(reset.bids.is_empty() && reset.asks.is_empty());
        assert!(gap[1].as_trade_update().is_some());
        assert_eq!(packets[2].updates().len(), 1);
        assert!(packets[2].updates()[0].as_trade_update().is_some());
        // A gap carrying its own full image needs no intermediate reset.
        for packet in &packets[3..] {
            assert_eq!(packet.updates().len(), 1);
            assert_eq!(
                packet.updates()[0].as_book_snapshot().unwrap().bids.len(),
                1
            );
        }
    });
    fs::remove_dir_all(root).unwrap();
}
