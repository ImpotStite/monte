use super::*;
use crate::onchain::MarketKey;
use crate::sui_onchain::run::{backfill, follow};
use crate::sui_onchain::test_chain::{
    FIRST, FakeChain, Frame, SECOND, TOY_EVENTS, ToyVenue, W0_S, WINDOW_CHECKPOINTS, checkpoint,
    digest, header, market_files, market_paths, temp_root, timestamp_ns, venue,
};
use apache_avro::Codec;
use monte_engine::MarketDataUpdate;
use std::fs;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

const WINDOW_NS: i64 = 900 * SECOND;
const MINUTE_NS: i64 = 60 * SECOND;
/// The last checkpoint of the chain's third window.
const LAST: u64 = FIRST + 3 * WINDOW_CHECKPOINTS - 1;
const STALL: Duration = Duration::from_secs(30);

fn settings(root: &Path, follow: bool) -> EngineSettings<'_> {
    EngineSettings {
        root,
        segment_ns: WINDOW_NS,
        snapshot_ns: MINUTE_NS,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow,
        write_in_background: false,
    }
}

fn window_start(window: i64) -> i64 {
    (W0_S + window * 900) * SECOND
}

fn window_name(window: i64) -> String {
    let start = window_start(window);
    format!("{start}_{}.avro", start + WINDOW_NS)
}

fn names(files: &[(String, Vec<AvroValue>)]) -> Vec<String> {
    files.iter().map(|(name, _)| name.clone()).collect()
}

/// The last checkpoint stamped before `timestamp_ns`.
fn last_before(before_ns: i64) -> u64 {
    (FIRST - 1..)
        .take_while(|sequence| timestamp_ns(*sequence) < before_ns)
        .last()
        .expect("the chain starts before the first window")
}

fn null_received() -> AvroValue {
    AvroValue::Union(0, Box::new(AvroValue::Null))
}

/// The rows the toy venue's market number `market` of `markets` has from
/// [`FIRST`] through `through`, worked out from the chain alone: one row per
/// thing an event lists, numbered in order.
fn expected_rows(market: u64, markets: u64, through: u64) -> Vec<AvroValue> {
    let mut rows = Vec::new();
    for sequence in FIRST..=through {
        for event in checkpoint(sequence, markets).events {
            if !event.event_type.starts_with(TOY_EVENTS) || u64::from(event.contents[0]) != market {
                continue;
            }
            for position in 0..i64::from(event.contents[1]) {
                rows.push(AvroValue::Record(vec![
                    (
                        "timestampNs".into(),
                        AvroValue::Long(timestamp_ns(sequence)),
                    ),
                    ("fill".into(), AvroValue::Long(rows.len() as i64 + 1)),
                    ("checkpoint".into(), AvroValue::Long(sequence as i64)),
                    (
                        "eventIndex".into(),
                        AvroValue::Long(event.event_index as i64),
                    ),
                    ("eventSubIndex".into(), AvroValue::Long(position)),
                    ("receivedTimestampNs".into(), null_received()),
                ]));
            }
        }
    }
    rows
}

fn long(row: &AvroValue, field: &str) -> i64 {
    let AvroValue::Record(fields) = row else {
        panic!("not a record: {row:?}");
    };
    match fields.iter().find(|(name, _)| name == field) {
        Some((_, AvroValue::Long(value))) => *value,
        other => panic!("{field} is not a long: {other:?}"),
    }
}

fn received(row: &AvroValue) -> Option<i64> {
    let AvroValue::Record(fields) = row else {
        panic!("not a record: {row:?}");
    };
    match fields
        .iter()
        .find(|(name, _)| name == "receivedTimestampNs")
    {
        Some((_, AvroValue::Union(_, value))) => match **value {
            AvroValue::Long(value) => Some(value),
            _ => None,
        },
        other => panic!("receivedTimestampNs is not a union: {other:?}"),
    }
}

/// `rows` with every receive time cleared, to compare a run that received
/// some of them live with one that received none.
fn unreceived(rows: Vec<AvroValue>) -> Vec<AvroValue> {
    rows.into_iter()
        .map(|row| {
            let AvroValue::Record(mut fields) = row else {
                panic!("not a record");
            };
            for (name, value) in &mut fields {
                if name == "receivedTimestampNs" {
                    *value = null_received();
                }
            }
            AvroValue::Record(fields)
        })
        .collect()
}

/// One published packet.
#[derive(Debug)]
struct Packet {
    /// The checkpoint whose updates these are; `None` for a book snapshot.
    checkpoint: Option<u64>,
    symbol: String,
    timestamp_ns: i64,
    received_ns: i64,
    updates: usize,
}

#[derive(Default)]
struct RecordingSink {
    packets: Vec<Packet>,
}

impl RecordingSink {
    fn record(
        &mut self,
        checkpoint: Option<u64>,
        market: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: &[MarketDataUpdate],
    ) {
        self.packets.push(Packet {
            checkpoint,
            symbol: market.symbol.clone(),
            timestamp_ns,
            received_ns,
            updates: updates.len(),
        });
    }
}

impl LiveSink for RecordingSink {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        self.record(None, market, timestamp_ns, received_ns, &updates);
    }

    fn publish_block(
        &mut self,
        block: u64,
        _: &str,
        _: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        self.record(Some(block), market, timestamp_ns, received_ns, &updates);
    }
}

/// A bounded run of `venue` over `start..=end` of a chain with `markets`
/// markets.
async fn bounded(root: &Path, venue: ToyVenue, markets: u64, start: u64, end: u64) {
    let source = FakeChain::new(markets);
    backfill(
        venue,
        &source,
        &settings(root, false),
        start,
        end,
        std::future::pending(),
    )
    .await
    .unwrap();
}

async fn open(root: &Path, source: &FakeChain, follow: bool) -> Engine<ToyVenue> {
    Engine::open(venue(&["m"]), source, &settings(root, follow), FIRST)
        .await
        .unwrap()
}

fn assert_same_archive(root: &Path, expected_root: &Path, markets: &[&str], context: &str) {
    for dataset in ["incremental", "snapshot"] {
        for market in markets {
            assert_eq!(
                market_files(root, dataset, market),
                market_files(expected_root, dataset, market),
                "{market} {dataset} {context}"
            );
        }
    }
}

#[test]
fn the_fake_chain_fills_utc_aligned_windows() {
    assert_eq!(window_start(0) % WINDOW_NS, 0);
    assert_eq!(timestamp_ns(FIRST), window_start(0));
    assert!(timestamp_ns(FIRST - 1) < window_start(0));
    assert_eq!(timestamp_ns(FIRST + WINDOW_CHECKPOINTS), window_start(1));
    assert!(timestamp_ns(FIRST + WINDOW_CHECKPOINTS - 1) < window_start(1));
    // Consecutive checkpoints share a millisecond, as on the chain.
    assert_eq!(timestamp_ns(FIRST), timestamp_ns(FIRST + 1));
    assert_eq!(timestamp_ns(LAST + 1), window_start(3));
}

#[tokio::test]
async fn bounded_runs_write_one_file_per_window_with_a_snapshot_each_minute() {
    let root = temp_root("bounded");
    bounded(&root, venue(&["m"]), 1, FIRST, LAST).await;

    let incremental = market_files(&root, "incremental", "m");
    assert_eq!(
        names(&incremental),
        (0..3).map(window_name).collect::<Vec<_>>()
    );
    let rows: Vec<_> = incremental
        .iter()
        .flat_map(|(_, rows)| rows.clone())
        .collect();
    assert_eq!(
        rows,
        expected_rows(0, 1, LAST),
        "every row exactly once, in chain order, keyed, and not received live"
    );
    for (window, (name, rows)) in incremental.iter().enumerate() {
        let start = window_start(window as i64);
        assert!(!rows.is_empty(), "{name}");
        for row in rows {
            let stamp = long(row, "timestampNs");
            assert!(
                (start..start + WINDOW_NS).contains(&stamp),
                "{name} holds a row stamped {stamp}"
            );
        }
    }
    // A checkpoint stamped exactly on a boundary opens the next window.
    let boundary = FIRST + WINDOW_CHECKPOINTS;
    let first_of_second = &incremental[1].1[0];
    assert_eq!(long(first_of_second, "checkpoint") as u64, boundary);
    assert_eq!(long(first_of_second, "timestampNs"), window_start(1));

    let snapshots = market_files(&root, "snapshot", "m");
    assert_eq!(
        names(&snapshots),
        (0..3).map(window_name).collect::<Vec<_>>()
    );
    for (window, (_, rows)) in snapshots.iter().enumerate() {
        let start = window_start(window as i64);
        let stamps: Vec<_> = rows.iter().map(|row| long(row, "timestampNs")).collect();
        let minutes: Vec<_> = (0..15).map(|minute| start + minute * MINUTE_NS).collect();
        assert_eq!(
            stamps, minutes,
            "one snapshot per minute, stamped on the minute"
        );
        for row in rows {
            // The book as it stood after the last checkpoint before the
            // minute, named by its real sequence number and digest.
            let at = last_before(long(row, "timestampNs"));
            assert_eq!(long(row, "snapshotCheckpoint") as u64, at);
            let AvroValue::Record(fields) = row else {
                panic!("not a record");
            };
            assert_eq!(fields[2].1, AvroValue::String(digest(at)));
            let fills = match at < FIRST {
                true => 0,
                false => expected_rows(0, 1, at).len() as i64,
            };
            assert_eq!(long(row, "fills"), fills);
        }
    }
    let _ = fs::remove_dir_all(&root);
}

/// Only a run's first window may be partial, and its segment says so in its
/// name. A run whose first checkpoint is the first of a window covers that
/// window from its start, even though no checkpoint is stamped exactly on
/// it; a run that begins partway through names its first segment from its
/// first checkpoint.
#[tokio::test]
async fn a_runs_first_segment_starts_where_its_coverage_does() {
    let source = FakeChain::new(1);
    // This chain stamps its checkpoints 100 ms later, so the window's first
    // one is not on the boundary.
    let late = |sequence: u64| {
        let mut checkpoint = checkpoint(sequence, 1);
        checkpoint.timestamp_ms += 100;
        checkpoint
    };
    let root = temp_root("first_segment_whole");
    let settings = settings(&root, false);
    let mut sink = RecordingSink::default();
    let mut engine = open(&root, &source, false).await;
    for sequence in FIRST..=FIRST + WINDOW_CHECKPOINTS {
        engine
            .ingest(&settings, &mut sink, late(sequence))
            .await
            .unwrap();
    }
    for dataset in ["incremental", "snapshot"] {
        assert_eq!(
            names(&market_files(&root, dataset, "m")),
            [window_name(0)],
            "{dataset}"
        );
    }
    let snapshots = &market_files(&root, "snapshot", "m")[0].1;
    assert_eq!(long(&snapshots[0], "timestampNs"), window_start(0));
    assert_eq!(long(&snapshots[0], "snapshotCheckpoint") as u64, FIRST - 1);
    let _ = fs::remove_dir_all(&root);

    let root = temp_root("first_segment_partial");
    let start = FIRST + 1_000;
    assert!(timestamp_ns(start - 1) > window_start(0));
    bounded(
        &root,
        venue(&["m"]),
        1,
        start,
        FIRST + WINDOW_CHECKPOINTS - 1,
    )
    .await;
    let partial = format!("{}_{}.avro", timestamp_ns(start), window_start(1));
    for dataset in ["incremental", "snapshot"] {
        assert_eq!(
            names(&market_files(&root, dataset, "m")),
            std::slice::from_ref(&partial),
            "{dataset}"
        );
    }
    let snapshots = &market_files(&root, "snapshot", "m")[0].1;
    assert_eq!(long(&snapshots[0], "timestampNs"), timestamp_ns(start));
    assert_eq!(long(&snapshots[0], "snapshotCheckpoint") as u64, start - 1);
    let _ = fs::remove_dir_all(&root);
}

/// Every segment's header says what it holds, and which checkpoint its
/// window ended after: the real digest, not a stand-in.
#[tokio::test]
async fn every_segment_header_names_its_market_and_last_checkpoint() {
    let root = temp_root("header");
    bounded(
        &root,
        venue(&["m"]),
        1,
        FIRST,
        FIRST + WINDOW_CHECKPOINTS - 1,
    )
    .await;
    let closed_after = last_before(window_start(1));
    for dataset in ["incremental", "snapshot"] {
        let paths = market_paths(&root, dataset, "m");
        assert_eq!(paths.len(), 1);
        let header = header(&paths[0]);
        let expected = [
            ("exchange", "TOY".to_owned()),
            ("instrument", "TOY.M".to_owned()),
            ("market", "m".to_owned()),
            ("market_definition", r#"{"market":"m"}"#.to_owned()),
            ("last_checkpoint", closed_after.to_string()),
            ("last_checkpoint_digest", digest(closed_after)),
            ("window_start_ns", window_start(0).to_string()),
            ("window_end_ns", window_start(1).to_string()),
        ];
        for (key, value) in expected {
            assert_eq!(header.get(key), Some(&value), "{dataset} {key}");
        }
    }
    let _ = fs::remove_dir_all(&root);
}

/// Follow mode read in small steps, killed and restarted four times: before
/// anything is archived, just after a window is published, and partway
/// through two later windows. Each restart re-records the window it was in
/// into that window's single segment, and the archive ends up exactly what
/// one uninterrupted run writes.
#[tokio::test]
async fn restarts_resume_into_the_same_segment_without_duplicating_rows() {
    let expected_root = temp_root("restarts_expected");
    bounded(&expected_root, venue(&["m"]), 1, FIRST, LAST).await;

    let root = temp_root("restarts");
    let source = FakeChain::new(1);
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = open(&root, &source, true).await;
    let mut crashes = vec![
        FIRST + 1_000,
        FIRST + WINDOW_CHECKPOINTS + 3,
        FIRST + WINDOW_CHECKPOINTS + 1_800,
        FIRST + 2 * WINDOW_CHECKPOINTS + 2_905,
    ];
    crashes.reverse();
    let mut resumed_at = Vec::new();
    while engine.next_sequence() <= LAST + 7 {
        let end = engine.next_sequence() + 6;
        engine
            .record_to(&source, &settings, &mut sink, end)
            .await
            .unwrap();
        if crashes.last().is_some_and(|crash| end >= *crash) {
            crashes.pop();
            // The buffered window is lost and re-read from the snapshot
            // before it.
            engine = open(&root, &source, true).await;
            resumed_at.push(engine.next_sequence());
        }
    }
    assert!(crashes.is_empty());
    // Nothing archived yet: from the start. Afterwards: from the newest
    // archived snapshot, the last minute of the window before.
    let resumes: Vec<_> = [0, 1, 1, 2]
        .into_iter()
        .map(|window| match window {
            0 => FIRST,
            window => last_before(window_start(window) - MINUTE_NS) + 1,
        })
        .collect();
    assert_eq!(resumed_at, resumes);

    assert_eq!(
        names(&market_files(&root, "incremental", "m")),
        (0..3).map(window_name).collect::<Vec<_>>(),
        "one segment per window, whatever the restarts"
    );
    assert_same_archive(&root, &expected_root, &["m"], "after four restarts");
    assert!(sink.packets.is_empty(), "a catch-up publishes nothing");
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

/// One event that lists three fills is three rows under one event index.
/// A restart straight after its checkpoint, partway through a window, must
/// leave all three in the window's segment once each, in order.
#[tokio::test]
async fn three_rows_from_one_event_survive_a_restart_mid_window() {
    let sweep = FIRST + WINDOW_CHECKPOINTS + 1_800;
    assert!(sweep.is_multiple_of(50), "a checkpoint with a sweep");
    let through = FIRST + 2 * WINDOW_CHECKPOINTS + 7;

    let root = temp_root("sub_index");
    let source = FakeChain::new(1);
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = open(&root, &source, true).await;
    engine
        .record_to(&source, &settings, &mut sink, sweep)
        .await
        .unwrap();
    assert_eq!(engine.last().sequence, sweep);
    // Killed with the sweep's rows buffered and not on disk.
    let mut engine = open(&root, &source, true).await;
    assert!(engine.next_sequence() < sweep);
    engine
        .record_to(&source, &settings, &mut sink, through)
        .await
        .unwrap();

    let files = market_files(&root, "incremental", "m");
    assert_eq!(
        names(&files),
        (0..2).map(window_name).collect::<Vec<_>>(),
        "the interrupted window is one segment"
    );
    let rows = &files[1].1;
    let keys: Vec<_> = rows.iter().map(|row| RowKey::of(row).unwrap()).collect();
    assert!(
        keys.windows(2).all(|pair| pair[0] < pair[1]),
        "rows in (checkpoint, event, position) order, no key twice"
    );
    // The checkpoint's events: an unrelated one at 0, a trade at 1, and the
    // sweep at 2 with its three fills.
    let at_sweep: Vec<_> = rows
        .iter()
        .zip(&keys)
        .filter(|(_, key)| key.checkpoint == sweep)
        .collect();
    let positions: Vec<_> = at_sweep
        .iter()
        .map(|(_, key)| (key.event_index, key.sub_index))
        .collect();
    assert_eq!(positions, [(1, 0), (2, 0), (2, 1), (2, 2)]);
    // Each fill applied once: the counts they brought the book to run on
    // from one another.
    let fills: Vec<_> = at_sweep.iter().map(|(row, _)| long(row, "fill")).collect();
    let first = fills[0];
    assert_eq!(fills, [first, first + 1, first + 2, first + 3]);

    let all: Vec<_> = files.iter().flat_map(|(_, rows)| rows.clone()).collect();
    let closed = last_before(window_start(2));
    assert_eq!(all, expected_rows(0, 1, closed));
    let sweeps = all
        .iter()
        .filter(|row| long(row, "eventSubIndex") == 2)
        .count() as u64;
    assert_eq!(
        sweeps,
        (FIRST..=closed)
            .filter(|sequence| sequence.is_multiple_of(50))
            .count() as u64,
        "the third fill of every sweep, once"
    );
    let _ = fs::remove_dir_all(&root);
}

/// A venue that gives two rows of one event the same position would write
/// rows nothing can tell from duplicates. The engine stops instead.
#[tokio::test]
async fn rows_that_share_a_key_stop_recording() {
    let root = temp_root("shared_key");
    let source = FakeChain::new(1);
    let settings = settings(&root, false);
    let mut forgetful = venue(&["m"]);
    forgetful.forget_positions = true;
    let mut engine = Engine::open(forgetful, &source, &settings, FIRST)
        .await
        .unwrap();
    let sweep = FIRST;
    assert!(sweep.is_multiple_of(50), "a checkpoint with a sweep");
    let mut sink = RecordingSink::default();
    let error = engine
        .record_to(&source, &settings, &mut sink, sweep)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!("checkpoint {sweep}")) && error.contains("position 0"),
        "{error}"
    );
    assert_eq!(engine.last().sequence, sweep - 1, "nothing of it applied");
    let _ = fs::remove_dir_all(&root);
}

/// The venue is handed every checkpoint in sequence, with only its own
/// events, each still numbered by its place in the whole checkpoint.
#[tokio::test]
async fn the_venue_sees_every_checkpoint_and_only_its_own_events() {
    let root = temp_root("filter");
    let source = FakeChain::new(1);
    let settings = settings(&root, false);
    let toy = venue(&["m"]);
    let applied = toy.applied.clone();
    let mut engine = Engine::open(toy, &source, &settings, FIRST).await.unwrap();
    engine
        .record_to(
            &source,
            &settings,
            &mut RecordingSink::default(),
            FIRST + 99,
        )
        .await
        .unwrap();
    let expected: Vec<_> = (FIRST..FIRST + 100)
        .map(|sequence| {
            let own = checkpoint(sequence, 1)
                .events
                .iter()
                .filter(|event| event.event_type.starts_with(TOY_EVENTS))
                .count();
            (sequence, own)
        })
        .collect();
    assert_eq!(*applied.borrow(), expected);
    assert_eq!(
        expected[0],
        (FIRST, 2),
        "a trade and a sweep, not the third"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_checkpoint_out_of_sequence_or_back_in_time_is_refused() {
    let root = temp_root("sequence");
    let source = FakeChain::new(1);
    let settings = settings(&root, false);
    let mut sink = RecordingSink::default();
    let mut engine = open(&root, &source, false).await;
    let error = engine
        .ingest(&settings, &mut sink, checkpoint(FIRST + 1, 1))
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(
        error,
        format!("TOY: expected checkpoint {FIRST}, got {}", FIRST + 1)
    );
    engine
        .ingest(&settings, &mut sink, checkpoint(FIRST, 1))
        .await
        .unwrap();
    let mut early = checkpoint(FIRST + 1, 1);
    early.timestamp_ms -= 1;
    let error = engine
        .ingest(&settings, &mut sink, early)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!("before checkpoint {FIRST}")),
        "{error}"
    );
    let _ = fs::remove_dir_all(&root);
}

/// A bounded run that stops partway through a window leaves it unwritten,
/// and the run that follows records it whole.
#[tokio::test]
async fn a_window_a_bounded_run_stops_in_is_left_for_the_next_run_to_record_whole() {
    let expected_root = temp_root("handoff_expected");
    bounded(&expected_root, venue(&["m"]), 1, FIRST, LAST).await;

    let root = temp_root("handoff");
    let split = FIRST + 2 * WINDOW_CHECKPOINTS + 500;
    bounded(&root, venue(&["m"]), 1, FIRST, split).await;
    for dataset in ["incremental", "snapshot"] {
        assert_eq!(
            names(&market_files(&root, dataset, "m")),
            (0..2).map(window_name).collect::<Vec<_>>(),
            "{dataset}"
        );
    }
    bounded(&root, venue(&["m"]), 1, split + 1, LAST).await;
    assert_same_archive(&root, &expected_root, &["m"], "after two bounded runs");
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn an_archive_ending_mid_window_is_refused() {
    let root = temp_root("frontier_mid_window");
    bounded(
        &root,
        venue(&["m"]),
        1,
        FIRST,
        FIRST + 2 * WINDOW_CHECKPOINTS - 1,
    )
    .await;
    // Window 1 cut off five minutes early in both datasets.
    let cut = window_start(2) - 5 * MINUTE_NS;
    let partial = format!("{}_{cut}.avro", window_start(1));
    for dataset in ["incremental", "snapshot"] {
        let paths = market_paths(&root, dataset, "m");
        let full = paths
            .iter()
            .find(|path| path.file_name().unwrap() == window_name(1).as_str())
            .unwrap();
        fs::rename(full, full.with_file_name(&partial)).unwrap();
    }
    let source = FakeChain::new(1);
    for follow in [true, false] {
        let start = FIRST + 2 * WINDOW_CHECKPOINTS;
        let opened = Engine::open(venue(&["m"]), &source, &settings(&root, follow), start).await;
        let Err(error) = opened else {
            panic!("an archive ending mid-window must be refused (follow: {follow})");
        };
        let error = error.to_string();
        assert!(error.contains(&format!("*_{cut}.avro")), "{error}");
    }
    let _ = fs::remove_dir_all(&root);
}

/// Market `b` lost window 2, as a run that stopped partway through
/// publishing it leaves things. The restart resumes after `b`'s newest
/// snapshot, in window 1, and must write `b`'s window 2 while holding `a`,
/// whose book already holds window 2, back until it passes `a`'s own snapshot
/// checkpoint: every file, and window 3 recorded after the restart, must
/// match an uninterrupted run, which an `a` that saw window 2 twice would
/// not.
#[tokio::test]
async fn a_restart_writes_a_window_that_some_markets_never_published() {
    let after = LAST + WINDOW_CHECKPOINTS;
    let expected_root = temp_root("partial_publish_expected");
    bounded(&expected_root, venue(&["a", "b"]), 2, FIRST, after).await;

    // Market `b` lost window 2 in both datasets, or only in its snapshots
    // (its incremental file published, then the run died).
    for lost in [&["incremental", "snapshot"][..], &["snapshot"][..]] {
        let root = temp_root("partial_publish");
        bounded(&root, venue(&["a", "b"]), 2, FIRST, LAST).await;
        for dataset in lost {
            let paths = market_paths(&root, dataset, "b");
            let window = paths
                .iter()
                .find(|path| path.file_name().unwrap() == window_name(2).as_str())
                .unwrap();
            fs::remove_file(window).unwrap();
        }
        let restarted = venue(&["a", "b"]);
        let verified = restarted.verified.clone();
        let source = FakeChain::new(2);
        let settings = settings(&root, true);
        let mut engine = Engine::open(restarted, &source, &settings, FIRST)
            .await
            .unwrap();
        assert_eq!(
            engine.next_sequence(),
            last_before(window_start(2) - MINUTE_NS) + 1,
            "resumed after `b`'s newest snapshot"
        );
        engine
            .record_to(&source, &settings, &mut RecordingSink::default(), after + 7)
            .await
            .unwrap();
        assert_same_archive(
            &root,
            &expected_root,
            &["a", "b"],
            &format!("after losing {lost:?}"),
        );
        // Window 1 closes while `a` is still held, its book ahead of the
        // checkpoint, so it is not checked; windows 2 and 3 close after.
        assert_eq!(
            *verified.borrow(),
            [LAST, after],
            "verified checkpoints after losing {lost:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }
    let _ = fs::remove_dir_all(&expected_root);
}

/// Every finalized segment is announced to the spool, once.
#[tokio::test]
async fn every_published_segment_is_announced_to_the_spool() {
    let root = temp_root("spool");
    let spool = root.join("spool");
    let source = FakeChain::new(1);
    let settings = EngineSettings {
        spool: Some(&spool),
        ..settings(&root, false)
    };
    backfill(
        venue(&["m"]),
        &source,
        &settings,
        FIRST,
        FIRST + 2 * WINDOW_CHECKPOINTS - 1,
        std::future::pending(),
    )
    .await
    .unwrap();
    let mut announced: Vec<String> = fs::read_dir(&spool)
        .unwrap()
        .map(|entry| {
            let event: serde_json::Value =
                serde_json::from_slice(&fs::read(entry.unwrap().path()).unwrap()).unwrap();
            event["local_path"].as_str().unwrap().to_owned()
        })
        .collect();
    announced.sort();
    let mut written: Vec<String> = ["incremental", "snapshot"]
        .iter()
        .flat_map(|dataset| market_paths(&root, dataset, "m"))
        .map(|path| path.to_string_lossy().into_owned())
        .collect();
    written.sort();
    assert_eq!(written.len(), 4, "two windows of two datasets");
    assert_eq!(announced, written);
    let _ = fs::remove_dir_all(&root);
}

/// Follow mode end to end: subscribe, catch up silently underneath the
/// subscription, go live with a book snapshot once the follower reaches it,
/// then record what the subscription delivers, fetching what it skips. When
/// the subscription ends the run fails, with every closed window on disk.
#[tokio::test]
async fn follow_repairs_gaps_publishes_live_and_fails_when_the_subscription_ends() {
    let expected_root = temp_root("follow_expected");
    bounded(&expected_root, venue(&["m"]), 1, FIRST, LAST).await;

    let root = temp_root("follow");
    let opened_at = FIRST + 1_003;
    let end = FIRST + 2 * WINDOW_CHECKPOINTS + 9;
    let skip_from = FIRST + WINDOW_CHECKPOINTS + 21;
    let skip_to = FIRST + WINDOW_CHECKPOINTS + 399;
    let source = FakeChain::new(1).with_frames(vec![
        // The subscription opens at the chain's tip, so the checkpoints from
        // where recording resumes through `opened_at` are fetched by number.
        // Two more frames arrive while they are.
        Frame::Range(opened_at + 1..=opened_at + 3),
        Frame::After(opened_at),
        // It skips three, and nothing more arrives while they are fetched;
        Frame::Range(opened_at + 7..=opened_at + 7),
        Frame::After(opened_at + 6),
        // resends one, and the follower is caught up at the next;
        Frame::Range(opened_at + 7..=skip_from - 1),
        // skips a stretch that crosses a minute boundary,
        Frame::Range(skip_to + 1..=skip_to + 1),
        Frame::After(skip_to),
        // and ends.
        Frame::Range(skip_to + 2..=end),
    ]);
    // The last checkpoint recorded before going live: the first read from
    // the subscription as it arrived is the one after.
    let caught_up = opened_at + 7;
    let settings = EngineSettings {
        write_in_background: true,
        ..settings(&root, true)
    };
    let mut sink = RecordingSink::default();
    let toy = venue(&["m"]);
    let applied = toy.applied.clone();
    let failed = follow(
        toy,
        &source,
        &settings,
        FIRST,
        &mut sink,
        STALL,
        std::future::pending(),
    )
    .await;
    let error = failed.unwrap_err().to_string();
    assert_eq!(
        error,
        format!(
            "the checkpoint subscription ended before checkpoint {}",
            end + 1
        )
    );

    // Every checkpoint applied once, in sequence, whichever way it arrived.
    let sequences: Vec<_> = applied
        .borrow()
        .iter()
        .map(|(sequence, _)| *sequence)
        .collect();
    assert_eq!(sequences, (FIRST..=end).collect::<Vec<_>>());
    // Fetched by number: the checkpoint the book is valid as of, the
    // catch-up up to the subscription's first frame, then exactly what the
    // subscription skipped.
    let fetched = source.fetched.borrow().clone();
    let expected: Vec<_> = (FIRST - 1..=opened_at)
        .chain(opened_at + 4..=opened_at + 6)
        .chain(skip_from..=skip_to)
        .collect();
    assert_eq!(fetched, expected);

    // The two windows that closed are on disk, written by the background
    // writer before the run returned; the open one is not.
    for dataset in ["incremental", "snapshot"] {
        let files = market_files(&root, dataset, "m");
        assert_eq!(
            names(&files),
            (0..2).map(window_name).collect::<Vec<_>>(),
            "{dataset}"
        );
    }
    let expected: Vec<_> = market_files(&expected_root, "incremental", "m")
        .into_iter()
        .take(2)
        .collect();
    let recorded = market_files(&root, "incremental", "m");
    for ((_, rows), (_, expected)) in recorded.iter().zip(&expected) {
        assert_eq!(&unreceived(rows.clone()), expected);
    }
    let snapshots = market_files(&root, "snapshot", "m");
    let expected: Vec<_> = market_files(&expected_root, "snapshot", "m")
        .into_iter()
        .take(2)
        .collect();
    for ((_, rows), (_, expected)) in snapshots.iter().zip(&expected) {
        assert_eq!(&unreceived(rows.clone()), expected);
    }

    // Receive time: null for the catch-up, the packet's for a live row.
    let rows: Vec<_> = recorded.iter().flat_map(|(_, rows)| rows).collect();
    for row in &rows {
        let sequence = long(row, "checkpoint") as u64;
        assert_eq!(
            received(row).is_some(),
            sequence > caught_up,
            "checkpoint {sequence}"
        );
    }

    // A snapshot: null for the catch-up, and otherwise not before the live
    // rows it holds, nor after those it does not.
    let mut live_snapshots = 0;
    for snapshot in snapshots.iter().flat_map(|(_, rows)| rows) {
        let through = long(snapshot, "snapshotCheckpoint") as u64;
        assert_eq!(
            received(snapshot).is_some(),
            long(snapshot, "timestampNs") > timestamp_ns(caught_up),
            "snapshot of checkpoint {through}"
        );
        let Some(at) = received(snapshot) else {
            continue;
        };
        live_snapshots += 1;
        for row in &rows {
            if let Some(row_received) = received(row) {
                let held = long(row, "checkpoint") as u64 <= through;
                assert_eq!(row_received <= at, held, "snapshot of checkpoint {through}");
            }
        }
    }
    assert!(live_snapshots > 0);

    // Live: a snapshot once caught up, then one packet per checkpoint that
    // changed the market, and a snapshot each minute.
    let first = &sink.packets[0];
    assert_eq!(
        (first.checkpoint, first.timestamp_ns),
        (None, timestamp_ns(caught_up)),
        "live starts with the book as of the catch-up"
    );
    let live: Vec<_> = sink
        .packets
        .iter()
        .filter_map(|packet| packet.checkpoint)
        .collect();
    let changed: Vec<_> = (caught_up + 1..=end)
        .filter(|sequence| sequence.is_multiple_of(5))
        .collect();
    assert_eq!(live, changed, "no checkpoint twice, none from the catch-up");
    for packet in &sink.packets {
        assert_eq!(packet.symbol, "M");
        match packet.checkpoint {
            Some(sequence) => {
                assert_eq!(packet.timestamp_ns, timestamp_ns(sequence));
                let updates = match sequence.is_multiple_of(50) {
                    true => 4,
                    false => 1,
                };
                assert_eq!(packet.updates, updates, "checkpoint {sequence}");
            }
            None => assert_eq!(packet.updates, 1),
        }
    }
    let minutes: Vec<_> = sink
        .packets
        .iter()
        .skip(1)
        .filter(|packet| packet.checkpoint.is_none())
        .map(|packet| packet.timestamp_ns)
        .collect();
    let first_minute = timestamp_ns(caught_up).div_euclid(MINUTE_NS) * MINUTE_NS + MINUTE_NS;
    let expected_minutes: Vec<_> = (0..)
        .map(|minute| first_minute + minute * MINUTE_NS)
        .take_while(|minute| *minute <= timestamp_ns(end))
        .collect();
    assert_eq!(minutes, expected_minutes);
    assert!(
        sink.packets
            .windows(2)
            .all(|pair| pair[0].received_ns < pair[1].received_ns),
        "every packet is received later than the last"
    );
    // A live row carries the receive time its packet was published with.
    for packet in &sink.packets {
        let Some(sequence) = packet.checkpoint else {
            continue;
        };
        for row in rows
            .iter()
            .filter(|row| long(row, "checkpoint") as u64 == sequence)
        {
            assert_eq!(received(row), Some(packet.received_ns));
        }
    }
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

/// SIGINT or SIGTERM: the run ends cleanly with every closed window on disk
/// and announced. The open window is in memory only, and the next run
/// records it whole.
#[tokio::test]
async fn a_stop_signal_ends_follow_cleanly_with_every_closed_window_on_disk() {
    let expected_root = temp_root("stop_expected");
    bounded(&expected_root, venue(&["m"]), 1, FIRST, LAST).await;

    let root = temp_root("stop");
    let spool = root.join("spool");
    let stop = Rc::new(tokio::sync::Notify::new());
    let stopped_at = FIRST + WINDOW_CHECKPOINTS + 1_234;
    let source = FakeChain::new(1).with_frames(vec![
        Frame::Range(FIRST..=stopped_at),
        Frame::Stop(stop.clone()),
    ]);
    source.head.set(FIRST - 1);
    let settings = EngineSettings {
        write_in_background: true,
        spool: Some(&spool),
        ..settings(&root, true)
    };
    follow(
        venue(&["m"]),
        &source,
        &settings,
        FIRST,
        &mut RecordingSink::default(),
        STALL,
        stop.notified(),
    )
    .await
    .unwrap();
    for dataset in ["incremental", "snapshot"] {
        assert_eq!(
            names(&market_files(&root, dataset, "m")),
            [window_name(0)],
            "{dataset}"
        );
    }
    assert_eq!(fs::read_dir(&spool).unwrap().count(), 2, "both announced");

    // The next run resumes into the window the stop interrupted.
    let settings = EngineSettings {
        spool: None,
        write_in_background: false,
        ..settings
    };
    let mut engine = open(&root, &source, true).await;
    engine
        .record_to(&source, &settings, &mut RecordingSink::default(), LAST + 7)
        .await
        .unwrap();
    engine.wait_for_writes().unwrap();
    for dataset in ["incremental", "snapshot"] {
        let recorded: Vec<_> = market_files(&root, dataset, "m")
            .into_iter()
            .map(|(name, rows)| (name, unreceived(rows)))
            .collect();
        assert_eq!(
            recorded,
            market_files(&expected_root, dataset, "m"),
            "{dataset}"
        );
    }
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

/// A subscription that stays open and delivers nothing fails the run rather
/// than leaving a recorder that looks alive and records nothing.
#[tokio::test]
async fn follow_fails_when_the_subscription_goes_silent() {
    let root = temp_root("silent");
    let source = FakeChain::new(1).with_frames(vec![Frame::Range(FIRST..=FIRST + 9), Frame::Hang]);
    source.head.set(FIRST - 1);
    let error = follow(
        venue(&["m"]),
        &source,
        &settings(&root, true),
        FIRST,
        &mut RecordingSink::default(),
        Duration::from_millis(20),
        std::future::pending(),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        error.contains(&format!(
            "delivered nothing for 20ms while waiting for checkpoint {}",
            FIRST + 10
        )),
        "{error}"
    );
    let _ = fs::remove_dir_all(&root);
}

/// A bounded run asked to stop does so without writing the window it was in.
#[tokio::test]
async fn a_bounded_run_asked_to_stop_leaves_its_open_window_unwritten() {
    let root = temp_root("bounded_stop");
    let source = FakeChain::new(1);
    backfill(
        venue(&["m"]),
        &source,
        &settings(&root, false),
        FIRST,
        LAST,
        std::future::ready(()),
    )
    .await
    .unwrap();
    assert!(market_files(&root, "incremental", "m").is_empty());
    let _ = fs::remove_dir_all(&root);
}

/// A market none of whose events ever arrive still gets every window's
/// files, on time: an empty incremental file and a snapshot each minute, with
/// full headers. A restart partway through a window leaves its archive, and
/// every other market's, exactly as an uninterrupted run writes them.
#[tokio::test]
async fn a_market_with_no_events_still_gets_every_window_and_snapshot() {
    let markets = ["a", "b", "quiet"];
    let expected_root = temp_root("quiet_expected");
    // The chain routes its events across two markets, so `quiet` gets none.
    bounded(&expected_root, venue(&markets), 2, FIRST, LAST).await;

    let incremental = market_files(&expected_root, "incremental", "quiet");
    assert_eq!(
        names(&incremental),
        (0..3).map(window_name).collect::<Vec<_>>()
    );
    assert!(incremental.iter().all(|(_, rows)| rows.is_empty()));
    let snapshots = market_files(&expected_root, "snapshot", "quiet");
    assert_eq!(
        names(&snapshots),
        (0..3).map(window_name).collect::<Vec<_>>()
    );
    for (window, (_, rows)) in snapshots.iter().enumerate() {
        let start = window_start(window as i64);
        let stamps: Vec<_> = rows.iter().map(|row| long(row, "timestampNs")).collect();
        let minutes: Vec<_> = (0..15).map(|minute| start + minute * MINUTE_NS).collect();
        assert_eq!(stamps, minutes, "window {window}");
        assert!(rows.iter().all(|row| long(row, "fills") == 0));
    }
    for dataset in ["incremental", "snapshot"] {
        for (window, path) in market_paths(&expected_root, dataset, "quiet")
            .iter()
            .enumerate()
        {
            let header = header(path);
            let closed_after = last_before(window_start(window as i64 + 1));
            assert_eq!(
                header.get("market_definition").map(String::as_str),
                Some(r#"{"market":"quiet"}"#),
                "{dataset} {window}"
            );
            assert_eq!(
                header.get("last_checkpoint"),
                Some(&closed_after.to_string()),
                "{dataset} {window}"
            );
            assert_eq!(
                header.get("last_checkpoint_digest"),
                Some(&digest(closed_after)),
                "{dataset} {window}"
            );
        }
    }

    let root = temp_root("quiet_restart");
    let source = FakeChain::new(2);
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = Engine::open(venue(&markets), &source, &settings, FIRST)
        .await
        .unwrap();
    let crash = FIRST + WINDOW_CHECKPOINTS + 1_801;
    engine
        .record_to(&source, &settings, &mut sink, crash)
        .await
        .unwrap();
    let mut engine = Engine::open(venue(&markets), &source, &settings, FIRST)
        .await
        .unwrap();
    assert_eq!(
        engine.next_sequence(),
        last_before(window_start(1) - MINUTE_NS) + 1,
        "resumed after the newest archived snapshot"
    );
    engine
        .record_to(&source, &settings, &mut sink, LAST + 7)
        .await
        .unwrap();
    assert_same_archive(&root, &expected_root, &markets, "after a restart");
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

/// The chain pauses for 20 minutes late in a window. Time passing closes the
/// rest of that window's minutes and the whole empty window after it, with
/// the book as of the last checkpoint before the pause. A bounded run that
/// ends just before the pause writes exactly what a run that reads past it
/// does: the same snapshots, and the same empty window.
#[tokio::test]
async fn a_pause_in_the_chain_closes_every_minute_and_window_it_spans() {
    const PAUSE_MS: i64 = 20 * 60 * 1_000;
    let resumes = (FIRST..)
        .find(|sequence| timestamp_ns(*sequence) >= window_start(0) + 13 * MINUTE_NS)
        .unwrap();
    let stamped = |sequence: u64| match sequence >= resumes {
        true => timestamp_ns(sequence) + PAUSE_MS * 1_000_000,
        false => timestamp_ns(sequence),
    };
    // The checkpoint after the pause lands in window 2, so window 1 has none.
    assert!(stamped(resumes) > window_start(2));
    assert!(stamped(resumes) < window_start(3));
    let chain = || {
        let source = FakeChain::new(1);
        source.jump.set(Some((resumes, PAUSE_MS)));
        source
    };

    let ended_before = temp_root("pause_bounded");
    let source = chain();
    backfill(
        venue(&["m"]),
        &source,
        &settings(&ended_before, false),
        FIRST,
        resumes - 1,
        std::future::pending(),
    )
    .await
    .unwrap();

    let read_past = temp_root("pause_read_past");
    let source = chain();
    let settings = settings(&read_past, false);
    let mut engine = Engine::open(venue(&["m"]), &source, &settings, FIRST)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut NoLive, resumes + 10)
        .await
        .unwrap();

    for root in [&ended_before, &read_past] {
        let incremental = market_files(root, "incremental", "m");
        assert_eq!(
            names(&incremental),
            (0..2).map(window_name).collect::<Vec<_>>()
        );
        assert!(incremental[1].1.is_empty(), "nothing happened in window 1");
        let snapshots = market_files(root, "snapshot", "m");
        assert_eq!(
            names(&snapshots),
            (0..2).map(window_name).collect::<Vec<_>>()
        );
        for (window, (_, rows)) in snapshots.iter().enumerate() {
            let start = window_start(window as i64);
            let stamps: Vec<_> = rows.iter().map(|row| long(row, "timestampNs")).collect();
            let minutes: Vec<_> = (0..15).map(|minute| start + minute * MINUTE_NS).collect();
            assert_eq!(stamps, minutes, "window {window}: one snapshot a minute");
            for row in rows {
                let stamp = long(row, "timestampNs");
                let at = (FIRST - 1..)
                    .take_while(|sequence| stamped(*sequence) < stamp)
                    .last()
                    .unwrap();
                assert_eq!(long(row, "snapshotCheckpoint") as u64, at, "at {stamp}");
                assert_eq!(long(row, "fills"), expected_rows(0, 1, at).len() as i64);
            }
        }
        // Window 1's files name the last checkpoint before the pause.
        for dataset in ["incremental", "snapshot"] {
            let header = header(&market_paths(root, dataset, "m")[1]);
            assert_eq!(
                header.get("last_checkpoint"),
                Some(&(resumes - 1).to_string())
            );
        }
    }
    assert_same_archive(&ended_before, &read_past, &["m"], "ending before the pause");
    let _ = fs::remove_dir_all(&ended_before);
    let _ = fs::remove_dir_all(&read_past);
}
