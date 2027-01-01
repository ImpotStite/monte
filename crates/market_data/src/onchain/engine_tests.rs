use super::*;
use crate::onchain::{
    BlockOutput, DatasetSpec, Datasets, HeldMarkets, MarketKey, Seed, VerifyOutcome,
};
use apache_avro::{Reader, Schema};
use monte_core::Side;
use monte_engine::MarketDataUpdate;
use monte_feed::TradeUpdate;
use serde_json::{Value as JsonValue, json};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    rc::Rc,
    sync::LazyLock,
};

const SECOND: i64 = 1_000_000_000;
/// A UTC-aligned window start (seconds); block 1000 is its first block.
const W0_S: i64 = 1_789_999_200;
/// Blocks per 900s window at 0.4s per block.
const WINDOW_BLOCKS: u64 = 2_250;

static ROW: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(r#"{"type":"record","name":"Row","fields":[{"name":"block","type":"long"},{"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#)
        .unwrap()
});
static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Snap","fields":[
            {"name":"timestampNs","type":"long"},
            {"name":"block","type":"long"},
            {"name":"events","type":"long"},
            {"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#,
    )
    .unwrap()
});

fn timestamp_s(block: u64) -> i64 {
    W0_S + ((block as i64 - 1_000) * 2).div_euclid(5)
}

/// Monad-like chain: 0.4s blocks with whole-second timestamps, an event every
/// fifth block, and none at all in `quiet` blocks.
struct FakeSource {
    quiet: std::ops::Range<u64>,
}

impl LogSource for FakeSource {
    async fn logs(&self, _filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        Ok((from..=to)
            .filter(|block| block % 5 == 0 && !self.quiet.contains(block))
            .map(|block| RpcLog {
                address: None,
                topics: vec![],
                data: "0x".into(),
                block_number: format!("0x{block:x}"),
                transaction_index: "0x0".into(),
                log_index: "0x0".into(),
                transaction_hash: "0x00".into(),
                block_hash: Some(format!("0x{block:x}")),
                block_timestamp: Some(format!("0x{:x}", timestamp_s(block))),
                removed: Some(false),
                received_timestamp_ns: None,
            })
            .collect())
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        Ok(BlockRef {
            number,
            hash: format!("0x{number:x}"),
            timestamp_ns: timestamp_s(number) * SECOND,
        })
    }
}

fn market_key(dir: &str) -> MarketKey {
    MarketKey {
        dir: dir.into(),
        instrument: format!("FAKE.{}", dir.to_ascii_uppercase()),
        symbol: dir.to_ascii_uppercase(),
        definition: None,
    }
}

/// Counts events per market; one market unless a test drives `desired`.
struct FakeVenue {
    markets: Vec<MarketKey>,
    /// Force what `seed` reports, standing in for an archive whose snapshots
    /// predate `snapshotBlockNumber` or stop short of the requested start.
    force_seed: Option<SeedBlock>,
    /// Count `verify` replaces the book with, standing in for a chain walk
    /// that found drift.
    repair: Option<i64>,
    /// Delay before `verify` completes, to test the engine's verify deadline.
    verify_delay: Option<std::time::Duration>,
    /// If true, `verify` returns an error.
    verify_error: bool,
    /// Block number of each `verify` call, shared across restarts.
    verified: Rc<RefCell<Vec<u64>>>,
    /// Market dirs a test wants configured, standing in for a config watcher.
    /// Empty means the list never changes.
    desired: Rc<RefCell<Vec<String>>>,
    /// Every block `apply_block` saw.
    applied: Rc<RefCell<Vec<u64>>>,
    /// When true, `seed(root, Some(at))` seeds directly at `at.number` (as
    /// chain-seeded venues like Pendle, CLMM, and Crystal do) instead of
    /// reading archived snapshots.
    chain_seeded: bool,
    /// Minimum deployment block per market dir; seeding before it fails.
    deployed_at: BTreeMap<String, u64>,
}

fn venue() -> FakeVenue {
    FakeVenue {
        markets: vec![market_key("m")],
        force_seed: None,
        repair: None,
        verify_delay: None,
        verify_error: false,
        verified: Rc::new(RefCell::new(Vec::new())),
        desired: Rc::new(RefCell::new(Vec::new())),
        applied: Rc::new(RefCell::new(Vec::new())),
        chain_seeded: false,
        deployed_at: BTreeMap::new(),
    }
}

impl OnchainVenue for FakeVenue {
    /// Events applied, by market dir; a market with none is absent.
    type State = BTreeMap<String, i64>;

    fn exchange(&self) -> &'static str {
        "FAKE"
    }
    fn market_type(&self) -> &'static str {
        "spot"
    }
    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "fake",
            incremental: DatasetSpec {
                name: "incremental",
                schema: &ROW,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &SNAPSHOT,
            },
        }
    }
    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }
    fn log_filters(&self) -> Vec<JsonValue> {
        vec![json!({})]
    }
    fn empty_state(&self) -> Self::State {
        BTreeMap::new()
    }
    /// Recover each market's event count from its own newest archived
    /// snapshot at or before the target, the way a venue with no on-chain
    /// book does, so a market whose last window is missing pulls the resume
    /// back to it while the others are held.
    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<Self::State>>> {
        if let Some(at) = self.force_seed {
            return Ok(Some(Seed::at(at, BTreeMap::new())));
        }
        if self.chain_seeded
            && let Some(at) = at
        {
            for market in &self.markets {
                if let Some(&deployed) = self.deployed_at.get(&market.dir) {
                    anyhow::ensure!(
                        at.number >= deployed,
                        "market {} not yet deployed at block {}",
                        market.dir,
                        at.number
                    );
                }
            }
            let events = if at.number < 1_000 {
                0
            } else {
                ((at.number - 1_000) / 5 + 1) as i64
            };
            let state = self
                .markets
                .iter()
                .map(|market| (market.dir.clone(), events))
                .collect();
            return Ok(Some(Seed::at(SeedBlock::At(at.number), state)));
        }
        let target_ns = at.map_or(i64::MAX, |at| at.timestamp_ns);
        let mut state = BTreeMap::new();
        let mut blocks = Vec::new();
        for market in &self.markets {
            let mut newest: Option<(i64, u64, i64)> = None;
            for rows in market_rows(root, "snapshot", &market.dir) {
                let AvroValue::Record(fields) = rows else {
                    continue;
                };
                let long = |index: usize| match &fields[index].1 {
                    AvroValue::Long(value) => *value,
                    _ => 0,
                };
                let (stamp, block, events) = (long(0), long(1) as u64, long(2));
                if stamp <= target_ns && newest.is_none_or(|(seen, ..)| stamp >= seen) {
                    newest = Some((stamp, block, events));
                }
            }
            blocks.push(newest.map(|(_, block, events)| {
                state.insert(market.dir.clone(), events);
                SeedBlock::At(block)
            }));
        }
        Ok(Seed::per_market(state, &blocks))
    }
    async fn seed_backfill_resume(
        &self,
        root: &Path,
        window_before: &BlockRef,
        requested: &BlockRef,
        archived: &[bool],
    ) -> Result<Option<Seed<Self::State>>> {
        if !self.chain_seeded {
            return self.seed(root, Some(window_before)).await;
        }
        let mut state = BTreeMap::new();
        let mut ahead = Vec::new();
        let mut oldest = u64::MAX;
        for (index, (market, &has_archive)) in self.markets.iter().zip(archived).enumerate() {
            let block = if has_archive {
                window_before.number
            } else {
                requested.number
            };
            if let Some(&deployed) = self.deployed_at.get(&market.dir) {
                anyhow::ensure!(
                    block >= deployed,
                    "market {} not yet deployed at block {block}",
                    market.dir
                );
            }
            oldest = oldest.min(block);
            let events = if block < 1_000 {
                0
            } else {
                ((block - 1_000) / 5 + 1) as i64
            };
            state.insert(market.dir.clone(), events);
            if !has_archive && block > window_before.number {
                ahead.push((index, block));
            }
        }
        Ok(Some(Seed {
            at: SeedBlock::At(oldest),
            state,
            ahead,
        }))
    }
    fn apply_block(
        &mut self,
        state: &mut Self::State,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        self.applied.borrow_mut().push(block.number);
        let mut output = BlockOutput::default();
        for _ in logs {
            for (index, market) in self.markets.iter().enumerate() {
                if held.contains(index) {
                    continue;
                }
                *state.entry(market.dir.clone()).or_default() += 1;
                let row =
                    AvroValue::Record(vec![("block".into(), AvroValue::Long(block.number as i64))]);
                output.rows.push((index, row));
                let trade = TradeUpdate::new(block.timestamp_ns as u64, Side::Buy, 1.0, 1.0);
                output.live.push((
                    index,
                    MarketDataUpdate::trade_update(market.instrument.clone(), trade),
                ));
            }
        }
        Ok(output)
    }
    fn snapshot(
        &self,
        state: &Self::State,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        let events = state.get(&self.markets[market].dir).copied().unwrap_or(0);
        Ok(Some(AvroValue::Record(vec![
            ("timestampNs".into(), AvroValue::Long(timestamp_ns)),
            ("block".into(), AvroValue::Long(at.number as i64)),
            ("events".into(), AvroValue::Long(events)),
        ])))
    }
    fn live_snapshot(
        &self,
        _state: &Self::State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        // A zero-size sell stands in for a book snapshot, so a test can tell
        // it apart from the unit-size buy trades `apply_block` emits.
        let trade = TradeUpdate::new(timestamp_ns as u64, Side::Sell, 0.0, 0.0);
        let instrument = self.markets[market].instrument.clone();
        Some(MarketDataUpdate::trade_update(instrument, trade))
    }
    async fn poll_markets(&mut self, _state: &mut Self::State, _at: &BlockRef) -> Result<bool> {
        let desired = self.desired.borrow().clone();
        if desired.is_empty() {
            return Ok(false);
        }
        let current: Vec<String> = self.markets.iter().map(|key| key.dir.clone()).collect();
        if current == desired {
            return Ok(false);
        }
        self.markets = desired.iter().map(|dir| market_key(dir)).collect();
        Ok(true)
    }
    async fn verify(&self, state: &mut Self::State, at: &BlockRef) -> Result<VerifyOutcome> {
        self.verified.borrow_mut().push(at.number);
        if let Some(delay) = self.verify_delay {
            tokio::time::sleep(delay).await;
        }
        if self.verify_error {
            anyhow::bail!("simulated verify failure");
        }
        let mut outcome = VerifyOutcome::default();
        if let Some(repair) = self.repair {
            for market in &self.markets {
                state.insert(market.dir.clone(), repair);
            }
            outcome.state_changed = true;
        }
        Ok(outcome)
    }
}

/// Records published packets.
#[derive(Default)]
struct RecordingSink {
    packets: Vec<(i64, String)>,
    /// Each packet's receive time, in publish order.
    received: Vec<i64>,
}

impl LiveSink for RecordingSink {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        self.packets.push((timestamp_ns, format!("{updates:?}")));
        self.received.push(received_ns);
    }
}

fn settings(root: &Path, follow: bool) -> EngineSettings<'_> {
    EngineSettings {
        root,
        segment_ns: 900 * SECOND,
        snapshot_ns: 60 * SECOND,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow,
        write_in_background: false,
    }
}

fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("onchain_engine_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    root
}

/// `dataset` files as (name, rows), in name order.
fn files(root: &Path, dataset: &str) -> Vec<(String, Vec<AvroValue>)> {
    let mut found = Vec::new();
    let mut dirs = vec![root.join("fake").join(dataset)];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let rows = Reader::new(fs::File::open(&path).unwrap())
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                found.push((
                    path.file_name().unwrap().to_string_lossy().into_owned(),
                    rows,
                ));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
}

/// `dataset` file names for one market, in name order.
fn market_files(root: &Path, dataset: &str, market: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut dirs = vec![root.join("fake").join(dataset).join(market)];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                found.push(path.file_name().unwrap().to_string_lossy().into_owned());
            }
        }
    }
    found.sort();
    found
}

/// Every row of one market's `dataset` files, in file order.
fn market_rows(root: &Path, dataset: &str, market: &str) -> Vec<AvroValue> {
    let mut paths = Vec::new();
    let mut dirs = vec![root.join("fake").join(dataset).join(market)];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                paths.push(path);
            }
        }
    }
    paths.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    paths
        .into_iter()
        .flat_map(|path| {
            Reader::new(fs::File::open(&path).unwrap())
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>()
        })
        .collect()
}

fn window_name(window: i64) -> String {
    let start = (W0_S + window * 900) * SECOND;
    format!("{start}_{}.avro", start + 900 * SECOND)
}

async fn bounded(root: &Path, quiet: std::ops::Range<u64>, end: u64) {
    bounded_from(root, quiet, 1_000, end).await;
}

async fn bounded_from(root: &Path, quiet: std::ops::Range<u64>, start: u64, end: u64) {
    let source = FakeSource { quiet };
    let settings = settings(root, false);
    let mut engine = Engine::open(venue(), &source, &settings, start)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut RecordingSink::default(), end)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();
}

#[tokio::test]
async fn bounded_runs_write_contiguous_window_files_with_a_snapshot_each_minute() {
    let root = temp_root("bounded");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    bounded(&root, 0..0, last).await;

    let incremental = files(&root, "incremental");
    let names: Vec<_> = incremental.iter().map(|(name, _)| name.clone()).collect();
    assert_eq!(names, (0..3).map(window_name).collect::<Vec<_>>());
    let blocks: Vec<_> = incremental
        .iter()
        .flat_map(|(_, rows)| rows)
        .cloned()
        .collect();
    let expected: Vec<_> = (1_000..=last as i64)
        .step_by(5)
        .map(|block| {
            AvroValue::Record(vec![
                ("block".into(), AvroValue::Long(block)),
                // A bounded run receives nothing live.
                (
                    "receivedTimestampNs".into(),
                    AvroValue::Union(0, Box::new(AvroValue::Null)),
                ),
            ])
        })
        .collect();
    assert_eq!(blocks, expected, "every event exactly once, in order");

    let snapshots = files(&root, "snapshot");
    assert_eq!(snapshots.len(), 3);
    for (window, (name, rows)) in snapshots.iter().enumerate() {
        assert_eq!(*name, window_name(window as i64));
        let stamps: Vec<_> = rows
            .iter()
            .map(|row| match row {
                AvroValue::Record(fields) => fields[0].1.clone(),
                _ => panic!("not a record"),
            })
            .collect();
        let start = (W0_S + window as i64 * 900) * SECOND;
        let expected: Vec<_> = (0..15)
            .map(|k| AvroValue::Long(start + k * 60 * SECOND))
            .collect();
        assert_eq!(
            stamps, expected,
            "one snapshot per minute, stamped on the minute"
        );
    }
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn follow_polls_and_restarts_publish_the_bounded_files_exactly_once() {
    let expected_root = temp_root("follow_expected");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    bounded(&expected_root, 0..0, last).await;

    let root = temp_root("follow");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    let (mut crashed_mid_window, mut crashed_after_publish) = (false, false);
    while engine.next_block() <= last + 7 {
        let end = engine.next_block() + 6;
        engine
            .record_to(&source, &settings, &mut sink, end)
            .await
            .unwrap();
        let crash = (!crashed_mid_window && end >= 2_000)
            || (!crashed_after_publish && (3_251..3_258).contains(&end));
        if crash {
            crashed_after_publish |= end >= 3_251;
            crashed_mid_window = true;
            // The buffered window is lost and re-fetched from the checkpoint.
            engine = Engine::open(venue(), &source, &settings, 1_000)
                .await
                .unwrap();
        }
    }
    assert!(crashed_mid_window && crashed_after_publish);
    let expected = files(&expected_root, "incremental");
    assert_eq!(files(&root, "incremental"), expected);
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

/// Writing windows on the background thread, as production follow mode
/// does, leaves exactly the files writing them inline does, through restarts.
#[tokio::test]
async fn follow_writing_in_the_background_publishes_the_bounded_files_exactly_once() {
    let expected_root = temp_root("background_expected");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    bounded(&expected_root, 0..0, last).await;

    let root = temp_root("background");
    let source = FakeSource { quiet: 0..0 };
    let settings = EngineSettings {
        write_in_background: true,
        ..settings(&root, true)
    };
    let mut sink = RecordingSink::default();
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    let mut restarted = false;
    while engine.next_block() <= last + 7 {
        let end = engine.next_block() + 6;
        engine
            .record_to(&source, &settings, &mut sink, end)
            .await
            .unwrap();
        if !restarted && (3_251..3_258).contains(&end) {
            restarted = true;
            // A restart is a new process, which the archive lock keeps from
            // overlapping the old one's writes.
            engine.wait_for_writes().unwrap();
            engine = Engine::open(venue(), &source, &settings, 1_000)
                .await
                .unwrap();
        }
    }
    engine.wait_for_writes().unwrap();
    assert!(restarted);
    assert_eq!(
        files(&root, "incremental"),
        files(&expected_root, "incremental")
    );
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_bounded_run_leaves_the_window_it_stops_partway_through_unwritten() {
    let root = temp_root("bounded_mid_window");
    bounded(&root, 0..0, 1_000 + 2 * WINDOW_BLOCKS + 500).await;
    let names: Vec<_> = files(&root, "incremental")
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(names, (0..2).map(window_name).collect::<Vec<_>>());
    assert_eq!(files(&root, "snapshot").len(), 2);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn follow_after_a_bounded_run_that_stopped_mid_window_records_that_window_whole() {
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    let expected_root = temp_root("handoff_expected");
    bounded(&expected_root, 0..0, last).await;

    let root = temp_root("handoff");
    bounded(&root, 0..0, 1_000 + 2 * WINDOW_BLOCKS + 500).await;
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut RecordingSink::default(), last + 7)
        .await
        .unwrap();
    assert_eq!(
        files(&root, "incremental"),
        files(&expected_root, "incremental")
    );
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn bounded_runs_that_meet_mid_window_archive_what_one_run_does() {
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    let expected_root = temp_root("adjacent_expected");
    bounded(&expected_root, 0..0, last).await;

    let root = temp_root("adjacent");
    let split = 1_000 + 2 * WINDOW_BLOCKS + 500;
    bounded(&root, 0..0, split).await;
    bounded_from(&root, 0..0, split + 1, last).await;
    assert_eq!(
        files(&root, "incremental"),
        files(&expected_root, "incremental")
    );
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn chain_seeded_bounded_runs_that_meet_mid_window_archive_what_one_run_does() {
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    let expected_root = temp_root("chain_seeded_adjacent_expected");
    let run_chain_seeded = |root: &Path, start: u64, end: u64| {
        let root = root.to_path_buf();
        async move {
            let source = FakeSource { quiet: 0..0 };
            let settings = settings(&root, false);
            let venue = FakeVenue {
                chain_seeded: true,
                ..venue()
            };
            let mut engine = Engine::open(venue, &source, &settings, start)
                .await
                .unwrap();
            engine
                .record_to(&source, &settings, &mut RecordingSink::default(), end)
                .await
                .unwrap();
            engine.finish(&source, &settings).await.unwrap();
        }
    };
    run_chain_seeded(&expected_root, 1_000, last).await;

    // Two adjacent runs split mid-window.
    let root = temp_root("chain_seeded_adjacent");
    let split = 1_000 + 2 * WINDOW_BLOCKS + 500;
    run_chain_seeded(&root, 1_000, split).await;
    run_chain_seeded(&root, split + 1, last).await;
    assert_eq!(
        files(&root, "incremental"),
        files(&expected_root, "incremental")
    );
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&root);

    // Three adjacent runs splitting the same open window twice.
    let root = temp_root("chain_seeded_adjacent_three_way");
    let split1 = 1_000 + 2 * WINDOW_BLOCKS + 200;
    let split2 = 1_000 + 2 * WINDOW_BLOCKS + 900;
    run_chain_seeded(&root, 1_000, split1).await;
    run_chain_seeded(&root, split1 + 1, split2).await;
    run_chain_seeded(&root, split2 + 1, last).await;
    assert_eq!(
        files(&root, "incremental"),
        files(&expected_root, "incremental")
    );
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&root);

    // Adjacent runs that meet cleanly on a window boundary seed directly at
    // `start - 1` without replaying the prior window.
    let root = temp_root("chain_seeded_boundary");
    let boundary_end = 1_000 + 2 * WINDOW_BLOCKS - 1;
    run_chain_seeded(&root, 1_000, boundary_end).await;
    let applied = Rc::new(RefCell::new(Vec::new()));
    let source = FakeSource { quiet: 0..0 };
    let boundary_settings = settings(&root, false);
    let boundary_venue = FakeVenue {
        chain_seeded: true,
        applied: applied.clone(),
        ..venue()
    };
    let mut engine = Engine::open(
        boundary_venue,
        &source,
        &boundary_settings,
        boundary_end + 1,
    )
    .await
    .unwrap();
    engine
        .record_to(
            &source,
            &boundary_settings,
            &mut RecordingSink::default(),
            last,
        )
        .await
        .unwrap();
    engine.finish(&source, &boundary_settings).await.unwrap();
    assert_eq!(
        applied.borrow().first().copied(),
        Some(boundary_end + 1),
        "a run starting on a window boundary must not replay the already-published window"
    );
    assert_eq!(
        files(&root, "incremental"),
        files(&expected_root, "incremental")
    );
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&root);

    // Non-adjacent 1-window gap: archive ends at W2, next run starts cleanly on
    // the first block of W3 (`before` is the last block of W2). Must not rewind
    // into W2.
    let root = temp_root("chain_seeded_one_window_gap");
    let w2_end = 1_000 + 2 * WINDOW_BLOCKS - 1;
    let w3_first = 1_000 + 3 * WINDOW_BLOCKS;
    let w3_end = 1_000 + 4 * WINDOW_BLOCKS - 1;
    run_chain_seeded(&root, 1_000, w2_end).await;
    let applied = Rc::new(RefCell::new(Vec::new()));
    let source = FakeSource { quiet: 0..0 };
    let settings_ref = settings(&root, false);
    let mut engine = Engine::open(
        FakeVenue {
            chain_seeded: true,
            applied: applied.clone(),
            ..venue()
        },
        &source,
        &settings_ref,
        w3_first,
    )
    .await
    .unwrap();
    engine
        .record_to(
            &source,
            &settings_ref,
            &mut RecordingSink::default(),
            w3_end,
        )
        .await
        .unwrap();
    engine.finish(&source, &settings_ref).await.unwrap();
    assert_eq!(
        applied.borrow().first().copied(),
        Some(w3_first),
        "a clean start on W3 after an archive ending at W2 must not rewind into W2"
    );
    let names: Vec<_> = files(&root, "incremental")
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(names, vec![window_name(0), window_name(1), window_name(3)]);
    let _ = fs::remove_dir_all(&root);

    // Non-adjacent mid-W3 start after an archive ending at W2 seeds at
    // `start - 1` without rewinding into W2.
    let root = temp_root("chain_seeded_mid_w3_gap");
    run_chain_seeded(&root, 1_000, w2_end).await;
    let mid_w3 = w3_first + 500;
    let applied = Rc::new(RefCell::new(Vec::new()));
    let settings_ref = settings(&root, false);
    let mut engine = Engine::open(
        FakeVenue {
            chain_seeded: true,
            applied: applied.clone(),
            ..venue()
        },
        &source,
        &settings_ref,
        mid_w3,
    )
    .await
    .unwrap();
    engine
        .record_to(
            &source,
            &settings_ref,
            &mut RecordingSink::default(),
            w3_end,
        )
        .await
        .unwrap();
    engine.finish(&source, &settings_ref).await.unwrap();
    assert_eq!(applied.borrow().first().copied(), Some(mid_w3));
    let _ = fs::remove_dir_all(&root);

    // Multi-market diverging frontiers: market `a` archived through W2 while
    // market `b` already has W3 on disk. An adjacent split of W2 records W2
    // whole for `a`, keeps `b`'s existing W2 untouched, and still runs `verify`.
    let root = temp_root("chain_seeded_diverging_frontiers");
    let expected_two = temp_root("chain_seeded_diverging_expected");
    let run_two_chain_seeded = |root: &Path, start: u64, end: u64| {
        let root = root.to_path_buf();
        async move {
            let source = FakeSource { quiet: 0..0 };
            let settings = settings(&root, false);
            let venue = FakeVenue {
                chain_seeded: true,
                ..two_markets()
            };
            let verified = venue.verified.clone();
            let mut engine = Engine::open(venue, &source, &settings, start)
                .await
                .unwrap();
            engine
                .record_to(&source, &settings, &mut RecordingSink::default(), end)
                .await
                .unwrap();
            engine.finish(&source, &settings).await.unwrap();
            verified
        }
    };
    run_two_chain_seeded(&expected_two, 1_000, w3_end).await;
    // Publish W0..W3 for both, then drop W2 and W3 for `a` so `a` ends at W2
    // while `b` already has W2 and W3.
    run_two_chain_seeded(&root, 1_000, w3_end).await;
    for dataset in ["incremental", "snapshot"] {
        lose_window(&root, dataset, "a", 2);
        lose_window(&root, dataset, "a", 3);
    }
    // Now simulate an adjacent split inside W2: first half leaves W2 unwritten,
    // second half runs through W3.
    run_two_chain_seeded(&root, 1_000 + 2 * WINDOW_BLOCKS, split).await;
    let verified = run_two_chain_seeded(&root, split + 1, w3_end).await;
    assert!(
        verified.borrow().contains(&last),
        "verify must still run at the W2->W3 boundary with diverging frontiers: {:?}",
        verified.borrow()
    );
    for dataset in ["incremental", "snapshot"] {
        for market in ["a", "b"] {
            assert_eq!(
                market_files(&root, dataset, market),
                market_files(&expected_two, dataset, market),
                "{market} {dataset}"
            );
            assert_eq!(
                market_rows(&root, dataset, market),
                market_rows(&expected_two, dataset, market),
                "{market} {dataset}"
            );
        }
    }
    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&expected_two);
    let _ = fs::remove_dir_all(&expected_root);
}

/// Regression test for mixed deployment during mid-window backfill resume:
/// market `a` has archived windows ending at W2's start, while market `b` is
/// newly deployed partway through W2 (cannot be seeded before W2). Resuming a
/// bounded backfill after `b`'s deployment records W2 whole for `a` and starts
/// `b`'s first partial segment cleanly at `START_BLOCK` without failing.
#[tokio::test]
async fn chain_seeded_mid_window_resume_keeps_newly_deployed_market_at_requested_seed() {
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    let split = 1_000 + 2 * WINDOW_BLOCKS + 500;
    let deploy_block = 1_000 + 2 * WINDOW_BLOCKS + 200;

    // Reference: `a` alone across 1000..=last, and `b` alone from `split + 1..=last`.
    let expected_a = temp_root("mixed_deploy_expected_a");
    let expected_b = temp_root("mixed_deploy_expected_b");
    let source = FakeSource { quiet: 0..0 };
    for (root, market, start, end) in [
        (&expected_a, "a", 1_000, last),
        (&expected_b, "b", split + 1, last),
    ] {
        let s = settings(root, false);
        let v = FakeVenue {
            markets: vec![market_key(market)],
            chain_seeded: true,
            ..venue()
        };
        let mut engine = Engine::open(v, &source, &s, start).await.unwrap();
        engine
            .record_to(&source, &s, &mut RecordingSink::default(), end)
            .await
            .unwrap();
        engine.finish(&source, &s).await.unwrap();
    }

    // Run 1: archive `a` alone through `split` (publishes W0..W1, leaves W2 unwritten).
    let root = temp_root("mixed_deploy_combined");
    let s = settings(&root, false);
    let mut engine = Engine::open(
        FakeVenue {
            markets: vec![market_key("a")],
            chain_seeded: true,
            ..venue()
        },
        &source,
        &s,
        1_000,
    )
    .await
    .unwrap();
    engine
        .record_to(&source, &s, &mut RecordingSink::default(), split)
        .await
        .unwrap();
    engine.finish(&source, &s).await.unwrap();

    // Run 2: backfill `split + 1..=last` with both `a` and newly deployed `b`.
    let mut deployed_at = BTreeMap::new();
    deployed_at.insert("b".to_owned(), deploy_block);
    let mut engine = Engine::open(
        FakeVenue {
            markets: vec![market_key("a"), market_key("b")],
            chain_seeded: true,
            deployed_at,
            ..venue()
        },
        &source,
        &s,
        split + 1,
    )
    .await
    .unwrap();
    engine
        .record_to(&source, &s, &mut RecordingSink::default(), last)
        .await
        .unwrap();
    engine.finish(&source, &s).await.unwrap();

    for dataset in ["incremental", "snapshot"] {
        assert_eq!(
            market_files(&root, dataset, "a"),
            market_files(&expected_a, dataset, "a"),
            "existing market a {dataset} files"
        );
        assert_eq!(
            market_rows(&root, dataset, "a"),
            market_rows(&expected_a, dataset, "a"),
            "existing market a {dataset} rows"
        );
        assert_eq!(
            market_files(&root, dataset, "b"),
            market_files(&expected_b, dataset, "b"),
            "newly deployed market b {dataset} files"
        );
        assert_eq!(
            market_rows(&root, dataset, "b"),
            market_rows(&expected_b, dataset, "b"),
            "newly deployed market b {dataset} rows"
        );
    }
    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&expected_a);
    let _ = fs::remove_dir_all(&expected_b);
}

#[tokio::test]
async fn an_archive_ending_mid_window_is_refused() {
    let root = temp_root("frontier_mid_window");
    bounded(&root, 0..0, 1_000 + 2 * WINDOW_BLOCKS - 1).await;
    // Stand in for the partial last files a bounded run left before the fix:
    // window 1 cut off five minutes early in both datasets.
    let full = window_name(1);
    let window_end = (W0_S + 2 * 900) * SECOND;
    let cut = window_end - 300 * SECOND;
    let partial = full.replace(&window_end.to_string(), &cut.to_string());
    let mut renamed = 0;
    let mut dirs = vec![root.join("fake")];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.file_name().unwrap() == full.as_str() {
                fs::rename(&path, path.with_file_name(&partial)).unwrap();
                renamed += 1;
            }
        }
    }
    assert_eq!(renamed, 2);

    let source = FakeSource { quiet: 0..0 };
    for follow in [true, false] {
        let settings = settings(&root, follow);
        let start = 1_000 + 2 * WINDOW_BLOCKS;
        let Err(error) = Engine::open(venue(), &source, &settings, start).await else {
            panic!("an archive ending mid-window must be refused (follow: {follow})");
        };
        let error = error.to_string();
        assert!(error.contains(&format!("*_{cut}.avro")), "{error}");
    }
    let _ = fs::remove_dir_all(&root);
}

/// A run that stops partway through publishing a window, as a write failure
/// on one market does, leaves that window on disk for some series and not for
/// others. The restart must write it for exactly the missing ones: skipping it
/// everywhere because some market already has it leaves a permanent gap.
/// Two markets, recorded through window 2 by a bounded run.
fn two_markets() -> FakeVenue {
    let mut venue = venue();
    venue.markets = vec![market_key("a"), market_key("b")];
    venue
}

/// Record `venue` from block 1000 through `end`.
async fn run_two_markets(venue: FakeVenue, root: &Path, follow: bool, end: u64) {
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(root, follow);
    let mut engine = Engine::open(venue, &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut RecordingSink::default(), end)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();
}

/// Remove `market`'s window `window` file from `dataset`.
fn lose_window(root: &Path, dataset: &str, market: &str, window: i64) {
    let removed = fs::read_dir(root.join("fake").join(dataset).join(market))
        .unwrap()
        .flat_map(|entry| walk(entry.unwrap().path()))
        .filter(|path| path.file_name().unwrap() == window_name(window).as_str())
        .map(|path| fs::remove_file(path).unwrap())
        .count();
    assert_eq!(removed, 1, "{market} {dataset} window {window}");
}

/// Market `b` lost window 2, as a run that stopped partway through publishing
/// it leaves things. The restart resumes after `b`'s newest snapshot, in
/// window 1, and must write `b`'s window 2 while holding `a`, whose book
/// already holds window 2, back until it passes `a`'s own snapshot block:
/// every file, and window 3 recorded after the restart, must match an
/// uninterrupted run, which an `a` that saw window 2 twice would not.
#[tokio::test]
async fn a_restart_writes_a_window_that_some_markets_never_published() {
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    let after = last + WINDOW_BLOCKS;
    let expected_root = temp_root("partial_publish_expected");
    run_two_markets(two_markets(), &expected_root, false, after).await;

    // Market `b` lost window 2 in both datasets, or only in its snapshots
    // (its incremental file published, then the run died).
    for lost in [&["incremental", "snapshot"][..], &["snapshot"][..]] {
        let root = temp_root("partial_publish");
        run_two_markets(two_markets(), &root, false, last).await;
        for dataset in lost {
            lose_window(&root, dataset, "b", 2);
        }
        let restarted = two_markets();
        let verified = restarted.verified.clone();
        run_two_markets(restarted, &root, true, after + 7).await;
        for dataset in ["incremental", "snapshot"] {
            for market in ["a", "b"] {
                assert_eq!(
                    market_files(&root, dataset, market),
                    market_files(&expected_root, dataset, market),
                    "{market} {dataset} after losing {lost:?}"
                );
                assert_eq!(
                    market_rows(&root, dataset, market),
                    market_rows(&expected_root, dataset, market),
                    "{market} {dataset} after losing {lost:?}"
                );
            }
        }
        // Window 1 closes while `a` is still held, its book ahead of the
        // block, so it is not checked; windows 2 and 3 close after.
        assert_eq!(
            *verified.borrow(),
            [last, after],
            "verified blocks after losing {lost:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }
    let _ = fs::remove_dir_all(&expected_root);
}

/// The spool refused the last file a run published, market `b`'s window 2
/// snapshot, so that run set it aside as not yet announced and stopped. The
/// restart must announce that file, not rebuild its window, and end with the
/// archive an uninterrupted run writes.
#[tokio::test]
async fn a_restart_announces_a_window_the_spool_refused() {
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    let after = last + WINDOW_BLOCKS;
    let expected_root = temp_root("unspooled_expected");
    run_two_markets(two_markets(), &expected_root, false, after).await;

    let root = temp_root("unspooled");
    run_two_markets(two_markets(), &root, false, last).await;
    let refused = fs::read_dir(root.join("fake/snapshot/b"))
        .unwrap()
        .flat_map(|entry| walk(entry.unwrap().path()))
        .find(|path| path.file_name().unwrap() == window_name(2).as_str())
        .unwrap();
    let mut unspooled = refused.file_name().unwrap().to_os_string();
    unspooled.push(".unspooled");
    fs::rename(&refused, refused.with_file_name(unspooled)).unwrap();

    let spool = root.join("spool");
    let source = FakeSource { quiet: 0..0 };
    let settings = EngineSettings {
        spool: Some(&spool),
        ..settings(&root, true)
    };
    let mut engine = Engine::open(two_markets(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut RecordingSink::default(), after + 7)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();

    for dataset in ["incremental", "snapshot"] {
        for market in ["a", "b"] {
            assert_eq!(
                market_files(&root, dataset, market),
                market_files(&expected_root, dataset, market),
                "{market} {dataset}"
            );
            assert_eq!(
                market_rows(&root, dataset, market),
                market_rows(&expected_root, dataset, market),
                "{market} {dataset}"
            );
        }
    }
    let announced: Vec<String> = fs::read_dir(&spool)
        .unwrap()
        .map(|entry| {
            let event: serde_json::Value =
                serde_json::from_slice(&fs::read(entry.unwrap().path()).unwrap()).unwrap();
            event["local_path"].as_str().unwrap().to_owned()
        })
        .collect();
    let refused = refused.to_string_lossy().into_owned();
    assert_eq!(
        announced.iter().filter(|path| **path == refused).count(),
        1,
        "{announced:#?}"
    );
    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&expected_root);
}

/// A market recovered ahead of the resume point is held back, so its rows for
/// the held blocks are never built. That is right only when they are on disk
/// already; an archive missing them, as one edited by hand can be, is refused
/// rather than given a window with no rows.
#[tokio::test]
async fn a_market_ahead_whose_rows_are_missing_is_refused() {
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    let root = temp_root("ahead_missing_rows");
    run_two_markets(two_markets(), &root, false, last).await;
    lose_window(&root, "incremental", "b", 2);
    lose_window(&root, "snapshot", "b", 2);
    lose_window(&root, "incremental", "a", 2);
    let source = FakeSource { quiet: 0..0 };
    let error = match Engine::open(two_markets(), &source, &settings(&root, true), 1_000).await {
        Ok(_) => panic!("an ahead market missing its rows must be refused"),
        Err(error) => format!("{error:#}"),
    };
    assert!(
        error.contains("market a was recovered as of block")
            && error.contains("its incremental files end at"),
        "{error}"
    );
    let _ = fs::remove_dir_all(&root);
}

/// `path`, or every file under it.
fn walk(path: PathBuf) -> Vec<PathBuf> {
    if !path.is_dir() {
        return vec![path];
    }
    fs::read_dir(path)
        .unwrap()
        .flat_map(|entry| walk(entry.unwrap().path()))
        .collect()
}

#[tokio::test]
async fn windows_without_events_still_get_a_file() {
    let root = temp_root("quiet");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    bounded(&root, 3_250..5_500, last).await;
    let incremental = files(&root, "incremental");
    assert_eq!(incremental.len(), 3);
    assert_eq!(incremental[1], (window_name(1), vec![]));
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn live_updates_start_after_catch_up_and_never_repeat_across_restarts() {
    let root = temp_root("live");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut sink, 1_500)
        .await
        .unwrap();
    assert!(sink.packets.is_empty(), "catch-up is not published");
    engine.start_live(&mut sink);
    engine
        .record_to(&source, &settings, &mut sink, 3_400)
        .await
        .unwrap();
    // Restart: the open window is re-fetched silently, then live resumes.
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut sink, 3_500)
        .await
        .unwrap();
    engine.start_live(&mut sink);
    engine
        .record_to(&source, &settings, &mut sink, 3_600)
        .await
        .unwrap();

    let distinct: BTreeSet<_> = sink.packets.iter().collect();
    assert!(sink.packets.len() > 100);
    assert_eq!(
        sink.packets.len(),
        distinct.len(),
        "no packet published twice"
    );
    let _ = fs::remove_dir_all(&root);
}

/// A block that goes out live is stamped with when it was received, on its
/// archived rows and in the envelope alike, so replay and live agree; a block
/// recorded while catching up was never received live and stays null.
#[tokio::test]
async fn live_blocks_archive_the_receive_time_they_are_published_with() {
    let root = temp_root("received");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut sink, 1_500)
        .await
        .unwrap();
    engine.start_live(&mut sink);
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + WINDOW_BLOCKS + 10)
        .await
        .unwrap();

    let rows: Vec<(i64, Option<i64>)> = files(&root, "incremental")
        .into_iter()
        .flat_map(|(_, rows)| rows)
        .map(|row| {
            let AvroValue::Record(fields) = row else {
                panic!("rows are records");
            };
            let block = match &fields[0].1 {
                AvroValue::Long(block) => *block,
                other => panic!("unexpected block {other:?}"),
            };
            let received = match &fields[1].1 {
                AvroValue::Union(_, value) => match value.as_ref() {
                    AvroValue::Long(received) => Some(*received),
                    AvroValue::Null => None,
                    other => panic!("unexpected receive time {other:?}"),
                },
                other => panic!("unexpected receive time {other:?}"),
            };
            (block, received)
        })
        .collect();
    assert!(!rows.is_empty());
    let (caught_up, live): (Vec<_>, Vec<_>) = rows.iter().partition(|(block, _)| *block <= 1_500);
    assert!(caught_up.iter().all(|(_, received)| received.is_none()));
    let live: Vec<i64> = live.iter().map(|(_, received)| received.unwrap()).collect();
    assert!(!live.is_empty());
    assert!(
        live.windows(2).all(|pair| pair[0] < pair[1]),
        "every block is received after the last"
    );
    let published: BTreeSet<i64> = sink.received.iter().copied().collect();
    assert!(
        live.iter().all(|received| published.contains(received)),
        "each row carries the receive time its block was published with"
    );

    // A snapshot carries when its last block was received: not before any row
    // it holds, nor after any it does not.
    let mut live_snapshots = 0;
    for snapshot in files(&root, "snapshot")
        .into_iter()
        .flat_map(|(_, rows)| rows)
    {
        let AvroValue::Record(fields) = snapshot else {
            panic!("snapshots are records");
        };
        let field = |name: &str| match &fields.iter().find(|(field, _)| field == name).unwrap().1 {
            AvroValue::Long(value) => Some(*value),
            AvroValue::Union(_, value) => match value.as_ref() {
                AvroValue::Long(value) => Some(*value),
                _ => None,
            },
            other => panic!("unexpected {name} {other:?}"),
        };
        let through = field("block").unwrap();
        let received = field("receivedTimestampNs");
        assert_eq!(
            received.is_some(),
            through > 1_500,
            "snapshot of block {through}"
        );
        let Some(received) = received else {
            continue;
        };
        live_snapshots += 1;
        for (block, row_received) in &rows {
            if let Some(row_received) = row_received {
                assert_eq!(*row_received <= received, *block <= through);
            }
        }
    }
    assert!(live_snapshots > 0);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn verify_repairs_reach_the_checkpoint_that_carries_them() {
    let root = temp_root("verify");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let repaired = 9_999;
    let repairing = || FakeVenue {
        repair: Some(repaired),
        ..venue()
    };

    // Cross the first window boundary, where `verify` repairs the book and the
    // checkpoint is written.
    let mut engine = Engine::open(repairing(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + WINDOW_BLOCKS + 49)
        .await
        .unwrap();

    // Restart mid-window: the resumed book must be the repaired one, so the
    // window published next opens on it.
    let mut engine = Engine::open(repairing(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + 3 * WINDOW_BLOCKS - 1)
        .await
        .unwrap();

    let snapshots = files(&root, "snapshot");
    let (_, rows) = snapshots
        .iter()
        .find(|(name, _)| *name == window_name(1))
        .expect("window 1 was published");
    let events = match &rows[0] {
        AvroValue::Record(fields) => fields[2].1.clone(),
        _ => panic!("not a record"),
    };
    assert_eq!(events, AvroValue::Long(repaired));
    let _ = fs::remove_dir_all(&root);
}

/// A repair is made after the block it follows was received, so the snapshot
/// that carries it counts as received only then. A check that changes nothing
/// does not delay the snapshot.
#[tokio::test]
async fn a_repaired_snapshot_is_received_after_the_repair() {
    let delay = std::time::Duration::from_millis(200);
    for repair in [Some(9_999), None] {
        let root = temp_root(&format!("repair-received-{}", repair.is_some()));
        let source = FakeSource { quiet: 0..0 };
        let settings = settings(&root, true);
        let mut sink = RecordingSink::default();
        let venue = FakeVenue {
            repair,
            verify_delay: Some(delay),
            ..venue()
        };
        let mut engine = Engine::open(venue, &source, &settings, 1_000)
            .await
            .unwrap();
        engine.start_live(&mut sink);
        engine
            .record_to(&source, &settings, &mut sink, 1_000 + 2 * WINDOW_BLOCKS)
            .await
            .unwrap();

        let last = |dataset: &str, window: i64| {
            let files = files(&root, dataset);
            let (_, rows) = files
                .iter()
                .find(|(name, _)| *name == window_name(window))
                .expect("the window was published");
            rows.clone()
        };
        let received = |row: &AvroValue| {
            let AvroValue::Record(fields) = row else {
                panic!("rows are records");
            };
            let (_, value) = fields
                .iter()
                .find(|(name, _)| name == "receivedTimestampNs")
                .unwrap();
            match value {
                AvroValue::Union(_, value) => match value.as_ref() {
                    AvroValue::Long(received) => *received,
                    other => panic!("unexpected receive time {other:?}"),
                },
                other => panic!("unexpected receive time {other:?}"),
            }
        };
        let block = received(last("incremental", 0).last().unwrap());
        let snapshot = received(&last("snapshot", 1)[0]);
        if repair.is_some() {
            assert!(snapshot - block >= delay.as_nanos() as i64);
        } else {
            assert_eq!(snapshot, block);
        }
        let _ = fs::remove_dir_all(&root);
    }
}

#[tokio::test]
async fn verify_timeout_skips_check_without_stopping_recording() {
    let root = temp_root("verify-timeout");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let v = FakeVenue {
        repair: Some(9_999),
        verify_delay: Some(std::time::Duration::from_secs(1)),
        ..venue()
    };
    let verified = Rc::clone(&v.verified);

    let mut engine = Engine::open(v, &source, &settings, 1_000).await.unwrap();
    engine.set_verify_deadline(std::time::Duration::from_millis(20));
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + 2 * WINDOW_BLOCKS - 1)
        .await
        .unwrap();

    assert_eq!(verified.borrow().len(), 1);
    assert_ne!(
        engine.state().get("m"),
        Some(&9_999),
        "timed-out verify must not mutate book state"
    );
    assert!(
        files(&root, "snapshot")
            .iter()
            .any(|(name, _)| *name == window_name(0)),
        "window 0 was published despite verify timeout"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn verify_error_is_logged_without_stopping_recording() {
    let root = temp_root("verify-error");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let v = FakeVenue {
        repair: Some(9_999),
        verify_error: true,
        ..venue()
    };
    let verified = Rc::clone(&v.verified);

    let mut engine = Engine::open(v, &source, &settings, 1_000).await.unwrap();
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + 2 * WINDOW_BLOCKS - 1)
        .await
        .unwrap();

    assert_eq!(verified.borrow().len(), 1);
    assert_ne!(
        engine.state().get("m"),
        Some(&9_999),
        "failed verify must not mutate book state"
    );
    assert!(
        files(&root, "snapshot")
            .iter()
            .any(|(name, _)| *name == window_name(0)),
        "window 0 was published despite verify error"
    );
    let _ = fs::remove_dir_all(&root);
}

/// Drive a follow-mode engine whose configured markets are `desired`, which a
/// test mutates between calls the way a config watcher would.
async fn dynamic_engine<'a>(
    root: &'a Path,
    desired: &Rc<RefCell<Vec<String>>>,
) -> (FakeSource, EngineSettings<'a>, Engine<FakeVenue>) {
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(root, true);
    let venue = FakeVenue {
        desired: desired.clone(),
        ..venue()
    };
    let engine = Engine::open(venue, &source, &settings, 1_000)
        .await
        .unwrap();
    (source, settings, engine)
}

#[tokio::test]
async fn a_market_added_mid_window_gets_a_partial_first_file() {
    let root = temp_root("add_market");
    let desired = Rc::new(RefCell::new(vec!["m".to_string()]));
    let (source, settings, mut engine) = dynamic_engine(&root, &desired).await;
    let mut sink = RecordingSink::default();

    // Part way through window 0, the config gains a second market.
    let joined_at = 1_000 + WINDOW_BLOCKS / 2;
    engine
        .record_to(&source, &settings, &mut sink, joined_at)
        .await
        .unwrap();
    *desired.borrow_mut() = vec!["m".to_string(), "n".to_string()];
    // Run past the end of window 0 so it is published.
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + WINDOW_BLOCKS + 10)
        .await
        .unwrap();

    assert_eq!(
        market_files(&root, "incremental", "m"),
        [window_name(0)],
        "the existing market still gets a full window file"
    );
    let joined_ns = timestamp_s(joined_at) * SECOND;
    let window_0_end = (W0_S + 900) * SECOND;
    assert_eq!(
        market_files(&root, "incremental", "n"),
        [format!("{joined_ns}_{window_0_end}.avro")],
        "the new market's first file starts when it joined"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_market_removed_mid_window_still_publishes_that_window_then_stops() {
    let root = temp_root("remove_market");
    let desired = Rc::new(RefCell::new(vec!["m".to_string(), "n".to_string()]));
    let (source, settings, mut engine) = dynamic_engine(&root, &desired).await;
    let mut sink = RecordingSink::default();

    // Both markets record into window 0, then one leaves the config.
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + WINDOW_BLOCKS / 2)
        .await
        .unwrap();
    *desired.borrow_mut() = vec!["m".to_string()];
    engine
        .record_to(&source, &settings, &mut sink, 1_000 + WINDOW_BLOCKS + 10)
        .await
        .unwrap();
    assert_eq!(
        market_files(&root, "incremental", "n"),
        [window_name(0)],
        "the rows buffered before it left are not dropped"
    );

    // Run past the end of window 1; the retired market gets no second file.
    engine
        .record_to(
            &source,
            &settings,
            &mut sink,
            1_000 + 2 * WINDOW_BLOCKS + 10,
        )
        .await
        .unwrap();
    assert_eq!(market_files(&root, "incremental", "n"), [window_name(0)]);
    assert_eq!(
        market_files(&root, "incremental", "m"),
        [window_name(0), window_name(1)],
        "the remaining market keeps publishing"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_market_added_while_live_is_announced_with_a_snapshot() {
    let root = temp_root("add_live");
    let desired = Rc::new(RefCell::new(vec!["m".to_string()]));
    let (source, settings, mut engine) = dynamic_engine(&root, &desired).await;
    let mut sink = RecordingSink::default();

    engine
        .record_to(&source, &settings, &mut sink, 1_100)
        .await
        .unwrap();
    engine.start_live(&mut sink);
    let before = sink.packets.len();
    *desired.borrow_mut() = vec!["m".to_string(), "n".to_string()];
    engine
        .record_to(&source, &settings, &mut sink, 1_110)
        .await
        .unwrap();

    let (at, first) = sink.packets[before..]
        .iter()
        .find(|(_, updates)| updates.contains("FAKE.N"))
        .expect("the market that joined reaches the live feed");
    assert!(
        first.contains("side: Sell") && first.contains("size: 0.0"),
        "the new market is announced with a snapshot before any update: {first}"
    );
    assert_eq!(*at, timestamp_s(1_100) * SECOND, "stamped when it joined");
    let _ = fs::remove_dir_all(&root);
}

/// A book that stops short of `START_BLOCK` is carried forward by replaying
/// the gap, not by starting at `START_BLOCK` from a stale or empty one. The
/// blocks between were never recorded, so record them now.
#[tokio::test]
async fn an_archive_behind_the_start_is_replayed_forward() {
    let root = temp_root("seed-behind");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, false);
    let applied = Rc::new(RefCell::new(Vec::new()));
    let venue = FakeVenue {
        force_seed: Some(SeedBlock::At(900)),
        applied: applied.clone(),
        ..venue()
    };

    let mut engine = Engine::open(venue, &source, &settings, 1_000)
        .await
        .expect("a seed behind START_BLOCK is replayed, not refused");
    engine
        .record_to(&source, &settings, &mut RecordingSink::default(), 1_010)
        .await
        .unwrap();

    // The fake only carries logs on every fifth block, so the first applied
    // block is the first one after the snapshot that has any.
    let applied = applied.borrow();
    let first = applied.first().copied().expect("blocks were applied");
    assert!(
        (901..1_000).contains(&first),
        "replay starts in the gap after the snapshot, not at START_BLOCK: {applied:?}"
    );
    assert!(
        applied.contains(&1_000),
        "the gap is recorded through START_BLOCK: {applied:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A snapshot written before `snapshotBlockNumber` cannot say where to resume,
/// and guessing from the newest event each market saw is what produced the
/// empty books in the first place.
#[tokio::test]
async fn a_snapshot_without_a_block_is_refused() {
    let root = temp_root("seed-unknown");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, false);
    let venue = FakeVenue {
        force_seed: Some(SeedBlock::Unknown),
        ..venue()
    };

    let Err(error) = Engine::open(venue, &source, &settings, 1_000).await else {
        panic!("an unknown seed block must not start from an empty book");
    };

    let message = format!("{error:#}");
    assert!(message.contains("snapshotBlockNumber"), "{message}");
    let _ = std::fs::remove_dir_all(&root);
}

/// Answers headers from a cache the engine warmed, like `RpcLogSource` after a
/// batched prefetch, and counts the ones it still had to fetch singly.
struct PrefetchedSource {
    inner: FakeSource,
    cached: RefCell<BTreeMap<u64, BlockRef>>,
    singly: Cell<usize>,
}

impl LogSource for PrefetchedSource {
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        self.inner.logs(filters, from, to).await
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        if let Some(block) = self.cached.borrow().get(&number) {
            return Ok(block.clone());
        }
        self.singly.set(self.singly.get() + 1);
        self.inner.block(number).await
    }

    async fn prefetch_blocks(&self, from: u64, to: u64) -> Result<()> {
        for number in from..=to {
            let block = self.inner.block(number).await?;
            self.cached.borrow_mut().insert(number, block);
        }
        Ok(())
    }
}

#[tokio::test]
async fn prefetched_headers_archive_exactly_what_fetching_them_one_at_a_time_does() {
    let last = 1_000 + 2 * WINDOW_BLOCKS - 1;

    let mut written = Vec::new();
    let mut singly = Vec::new();
    for (name, prefetched) in [("one_at_a_time", false), ("prefetched", true)] {
        let root = temp_root(name);
        let settings = settings(&root, false);
        let venue = venue();
        let source = PrefetchedSource {
            inner: FakeSource { quiet: 0..0 },
            cached: RefCell::new(BTreeMap::new()),
            singly: Cell::new(0),
        };
        let mut engine = Engine::open(venue, &source, &settings, 1_000)
            .await
            .unwrap();
        if prefetched {
            engine
                .record_to(&source, &settings, &mut RecordingSink::default(), last)
                .await
                .unwrap();
        } else {
            // Drive the same run with the prefetch suppressed.
            engine
                .record_to(
                    &SinglyFetched(&source),
                    &settings,
                    &mut RecordingSink::default(),
                    last,
                )
                .await
                .unwrap();
        }
        engine.finish(&source, &settings).await.unwrap();
        written.push((files(&root, "incremental"), files(&root, "snapshot")));
        singly.push(source.singly.get());
        let _ = fs::remove_dir_all(&root);
    }

    println!(
        "single-header fetches: one_at_a_time={} prefetched={}",
        singly[0], singly[1]
    );
    assert_eq!(
        written[0], written[1],
        "prefetching changes nothing archived"
    );
    assert!(
        singly[1] * 10 < singly[0],
        "prefetch should remove nearly every single-header fetch: {} -> {}",
        singly[0],
        singly[1]
    );
}

/// Forwards everything but the prefetch, standing in for a source that cannot
/// batch.
struct SinglyFetched<'a>(&'a PrefetchedSource);

impl LogSource for SinglyFetched<'_> {
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        self.0.logs(filters, from, to).await
    }
    async fn block(&self, number: u64) -> Result<BlockRef> {
        self.0.block(number).await
    }
}
