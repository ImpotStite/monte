//! A fake Sui chain and a toy venue on it, for running the recorder end to
//! end in a test with no network.
//!
//! The chain finalizes two checkpoints every 500 ms, both stamped the same
//! millisecond, as consecutive checkpoints of one consensus commit are. Every
//! fifth checkpoint carries one of the toy venue's `Trade` events behind an
//! unrelated event the venue's filter must drop, and every fiftieth also a
//! `Sweep` event that lists three fills, each its own row.
use super::source::{CheckpointSource, CheckpointStream};
use super::{CheckpointOutput, CheckpointRef, EventFilter, SuiVenue};
use crate::onchain::{DatasetSpec, Datasets, HeldMarkets, MarketKey, Seed, SeedBlock};
use anyhow::{Result, bail, ensure};
use apache_avro::{Reader, Schema, types::Value as AvroValue};
use monte_core::Side;
use monte_engine::MarketDataUpdate;
use monte_feed::TradeUpdate;
use monte_venues::sui::chain::{ChainEvent, CheckpointEvents};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::LazyLock;

pub(crate) const SECOND: i64 = 1_000_000_000;
/// A UTC-aligned window start (seconds); checkpoint [`FIRST`] is its first.
pub(crate) const W0_S: i64 = 1_789_999_200;
pub(crate) const FIRST: u64 = 1_000;
/// Checkpoints per 900 s window: two every 500 ms.
pub(crate) const WINDOW_CHECKPOINTS: u64 = 3_600;

/// The module whose events the toy venue reads.
pub(crate) const TOY_EVENTS: &str = "0x70::events::";

pub(crate) fn timestamp_ms(sequence: u64) -> i64 {
    W0_S * 1_000 + (sequence as i64 - FIRST as i64).div_euclid(2) * 500
}

pub(crate) fn timestamp_ns(sequence: u64) -> i64 {
    timestamp_ms(sequence) * 1_000_000
}

pub(crate) fn digest(sequence: u64) -> String {
    format!("digest-{sequence}")
}

/// One checkpoint of the fake chain, routing the toy venue's events across
/// `markets` markets. An event's contents are `[market, rows]`.
pub(crate) fn checkpoint(sequence: u64, markets: u64) -> CheckpointEvents {
    let mut events = Vec::new();
    let mut emit = |event_type: &str, contents: Vec<u8>| {
        let position = events.len() as u64;
        events.push(ChainEvent {
            transaction_digest: format!("tx-{sequence}-{position}"),
            transaction_index: position,
            event_index: position,
            event_type: event_type.to_owned(),
            contents,
        });
    };
    if sequence.is_multiple_of(5) {
        emit("0x2::coin::CoinCreated<0x2::sui::SUI>", vec![9, 9]);
        let market = (sequence / 5) % markets;
        emit(&format!("{TOY_EVENTS}Trade"), vec![market as u8, 1]);
    }
    if sequence.is_multiple_of(50) {
        let market = (sequence / 50) % markets;
        emit(&format!("{TOY_EVENTS}Sweep"), vec![market as u8, 3]);
    }
    CheckpointEvents {
        sequence,
        digest: digest(sequence),
        timestamp_ms: timestamp_ms(sequence) as u64,
        events,
    }
}

/// What a fake subscription does next.
#[derive(Clone)]
pub(crate) enum Frame {
    /// Deliver these checkpoints, in order.
    Range(std::ops::RangeInclusive<u64>),
    /// Fail, as a dropped connection does.
    Fail(&'static str),
    /// Deliver nothing more, without ending.
    Hang,
    /// Ask the run to stop, then deliver nothing more.
    Stop(Rc<tokio::sync::Notify>),
    /// Deliver nothing until this checkpoint has been fetched by number: the
    /// chain moving on while the recorder backfills underneath the
    /// subscription.
    After(u64),
}

/// Every sequence number a [`FakeChain`] served by number, in request order,
/// and a signal each time it serves one.
#[derive(Default)]
pub(crate) struct FetchLog {
    sequences: RefCell<Vec<u64>>,
    served: tokio::sync::Notify,
}

impl FetchLog {
    pub(crate) fn borrow(&self) -> std::cell::Ref<'_, Vec<u64>> {
        self.sequences.borrow()
    }

    fn push(&self, sequence: u64) {
        self.sequences.borrow_mut().push(sequence);
        self.served.notify_waiters();
    }

    /// Wait until `sequence` has been served.
    async fn served(&self, sequence: u64) {
        // Single-threaded: nothing runs between the check and the wait's
        // first poll, which registers it, so no signal is missed.
        while !self.sequences.borrow().contains(&sequence) {
            self.served.notified().await;
        }
    }
}

/// A node serving the fake chain: any checkpoint up to `have` by sequence
/// number, and a subscription that plays `frames` and then ends.
pub(crate) struct FakeChain {
    pub markets: u64,
    /// What the node reports as its newest checkpoint.
    pub head: Cell<u64>,
    /// The newest checkpoint it serves by number.
    pub have: Cell<u64>,
    pub frames: RefCell<Vec<Frame>>,
    pub in_flight: usize,
    /// Every sequence number fetched by number, in the order served.
    pub fetched: Rc<FetchLog>,
    /// From this checkpoint on, every checkpoint is stamped this many
    /// milliseconds later than [`timestamp_ms`] says: the chain paused.
    pub jump: Cell<Option<(u64, i64)>>,
    running: Cell<usize>,
    /// The most requests ever in flight at once.
    pub peak: Cell<usize>,
}

impl FakeChain {
    pub(crate) fn new(markets: u64) -> Self {
        Self {
            markets,
            head: Cell::new(0),
            have: Cell::new(u64::MAX),
            frames: RefCell::new(Vec::new()),
            in_flight: 1,
            fetched: Rc::new(FetchLog::default()),
            jump: Cell::new(None),
            running: Cell::new(0),
            peak: Cell::new(0),
        }
    }

    pub(crate) fn with_frames(self, frames: Vec<Frame>) -> Self {
        *self.frames.borrow_mut() = frames;
        self
    }

    /// Checkpoint `sequence` as this node serves it.
    pub(crate) fn serve(&self, sequence: u64) -> CheckpointEvents {
        jumped(checkpoint(sequence, self.markets), self.jump.get())
    }
}

fn jumped(mut checkpoint: CheckpointEvents, jump: Option<(u64, i64)>) -> CheckpointEvents {
    if let Some((from, ms)) = jump
        && checkpoint.sequence >= from
    {
        checkpoint.timestamp_ms = (checkpoint.timestamp_ms as i64 + ms) as u64;
    }
    checkpoint
}

impl CheckpointSource for FakeChain {
    type Stream = FakeStream;

    async fn latest_sequence(&self) -> Result<u64> {
        Ok(self.head.get())
    }

    async fn checkpoint(&self, sequence: u64) -> Result<CheckpointEvents> {
        ensure!(
            sequence <= self.have.get(),
            "checkpoint {sequence} not found"
        );
        self.running.set(self.running.get() + 1);
        self.peak.set(self.peak.get().max(self.running.get()));
        // Answers land out of order: an even checkpoint takes longer.
        for _ in 0..(1 + (sequence + 1) % 2) {
            tokio::task::yield_now().await;
        }
        self.running.set(self.running.get() - 1);
        self.fetched.push(sequence);
        Ok(self.serve(sequence))
    }

    fn in_flight(&self) -> usize {
        self.in_flight
    }

    async fn subscribe(&self) -> Result<FakeStream> {
        Ok(FakeStream {
            markets: self.markets,
            jump: self.jump.get(),
            fetched: self.fetched.clone(),
            frames: self.frames.borrow().iter().cloned().collect(),
        })
    }
}

pub(crate) struct FakeStream {
    markets: u64,
    jump: Option<(u64, i64)>,
    fetched: Rc<FetchLog>,
    frames: VecDeque<Frame>,
}

impl CheckpointStream for FakeStream {
    /// Cancel-safe, as a gRPC stream's is: a frame leaves the queue only in
    /// the poll that returns it.
    async fn next(&mut self) -> Result<Option<CheckpointEvents>> {
        loop {
            match self.frames.front_mut() {
                None => return Ok(None),
                Some(Frame::Range(range)) => match range.next() {
                    Some(sequence) => {
                        let checkpoint = checkpoint(sequence, self.markets);
                        return Ok(Some(jumped(checkpoint, self.jump)));
                    }
                    None => {
                        self.frames.pop_front();
                    }
                },
                Some(Frame::Fail(reason)) => bail!("{reason}"),
                Some(Frame::Hang) => std::future::pending::<()>().await,
                Some(Frame::Stop(stop)) => {
                    stop.notify_one();
                    std::future::pending::<()>().await
                }
                Some(Frame::After(sequence)) => {
                    let sequence = *sequence;
                    self.fetched.served(sequence).await;
                    self.frames.pop_front();
                }
            }
        }
    }
}

pub(crate) static ROW: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Row","fields":[
            {"name":"timestampNs","type":"long"},
            {"name":"fill","type":"long"},
            {"name":"checkpoint","type":"long"},
            {"name":"eventIndex","type":"long"},
            {"name":"eventSubIndex","type":"long"},
            {"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#,
    )
    .unwrap()
});
pub(crate) static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Snap","fields":[
            {"name":"timestampNs","type":"long"},
            {"name":"snapshotCheckpoint","type":"long"},
            {"name":"snapshotCheckpointDigest","type":"string"},
            {"name":"fills","type":"long"},
            {"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#,
    )
    .unwrap()
});

pub(crate) fn market_key(dir: &str) -> MarketKey {
    MarketKey {
        dir: dir.into(),
        instrument: format!("TOY.{}", dir.to_ascii_uppercase()),
        symbol: dir.to_ascii_uppercase(),
        definition: Some(format!(r#"{{"market":"{dir}"}}"#)),
    }
}

/// Counts fills per market: a market's book is how many it has seen, and
/// each row records the count it brought the market to, so a fill applied
/// twice or not at all changes every row after it.
pub(crate) struct ToyVenue {
    pub markets: Vec<MarketKey>,
    /// Give every row of an event position 0, as a venue that forgot a
    /// multi-row event's positions would.
    pub forget_positions: bool,
    /// Sequence number of each `verify` call, shared across restarts.
    pub verified: Rc<RefCell<Vec<u64>>>,
    /// Every checkpoint `apply_checkpoint` saw, with how many events.
    pub applied: Rc<RefCell<Vec<(u64, usize)>>>,
}

pub(crate) fn venue(dirs: &[&str]) -> ToyVenue {
    ToyVenue {
        markets: dirs.iter().map(|dir| market_key(dir)).collect(),
        forget_positions: false,
        verified: Rc::new(RefCell::new(Vec::new())),
        applied: Rc::new(RefCell::new(Vec::new())),
    }
}

impl SuiVenue for ToyVenue {
    /// Fills applied, by market dir; a market with none is absent.
    type State = BTreeMap<String, i64>;

    fn exchange(&self) -> &'static str {
        "TOY"
    }
    fn market_type(&self) -> &'static str {
        "perp"
    }
    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "toy",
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
    fn event_filter(&self) -> EventFilter {
        EventFilter::prefixes([TOY_EVENTS])
    }
    fn empty_state(&self) -> Self::State {
        BTreeMap::new()
    }

    /// Recover each market's fill count from its own newest archived
    /// snapshot at or before the target, the way a venue with no on-chain
    /// book does, so a market whose last window is missing pulls the resume
    /// back to it while the others are held.
    async fn seed(
        &self,
        root: &Path,
        at: Option<&CheckpointRef>,
    ) -> Result<Option<Seed<Self::State>>> {
        let target_ns = at.map_or(i64::MAX, |at| at.timestamp_ns);
        let mut state = BTreeMap::new();
        let mut checkpoints = Vec::new();
        for market in &self.markets {
            let mut newest: Option<(i64, u64, i64)> = None;
            for row in market_rows(root, "snapshot", &market.dir) {
                let AvroValue::Record(fields) = row else {
                    continue;
                };
                let long = |index: usize| match &fields[index].1 {
                    AvroValue::Long(value) => *value,
                    _ => 0,
                };
                let (stamp, checkpoint, fills) = (long(0), long(1) as u64, long(3));
                if stamp <= target_ns && newest.is_none_or(|(seen, ..)| stamp >= seen) {
                    newest = Some((stamp, checkpoint, fills));
                }
            }
            checkpoints.push(newest.map(|(_, checkpoint, fills)| {
                state.insert(market.dir.clone(), fills);
                SeedBlock::At(checkpoint)
            }));
        }
        Ok(Seed::per_market(state, &checkpoints))
    }

    fn apply_checkpoint(
        &mut self,
        state: &mut Self::State,
        checkpoint: &CheckpointRef,
        events: &[ChainEvent],
        held: &HeldMarkets,
    ) -> Result<CheckpointOutput> {
        self.applied
            .borrow_mut()
            .push((checkpoint.sequence, events.len()));
        let mut output = CheckpointOutput::default();
        for event in events {
            ensure!(
                event.event_type.starts_with(TOY_EVENTS),
                "the filter let {} through",
                event.event_type
            );
            let (market, rows) = (usize::from(event.contents[0]), event.contents[1]);
            if market >= self.markets.len() || held.contains(market) {
                continue;
            }
            let key = &self.markets[market];
            for position in 0..u32::from(rows) {
                let fills = state.entry(key.dir.clone()).or_default();
                *fills += 1;
                let row = AvroValue::Record(vec![
                    (
                        "timestampNs".into(),
                        AvroValue::Long(checkpoint.timestamp_ns),
                    ),
                    ("fill".into(), AvroValue::Long(*fills)),
                ]);
                let position = match self.forget_positions {
                    true => 0,
                    false => position,
                };
                output.row(market, event, position, row);
                let trade = TradeUpdate::new(
                    checkpoint.timestamp_ns as u64,
                    Side::Buy,
                    1.0,
                    *fills as f64,
                );
                output.live.push((
                    market,
                    MarketDataUpdate::trade_update(key.instrument.clone(), trade),
                ));
            }
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &Self::State,
        market: usize,
        at: &CheckpointRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        let fills = state.get(&self.markets[market].dir).copied().unwrap_or(0);
        Ok(Some(AvroValue::Record(vec![
            ("timestampNs".into(), AvroValue::Long(timestamp_ns)),
            (
                "snapshotCheckpoint".into(),
                AvroValue::Long(at.sequence as i64),
            ),
            (
                "snapshotCheckpointDigest".into(),
                AvroValue::String(at.digest.clone()),
            ),
            ("fills".into(), AvroValue::Long(fills)),
        ])))
    }

    fn live_snapshot(
        &self,
        _state: &Self::State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        // A zero-size sell stands in for a book snapshot, so a test can tell
        // it apart from the buys `apply_checkpoint` emits.
        let trade = TradeUpdate::new(timestamp_ns as u64, Side::Sell, 0.0, 0.0);
        let instrument = self.markets[market].instrument.clone();
        Some(MarketDataUpdate::trade_update(instrument, trade))
    }

    async fn verify(&self, _state: &mut Self::State, at: &CheckpointRef) -> Result<()> {
        self.verified.borrow_mut().push(at.sequence);
        Ok(())
    }
}

pub(crate) fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("sui_onchain_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    root
}

/// The window files under `dir`, in name order.
fn window_files(dir: PathBuf) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut dirs = vec![dir];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            match path.is_dir() {
                true => dirs.push(path),
                false => found.push(path),
            }
        }
    }
    found.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    found
}

fn name(path: &Path) -> String {
    path.file_name().unwrap().to_string_lossy().into_owned()
}

fn rows(path: &Path) -> Vec<AvroValue> {
    Reader::new(fs::File::open(path).unwrap())
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// One market's `dataset` files as (name, rows), in name order.
pub(crate) fn market_files(
    root: &Path,
    dataset: &str,
    market: &str,
) -> Vec<(String, Vec<AvroValue>)> {
    window_files(root.join("toy").join(dataset).join(market))
        .iter()
        .map(|path| (name(path), rows(path)))
        .collect()
}

/// Every row of one market's `dataset` files, in file order.
pub(crate) fn market_rows(root: &Path, dataset: &str, market: &str) -> Vec<AvroValue> {
    market_files(root, dataset, market)
        .into_iter()
        .flat_map(|(_, rows)| rows)
        .collect()
}

/// One market's `dataset` file paths, in name order.
pub(crate) fn market_paths(root: &Path, dataset: &str, market: &str) -> Vec<PathBuf> {
    window_files(root.join("toy").join(dataset).join(market))
}

/// The header metadata of the window file at `path`.
pub(crate) fn header(path: &Path) -> BTreeMap<String, String> {
    let reader = Reader::new(fs::File::open(path).unwrap()).unwrap();
    reader
        .user_metadata()
        .iter()
        .map(|(key, value)| (key.clone(), String::from_utf8(value.clone()).unwrap()))
        .collect()
}
