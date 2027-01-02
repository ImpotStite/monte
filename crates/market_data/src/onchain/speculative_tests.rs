use super::*;
use crate::onchain::engine::EngineSettings;
use crate::onchain::{BlockOutput, DatasetSpec, Datasets, Seed, SeedTarget};
use apache_avro::{Codec, Schema, types::Value as AvroValue};
use monte_core::Side;
use monte_feed::TradeUpdate;
use serde_json::{Value as JsonValue, json};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    path::{Path, PathBuf},
    rc::Rc,
    sync::LazyLock,
};

const SECOND: i64 = 1_000_000_000;
/// A UTC-aligned window start; block 100 is stamped here, one block a second.
const T0_S: i64 = 1_789_999_200;
const START: u64 = 100;

static ROW: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(r#"{"type":"record","name":"Row","fields":[{"name":"block","type":"long"},{"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#)
        .unwrap()
});
static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Snap","fields":[{"name":"events","type":"long"},{"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#,
    )
    .unwrap()
});

fn timestamp_ns(block: u64) -> i64 {
    (T0_S + block as i64 - START as i64) * SECOND
}

fn canonical_hash(block: u64) -> String {
    format!("0x{block:x}")
}

fn log(block: u64, hash: &str, index: u64) -> RpcLog {
    RpcLog {
        address: None,
        topics: vec![],
        data: "0x".into(),
        block_number: format!("0x{block:x}"),
        transaction_index: "0x0".into(),
        log_index: format!("0x{index:x}"),
        transaction_hash: "0x00".into(),
        block_hash: Some(hash.to_owned()),
        block_timestamp: Some(format!("0x{:x}", timestamp_ns(block) / SECOND)),
        removed: None,
        received_timestamp_ns: None,
    }
}

/// The finalized chain: block `n` hashes to `0x<n>` and carries the number of
/// logs `events` gives it, none by default.
#[derive(Default)]
struct Chain {
    events: BTreeMap<u64, u64>,
}

impl LogSource for Chain {
    async fn logs(&self, _: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        Ok(self
            .events
            .range(from..=to)
            .flat_map(|(block, count)| {
                (0..*count).map(|index| log(*block, &canonical_hash(*block), index))
            })
            .collect())
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        Ok(BlockRef {
            number,
            hash: canonical_hash(number),
            timestamp_ns: timestamp_ns(number),
        })
    }
}

/// Counts every market's events; each event publishes a trade whose size is
/// the market's new count, and a "book snapshot" is a sell of the count.
struct Venue {
    markets: Vec<MarketKey>,
    /// Market dirs a test wants configured; empty leaves the list alone.
    desired: Rc<RefCell<Vec<String>>>,
}

fn key(dir: &str) -> MarketKey {
    MarketKey {
        dir: dir.into(),
        instrument: format!("FAKE.{}", dir.to_ascii_uppercase()),
        symbol: dir.to_ascii_uppercase(),
        definition: None,
    }
}

impl OnchainVenue for Venue {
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
    async fn seed(&self, _: &Path, _: SeedTarget<'_>) -> Result<Option<Seed<Self::State>>> {
        Ok(None)
    }
    fn apply_block(
        &mut self,
        state: &mut Self::State,
        block: &BlockRef,
        logs: &[RpcLog],
        _: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for _ in logs {
            for (index, market) in self.markets.iter().enumerate() {
                let count = state.entry(market.dir.clone()).or_default();
                *count += 1;
                let row =
                    AvroValue::Record(vec![("block".into(), AvroValue::Long(block.number as i64))]);
                output.rows.push((index, row));
                let trade =
                    TradeUpdate::new(block.timestamp_ns as u64, Side::Buy, 1.0, *count as f64);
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
        _: &BlockRef,
        _: i64,
    ) -> Result<Option<AvroValue>> {
        let events = state.get(&self.markets[market].dir).copied().unwrap_or(0);
        Ok(Some(AvroValue::Record(vec![(
            "events".into(),
            AvroValue::Long(events),
        )])))
    }
    fn live_snapshot(
        &self,
        state: &Self::State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let count = state.get(&self.markets[market].dir).copied().unwrap_or(0);
        let trade = TradeUpdate::new(timestamp_ns as u64, Side::Sell, 1.0, count as f64);
        let instrument = self.markets[market].instrument.clone();
        Some(MarketDataUpdate::trade_update(instrument, trade))
    }
    async fn poll_markets(&mut self, _: &mut Self::State, _: &BlockRef) -> Result<bool> {
        let desired = self.desired.borrow().clone();
        let current: Vec<String> = self.markets.iter().map(|key| key.dir.clone()).collect();
        if desired.is_empty() || desired == current {
            return Ok(false);
        }
        self.markets = desired.iter().map(|dir| key(dir)).collect();
        Ok(true)
    }
}

/// What a sink was sent, in order: `trade <market> <count>` for a block's
/// update, `snapshot <market> <count>` for a book snapshot, and `session` for
/// a new publisher session.
#[derive(Default)]
struct Sink {
    sent: Vec<String>,
    received: Vec<i64>,
}

impl LiveSink for Sink {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        market: &MarketKey,
        _: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        for update in updates {
            let trade = update
                .as_trade_update()
                .expect("the fake venue only trades");
            let kind = match trade.side {
                Side::Buy => "trade",
                Side::Sell => "snapshot",
            };
            self.sent
                .push(format!("{kind} {} {}", market.dir, trade.size));
        }
        self.received.push(received_ns);
    }

    fn new_session(&mut self) {
        self.sent.push("session".into());
    }
}

struct Harness {
    _root: TempRoot,
    root: PathBuf,
    chain: Chain,
    engine: Engine<Venue>,
    finalized: Sink,
    speculator: Speculator<Venue, Sink>,
    desired: Rc<RefCell<Vec<String>>>,
}

struct TempRoot(PathBuf);

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn settings(root: &Path) -> EngineSettings<'_> {
    EngineSettings {
        root,
        segment_ns: 900 * SECOND,
        snapshot_ns: 60 * SECOND,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow: true,
        write_in_background: false,
    }
}

impl Harness {
    /// An engine caught up through block `START` with two markets, and the
    /// proposed channel started on it.
    async fn new(name: &str, chain: Chain) -> Self {
        let root =
            std::env::temp_dir().join(format!("onchain_speculative_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let desired = Rc::new(RefCell::new(Vec::new()));
        let venue = Venue {
            markets: vec![key("a"), key("b")],
            desired: desired.clone(),
        };
        let settings = settings(&root);
        let mut engine = Engine::open(venue, &chain, &settings, START).await.unwrap();
        let mut finalized = Sink::default();
        engine
            .record_to(&chain, &settings, &mut finalized, START)
            .await
            .unwrap();
        engine.start_live(&mut finalized);
        let mut speculator = Speculator::new(Sink::default(), 60 * SECOND);
        speculator.start(&engine);
        Self {
            _root: TempRoot(root.clone()),
            root,
            chain,
            engine,
            finalized,
            speculator,
            desired,
        }
    }

    fn propose(&mut self, number: u64, hash: &str, parent: &str) {
        self.speculator.on_proposed(ProposedBlock {
            number,
            hash: hash.into(),
            parent_hash: parent.into(),
            timestamp_ns: timestamp_ns(number),
            logs_bloom: None,
        });
    }

    /// Fetch and apply the next proposal with `events` logs, as `follow`
    /// does once its receipts arrive. Panics if none extends the book.
    fn apply_next(&mut self, events: u64) -> ProposedBlock {
        let block = self
            .speculator
            .next_fetch()
            .expect("a proposal extends the book");
        let logs = (0..events)
            .map(|index| log(block.number, &block.hash, index))
            .collect();
        let generation = self.speculator.generation();
        self.speculator
            .apply_proposed(&mut self.engine, generation, block.clone(), logs);
        block
    }

    /// Record through finalized block `number`, as `follow` does.
    async fn finalize(&mut self, number: u64) {
        let settings = settings(&self.root);
        let mut tee = Tee::new(&mut self.finalized, self.speculator.base());
        self.engine
            .record_to(&self.chain, &settings, &mut tee, number)
            .await
            .unwrap();
        let forwarded = tee.into_forwarded();
        self.speculator
            .on_finalized(&self.engine, &self.chain, forwarded)
            .await
            .unwrap();
    }

    fn proposed_sent(&self) -> &[String] {
        &self.speculator.sink().sent
    }

    /// What the finalized channel sent after its starting snapshots.
    fn finalized_trades(&self) -> Vec<&str> {
        self.finalized
            .sent
            .iter()
            .filter(|sent| sent.starts_with("trade"))
            .map(String::as_str)
            .collect()
    }
}

fn chain(events: &[(u64, u64)]) -> Chain {
    Chain {
        events: events.iter().copied().collect(),
    }
}

const STARTED: [&str; 2] = ["snapshot a 0", "snapshot b 0"];

/// The usual case: a block goes out when proposed, and its finalization
/// publishes nothing more on the proposed channel. What the channel sends is
/// exactly what the finalized channel sends a block later.
#[tokio::test]
async fn a_proposed_block_goes_out_once_with_the_finalized_channels_updates() {
    let mut harness = Harness::new("usual", chain(&[(101, 1), (102, 2)])).await;
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    harness.apply_next(1);
    harness.propose(102, &canonical_hash(102), &canonical_hash(101));
    harness.apply_next(2);
    let proposed: Vec<String> = harness.proposed_sent().to_vec();
    assert_eq!(
        proposed,
        [
            &STARTED[..],
            &[
                "trade a 1",
                "trade b 1",
                "trade a 2",
                "trade a 3",
                "trade b 2",
                "trade b 3"
            ]
        ]
        .concat()
    );
    assert!(
        harness.finalized_trades().is_empty(),
        "nothing finalized yet"
    );

    harness.finalize(102).await;

    assert_eq!(harness.proposed_sent(), proposed, "nothing sent twice");
    assert_eq!(
        harness.finalized_trades(),
        proposed[STARTED.len()..],
        "both channels carry the same updates"
    );
}

/// A block whose proposal never arrived reaches the proposed channel from the
/// finalized path, and the channel carries on from the engine's book.
#[tokio::test]
async fn a_block_never_proposed_is_forwarded_from_the_finalized_path() {
    let mut harness = Harness::new("forwarded", chain(&[(101, 1), (102, 1)])).await;

    harness.finalize(101).await;
    assert_eq!(
        harness.proposed_sent(),
        [&STARTED[..], &["trade a 1", "trade b 1"]].concat()
    );

    harness.propose(102, &canonical_hash(102), &canonical_hash(101));
    harness.apply_next(1);
    harness.finalize(102).await;
    assert_eq!(
        harness.proposed_sent(),
        [
            &STARTED[..],
            &["trade a 1", "trade b 1", "trade a 2", "trade b 2"]
        ]
        .concat(),
        "102 applied on the forwarded book, and sent once"
    );
}

/// Receipts that never came in time leave the block to the finalized path.
#[tokio::test]
async fn a_proposal_given_up_on_is_forwarded_when_it_finalizes() {
    let mut harness = Harness::new("given_up", chain(&[(101, 1)])).await;
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    let block = harness.speculator.next_fetch().unwrap();
    harness.speculator.give_up(&block);
    assert_eq!(harness.speculator.next_fetch(), None);

    harness.finalize(101).await;

    assert_eq!(
        harness.proposed_sent(),
        [&STARTED[..], &["trade a 1", "trade b 1"]].concat()
    );
}

/// A proposal that arrives before its parent waits for it.
#[tokio::test]
async fn a_proposal_waits_for_its_parent() {
    let mut harness = Harness::new("parent", chain(&[])).await;
    harness.propose(102, &canonical_hash(102), &canonical_hash(101));
    assert_eq!(harness.speculator.next_fetch(), None);
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    assert_eq!(harness.apply_next(0).number, 101);
    assert_eq!(harness.apply_next(0).number, 102);
    assert_eq!(harness.speculator.next_fetch(), None);
}

/// A competing proposal at a height already applied is not applied over it;
/// if it is the one that finalizes, the resync takes care of it.
#[tokio::test]
async fn an_abandoned_proposal_resyncs_the_channel_on_a_new_session() {
    let mut harness = Harness::new("abandoned", chain(&[(102, 1)])).await;
    harness.propose(101, "0xabandoned", &canonical_hash(100));
    harness.apply_next(1);
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    harness.propose(102, &canonical_hash(102), &canonical_hash(101));
    assert_eq!(
        harness.speculator.next_fetch(),
        None,
        "102 builds on the block that will win, not the one applied"
    );

    let recording = crate::events::recording::Recording::start();
    harness.finalize(101).await;
    assert_eq!(
        recording.take_lost_books(),
        ["fake proposed block_abandoned"]
    );

    assert_eq!(
        harness.proposed_sent(),
        [
            &STARTED[..],
            &["trade a 1", "trade b 1"],
            &["session", "snapshot a 0", "snapshot b 0"],
        ]
        .concat(),
        "the abandoned block's trades went out; the snapshots on a new session undo its book"
    );
    // The winning chain carries on from the finalized book.
    harness.apply_next(1);
    assert_eq!(
        &harness.proposed_sent()[harness.proposed_sent().len() - 2..],
        ["trade a 1", "trade b 1"]
    );
}

/// Logs fetched with the filters from before a resync may miss a market added
/// since; they are dropped, and the proposal fetched again.
#[tokio::test]
async fn logs_fetched_before_a_resync_are_not_applied() {
    let mut harness = Harness::new("generation", chain(&[])).await;
    harness.propose(101, "0xabandoned", &canonical_hash(100));
    harness.apply_next(0);
    harness.propose(102, &canonical_hash(102), &canonical_hash(101));
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    let stale_generation = harness.speculator.generation();
    harness.finalize(101).await;
    let sent = harness.proposed_sent().len();

    let block = harness.speculator.next_fetch().unwrap();
    assert_eq!(block.number, 102);
    let logs = vec![log(102, &block.hash, 0)];
    harness
        .speculator
        .apply_proposed(&mut harness.engine, stale_generation, block.clone(), logs);

    assert_eq!(harness.proposed_sent().len(), sent, "nothing applied");
    assert_eq!(
        harness.speculator.next_fetch(),
        Some(block),
        "still to fetch"
    );
}

#[tokio::test]
async fn a_market_list_change_resyncs_the_channel() {
    let mut harness = Harness::new("markets", chain(&[])).await;
    *harness.desired.borrow_mut() = vec!["a".into(), "b".into(), "c".into()];

    let recording = crate::events::recording::Recording::start();
    harness.finalize(101).await;
    assert!(recording.take_lost_books().is_empty());

    assert_eq!(
        &harness.proposed_sent()[STARTED.len()..],
        ["session", "snapshot a 0", "snapshot b 0", "snapshot c 0"]
    );
}

/// A consumer that subscribes partway through seeds from these.
#[tokio::test]
async fn every_market_is_snapshotted_once_a_minute() {
    let mut harness = Harness::new("minute", chain(&[])).await;
    let mut parent = canonical_hash(START);
    for number in START + 1..=START + 61 {
        harness.propose(number, &canonical_hash(number), &parent);
        harness.apply_next(0);
        parent = canonical_hash(number);
    }
    assert_eq!(
        harness.proposed_sent(),
        [&STARTED[..], &STARTED[..]].concat(),
        "one more round, as the block 60 s on is applied"
    );
}

/// Forwarded packets keep the order and receive time the finalized path gave
/// them, never stepping back from what the channel last sent.
#[tokio::test]
async fn forwarded_packets_never_step_back_in_receive_time() {
    let mut harness = Harness::new("received", chain(&[(102, 1)])).await;
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    harness.apply_next(0);
    harness.finalize(102).await;
    let received = &harness.speculator.sink().received;
    assert!(
        received.windows(2).all(|pair| pair[0] < pair[1]),
        "{received:?}"
    );
}

/// Receipts can look complete and not be: a missing receipt whose logs repeat
/// another's addresses and topics leaves the bloom unchanged. The finalized
/// path's updates for the block show it, and the channel resyncs.
#[tokio::test]
async fn a_proposal_applied_from_incomplete_receipts_resyncs_when_it_finalizes() {
    let mut harness = Harness::new("incomplete", chain(&[(101, 2)])).await;
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    harness.apply_next(1);

    let recording = crate::events::recording::Recording::start();
    harness.finalize(101).await;
    assert_eq!(
        recording.take_lost_books(),
        ["fake proposed snapshot_mismatch"]
    );

    assert_eq!(
        harness.proposed_sent(),
        [
            &STARTED[..],
            &["trade a 1", "trade b 1"],
            &["session", "snapshot a 2", "snapshot b 2"],
        ]
        .concat()
    );
}

#[tokio::test]
async fn an_explicit_abandonment_resyncs_an_applied_proposal_and_drops_pending_ones() {
    let mut harness = Harness::new("explicit_abandoned", chain(&[(101, 1)])).await;
    harness.propose(101, "0xabandoned", &canonical_hash(100));
    harness.apply_next(1);
    harness.propose(101, &canonical_hash(101), &canonical_hash(100));
    harness.propose(102, "0xpending_bad", &canonical_hash(101));

    // Dropping an unapplied pending proposal does not resync.
    harness
        .speculator
        .on_abandoned(&harness.engine, 102, "0xpending_bad");
    assert_eq!(
        harness.proposed_sent(),
        [&STARTED[..], &["trade a 1", "trade b 1"]].concat()
    );

    // Abandoning an applied proposal immediately resyncs to the finalized base,
    // leaving the winning pending proposal ready to apply.
    let recording = crate::events::recording::Recording::start();
    harness
        .speculator
        .on_abandoned(&harness.engine, 101, "0xabandoned");
    assert_eq!(
        recording.take_lost_books(),
        ["fake proposed block_abandoned"]
    );
    assert_eq!(
        harness.proposed_sent(),
        [
            &STARTED[..],
            &["trade a 1", "trade b 1"],
            &["session", "snapshot a 0", "snapshot b 0"],
        ]
        .concat()
    );
    assert_eq!(
        harness.speculator.next_fetch().map(|b| b.hash),
        Some(canonical_hash(101))
    );
    harness.apply_next(1);
    harness.finalize(101).await;
    assert_eq!(
        harness.proposed_sent(),
        [
            &STARTED[..],
            &["trade a 1", "trade b 1"],
            &["session", "snapshot a 0", "snapshot b 0"],
            &["trade a 1", "trade b 1"],
        ]
        .concat(),
        "winning proposal applied once and confirmed on finalize"
    );
}

#[tokio::test]
async fn on_proposed_and_give_up_compare_hashes_case_insensitively() {
    let mut harness = Harness::new("case_insensitive_pending", chain(&[(101, 1)])).await;
    let lower = "0x0000000000000000000000000000000000000000000000000000000000000abc";
    let upper = "0x0000000000000000000000000000000000000000000000000000000000000ABC";
    harness.propose(101, lower, &canonical_hash(100));
    harness.propose(101, upper, &canonical_hash(100));
    let mut next = harness.speculator.next_fetch().expect("pending proposal");
    next.hash = upper.to_owned();
    harness.speculator.give_up(&next);
    assert!(
        harness.speculator.next_fetch().is_none(),
        "duplicate mixed-case proposal must be deduplicated and removed by give_up"
    );
}
