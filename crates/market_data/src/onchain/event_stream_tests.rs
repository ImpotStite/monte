use super::*;
use crate::onchain::engine::EngineSettings;
use crate::onchain::{BlockOutput, DatasetSpec, Datasets, HeldMarkets, MarketKey, Seed};
use apache_avro::{Codec, Reader, Schema, types::Value as AvroValue};
use monte_core::Side;
use monte_engine::MarketDataUpdate;
use monte_feed::TradeUpdate;
use serde_json::json;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    path::{Path, PathBuf},
    rc::Rc,
    sync::LazyLock,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

const T0_S: i64 = 1_789_999_200;
const START: u64 = 100;
const MARKET_A_ADDR: &str = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const MARKET_B_ADDR: &str = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const NOISE_ADDR: &str = "0xcccccccccccccccccccccccccccccccccccccccc";
const TRADE_TOPIC: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
const OTHER_TOPIC: &str = "0x2222222222222222222222222222222222222222222222222222222222222222";

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

static ROW_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Row","fields":[
            {"name":"block","type":"long"},
            {"name":"logIndex","type":"long"},
            {"name":"receivedTimestampNs","type":["null","long"],"default":null}
        ]}"#,
    )
    .unwrap()
});

static SNAPSHOT_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Snap","fields":[
            {"name":"block","type":"long"},
            {"name":"events","type":"long"}
        ]}"#,
    )
    .unwrap()
});

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "monte_event_stream_{prefix}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn canonical_hash(block: u64) -> String {
    format!("0x{block:064x}")
}

/// Block 100 sits at `T0_S + 56s`, 1 second per block, so block 104 lands on
/// `T0_S + 60s` and closes the `[T0_S, T0_S + 60s)` segment window.
fn block_ts_s(block: u64) -> i64 {
    T0_S + 56 + (block as i64 - START as i64)
}

fn block_ts_ns(block: u64) -> i64 {
    block_ts_s(block) * SECOND_NS
}

fn make_rpc_log(
    block: u64,
    block_hash: Option<&str>,
    address: &str,
    topics: &[&str],
    tx_idx: u64,
    log_idx: u64,
    removed: Option<bool>,
) -> RpcLog {
    RpcLog {
        address: Some(address.to_owned()),
        topics: topics.iter().map(|t| (*t).to_owned()).collect(),
        data: "0x".into(),
        block_number: format!("0x{block:x}"),
        transaction_index: format!("0x{tx_idx:x}"),
        log_index: format!("0x{log_idx:x}"),
        transaction_hash: format!("0x{tx_idx:064x}"),
        block_hash: block_hash.map(str::to_owned),
        block_timestamp: None,
        removed,
        received_timestamp_ns: None,
    }
}

fn rpc_log_json(
    block: u64,
    block_hash: Option<&str>,
    address: &str,
    topics: &[&str],
    tx_idx: u64,
    log_idx: u64,
    removed: Option<bool>,
) -> JsonValue {
    let mut obj = json!({
        "address": address,
        "topics": topics,
        "data": "0x",
        "blockNumber": format!("0x{block:x}"),
        "transactionIndex": format!("0x{tx_idx:x}"),
        "logIndex": format!("0x{log_idx:x}"),
        "transactionHash": format!("0x{tx_idx:064x}"),
    });
    if let Some(hash) = block_hash {
        obj["blockHash"] = json!(hash);
    }
    if let Some(removed) = removed {
        obj["removed"] = json!(removed);
    }
    obj
}

fn market_key(dir: &str, symbol: &str) -> MarketKey {
    MarketKey {
        dir: dir.to_owned(),
        instrument: format!("FAKE.{symbol}"),
        symbol: symbol.to_owned(),
        definition: None,
    }
}

/// Fake venue with two address+topic-filtered markets so tests exercise real
/// local Ethereum log filtering as well as book/archive/live outputs.
struct FilteredVenue {
    markets: Vec<MarketKey>,
}

impl FilteredVenue {
    fn new() -> Self {
        Self {
            markets: vec![
                market_key(MARKET_A_ADDR, "MARKET_A"),
                market_key(MARKET_B_ADDR, "MARKET_B"),
            ],
        }
    }
}

impl OnchainVenue for FilteredVenue {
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
                schema: &ROW_SCHEMA,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &SNAPSHOT_SCHEMA,
            },
        }
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    fn log_filters(&self) -> Vec<JsonValue> {
        vec![json!({
            "address": [MARKET_A_ADDR, MARKET_B_ADDR],
            "topics": [[TRADE_TOPIC]],
        })]
    }

    fn empty_state(&self) -> Self::State {
        BTreeMap::new()
    }

    async fn seed(&self, _: &Path, _: Option<&BlockRef>) -> Result<Option<Seed<Self::State>>> {
        Ok(None)
    }

    fn apply_block(
        &mut self,
        state: &mut Self::State,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for log in logs {
            let Some(address) = log.address.as_deref() else {
                continue;
            };
            let Some((index, market)) = self
                .markets
                .iter()
                .enumerate()
                .find(|(_, key)| key.dir.eq_ignore_ascii_case(address))
            else {
                continue;
            };
            if held.contains(index) {
                continue;
            }
            let log_index = parse_hex_u64(&log.log_index).unwrap_or(0) as i64;
            let count = state.entry(market.dir.clone()).or_default();
            *count += 1;
            let row = AvroValue::Record(vec![
                ("block".into(), AvroValue::Long(block.number as i64)),
                ("logIndex".into(), AvroValue::Long(log_index)),
            ]);
            output.rows.push((index, row));
            let trade = TradeUpdate::new(
                block.timestamp_ns as u64,
                Side::Buy,
                log_index as f64,
                *count as f64,
            );
            output.live.push((
                index,
                MarketDataUpdate::trade_update(market.instrument.clone(), trade),
            ));
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &Self::State,
        market: usize,
        at: &BlockRef,
        _: i64,
    ) -> Result<Option<AvroValue>> {
        let events = state.get(&self.markets[market].dir).copied().unwrap_or(0);
        Ok(Some(AvroValue::Record(vec![
            ("block".into(), AvroValue::Long(at.number as i64)),
            ("events".into(), AvroValue::Long(events)),
        ])))
    }

    fn live_snapshot(
        &self,
        state: &Self::State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let count = state.get(&self.markets[market].dir).copied().unwrap_or(0);
        let trade = TradeUpdate::new(timestamp_ns as u64, Side::Sell, 0.0, count as f64);
        Some(MarketDataUpdate::trade_update(
            self.markets[market].instrument.clone(),
            trade,
        ))
    }
}

/// Fallback [`LogSource`] recording every call it receives so tests can assert
/// zero RPC fetches for pushed blocks and exact gap-only fetches for skipped
/// blocks.
#[derive(Default)]
struct CountingLogSource {
    block_logs: BTreeMap<u64, Vec<RpcLog>>,
    block_hash_overrides: BTreeMap<u64, String>,
    failing_blocks: HashSet<u64>,
    logs_calls: RefCell<Vec<(u64, u64)>>,
    block_calls: RefCell<Vec<u64>>,
    prefetch_calls: RefCell<Vec<(u64, u64)>>,
    proposed_calls: RefCell<Vec<u64>>,
}

impl CountingLogSource {
    fn reset_counts(&self) {
        self.logs_calls.borrow_mut().clear();
        self.block_calls.borrow_mut().clear();
        self.prefetch_calls.borrow_mut().clear();
        self.proposed_calls.borrow_mut().clear();
    }
}

impl LogSource for CountingLogSource {
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        self.logs_calls.borrow_mut().push((from, to));
        let mut collected = Vec::new();
        for (_, logs) in self.block_logs.range(from..=to) {
            collected.extend(filter_logs(logs, filters));
        }
        Ok(collected)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        self.block_calls.borrow_mut().push(number);
        if self.failing_blocks.contains(&number) {
            bail!("Block requested not found: {number}");
        }
        let hash = self
            .block_hash_overrides
            .get(&number)
            .cloned()
            .unwrap_or_else(|| canonical_hash(number));
        Ok(BlockRef {
            number,
            hash,
            timestamp_ns: block_ts_ns(number),
        })
    }

    async fn prefetch_blocks(&self, from: u64, to: u64) -> Result<()> {
        self.prefetch_calls.borrow_mut().push((from, to));
        Ok(())
    }

    async fn proposed_logs(
        &self,
        _: &[JsonValue],
        block: &ProposedBlock,
    ) -> Result<Option<Vec<RpcLog>>> {
        self.proposed_calls.borrow_mut().push(block.number);
        Ok(None)
    }
}

#[derive(Clone, Default)]
struct RecordingSink {
    events: Rc<RefCell<Vec<String>>>,
}

impl RecordingSink {
    fn take(&self) -> Vec<String> {
        self.events.borrow().clone()
    }
}

impl LiveSink for RecordingSink {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        market: &MarketKey,
        _: i64,
        _: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        let mut out = self.events.borrow_mut();
        for update in updates {
            let trade = update.as_trade_update().expect("fake venue emits trades");
            match trade.side {
                Side::Buy => out.push(format!(
                    "trade {} log={} count={}",
                    market.symbol, trade.price as i64, trade.size as i64
                )),
                Side::Sell => out.push(format!(
                    "snapshot {} count={}",
                    market.symbol, trade.size as i64
                )),
            }
        }
    }

    fn new_session(&mut self) {
        self.events.borrow_mut().push("session".to_owned());
    }
}

fn read_avro_rows(dir: &Path) -> Vec<AvroValue> {
    let mut files = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "avro") {
                out.push(path);
            }
        }
    }
    walk(dir, &mut files);
    files.sort();
    let mut rows = Vec::new();
    for file in files {
        let bytes = std::fs::read(&file).unwrap();
        let reader = Reader::new(&bytes[..]).unwrap();
        for row in reader {
            rows.push(row.unwrap());
        }
    }
    rows
}

fn engine_settings(root: &Path) -> EngineSettings<'_> {
    EngineSettings {
        root,
        segment_ns: 60 * SECOND_NS,
        snapshot_ns: 60 * SECOND_NS,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow: true,
        write_in_background: false,
    }
}

#[test]
fn endpoint_parsing_accepts_tcp_bare_and_unix_and_rejects_invalid() {
    assert_eq!(
        EventStreamEndpoint::parse("tcp://127.0.0.1:7172").unwrap(),
        EventStreamEndpoint::Tcp("127.0.0.1:7172".into())
    );
    assert_eq!(
        EventStreamEndpoint::parse("127.0.0.1:7172").unwrap(),
        EventStreamEndpoint::Tcp("127.0.0.1:7172".into())
    );
    assert_eq!(
        EventStreamEndpoint::parse("tcp://[::1]:7172").unwrap(),
        EventStreamEndpoint::Tcp("[::1]:7172".into())
    );
    assert_eq!(
        EventStreamEndpoint::parse("[::1]:7172").unwrap(),
        EventStreamEndpoint::Tcp("[::1]:7172".into())
    );
    assert_eq!(
        EventStreamEndpoint::parse("unix:///run/monad-exec.sock").unwrap(),
        EventStreamEndpoint::Unix(PathBuf::from("/run/monad-exec.sock"))
    );
    assert_eq!(
        EventStreamEndpoint::parse("unix://./local.sock").unwrap(),
        EventStreamEndpoint::Unix(PathBuf::from("./local.sock"))
    );

    for bad in [
        "",
        "   ",
        "http://127.0.0.1:7172",
        "ws://127.0.0.1:7172",
        "tcp://",
        "tcp://127.0.0.1",
        "tcp://127.0.0.1:0",
        "tcp://127.0.0.1:abc",
        "tcp://127.0.0.1:7172/path",
        "tcp://::1:7172",
        "tcp://[]:7172",
        "unix://",
    ] {
        assert!(
            EventStreamEndpoint::parse(bad).is_err(),
            "expected {bad:?} to be rejected"
        );
    }
}

#[test]
fn wire_parsing_handles_all_variants_hex_quantities_and_timestamp_sec() {
    let proposed = parse_wire_frame(
        &json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": "0x65",
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_sec": "0x6553f100",
            "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 2, None)],
        })
        .to_string(),
    )
    .unwrap();
    match proposed {
        ChainEvent::ProposedBlock {
            block,
            logs,
            logs_complete,
        } => {
            assert_eq!(block.number, 101);
            assert_eq!(block.hash, canonical_hash(101));
            assert_eq!(block.parent_hash, canonical_hash(100));
            assert_eq!(block.timestamp_ns, 0x6553_f100_i64 * SECOND_NS);
            assert_eq!(logs.len(), 1);
            assert_eq!(
                logs[0].block_hash.as_deref(),
                Some(canonical_hash(101).as_str())
            );
            assert!(logs_complete);
        }
        other => panic!("unexpected event: {other:?}"),
    }

    let finalized = parse_wire_frame(
        &json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 102,
            "block_hash": canonical_hash(102),
            "parent_hash": canonical_hash(101),
            "timestamp_ns": 1_700_000_000_400_000_000_u64,
            "timestamp_sec": 1_700_000_000_u64,
            "logs": [],
        })
        .to_string(),
    )
    .unwrap();
    match finalized {
        ChainEvent::FinalizedBlock {
            block,
            parent_hash,
            logs,
            logs_complete,
        } => {
            assert_eq!(block.number, 102);
            assert_eq!(block.timestamp_ns, 1_700_000_000_400_000_000);
            assert_eq!(parent_hash, canonical_hash(101));
            assert!(logs.is_empty());
            assert!(logs_complete);
        }
        other => panic!("unexpected event: {other:?}"),
    }

    let incomplete_proposed = parse_wire_frame(
        &json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": 102,
            "block_hash": canonical_hash(102),
            "parent_hash": canonical_hash(101),
            "timestamp_ns": block_ts_ns(102),
            "logs": [],
            "logs_complete": false,
        })
        .to_string(),
    )
    .unwrap();
    match incomplete_proposed {
        ChainEvent::ProposedBlock { logs_complete, .. } => assert!(!logs_complete),
        other => panic!("unexpected event: {other:?}"),
    }

    let incomplete_finalized = parse_wire_frame(
        &json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 102,
            "block_hash": canonical_hash(102),
            "parent_hash": canonical_hash(101),
            "timestamp_ns": block_ts_ns(102),
            "logs": [],
            "logs_complete": false,
        })
        .to_string(),
    )
    .unwrap();
    match incomplete_finalized {
        ChainEvent::FinalizedBlock { logs_complete, .. } => assert!(!logs_complete),
        other => panic!("unexpected event: {other:?}"),
    }

    let abandoned_hash = canonical_hash(0xab);
    let abandoned = parse_wire_frame(
        &json!({
            "schema_version": 1,
            "type": "AbandonedBlock",
            "block_number": 103,
            "block_hash": abandoned_hash,
        })
        .to_string(),
    )
    .unwrap();
    match abandoned {
        ChainEvent::AbandonedBlock {
            block_number,
            block_hash,
        } => {
            assert_eq!(block_number, 103);
            assert_eq!(block_hash, abandoned_hash);
        }
        other => panic!("unexpected event: {other:?}"),
    }

    let heartbeat = parse_wire_frame(
        &json!({
            "schema_version": 1,
            "type": "Heartbeat",
            "timestamp_ns": 1_700_000_000_000_000_000_u64,
        })
        .to_string(),
    )
    .unwrap();
    match heartbeat {
        ChainEvent::Heartbeat { timestamp_ns } => {
            assert_eq!(timestamp_ns, 1_700_000_000_000_000_000);
        }
        other => panic!("unexpected event: {other:?}"),
    }

    // A removed: true log sharing (transactionIndex, logIndex) with a live log is accepted
    // by validate_logs and dropped by filter_logs.
    let with_removed_dup = parse_wire_frame(
        &json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [
                rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, Some(true)),
                rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, Some(false)),
            ],
        })
        .to_string(),
    )
    .unwrap();
    match with_removed_dup {
        ChainEvent::FinalizedBlock { logs, .. } => assert_eq!(logs.len(), 2),
        other => panic!("unexpected event: {other:?}"),
    }
}

#[test]
fn wire_parsing_rejects_bad_schema_versions_timestamps_and_inconsistent_logs() {
    let h1 = canonical_hash(1);
    let h0 = canonical_hash(0);
    let mut missing_address = rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None);
    missing_address.as_object_mut().unwrap().remove("address");
    let cases: Vec<(String, &str)> = vec![
        (
            json!({
                "schema_version": 1, "type": "FinalizedBlock",
                "block_number": 101, "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(100), "timestamp_ns": block_ts_ns(101),
                "logs": [missing_address],
            }).to_string(),
            "log[0].address is required",
        ),
        ("".to_owned(), "empty"),
        ("{not json".to_owned(), "invalid chain event stream JSON"),
        (
            r#"{"schema_version":2,"type":"Heartbeat","timestamp_ns":1}"#.to_owned(),
            "schema_version 2",
        ),
        (
            r#"{"schema_version":99,"type":"FutureVariant","timestamp_ns":1}"#.to_owned(),
            "schema_version 99",
        ),
        (
            format!(r#"{{"schema_version":1,"type":"FinalizedBlock","block_number":10,"block_hash":"{h1}","parent_hash":"{h0}","logs":[]}}"#),
            "missing timestamp_ns",
        ),
        (
            format!(r#"{{"schema_version":1,"type":"FinalizedBlock","block_number":10,"block_hash":"{h1}","parent_hash":"{h0}","timestamp_ns":0,"logs":[]}}"#),
            "must be positive",
        ),
        (
            format!(r#"{{"schema_version":1,"type":"FinalizedBlock","block_number":10,"block_hash":"{h1}","parent_hash":"{h0}","timestamp_ns":1700000001000000000,"timestamp_sec":1700000000,"logs":[]}}"#),
            "disagrees with timestamp_sec",
        ),
        (
            format!(r#"{{"schema_version":1,"type":"ProposedBlock","block_number":10,"block_hash":"","parent_hash":"{h0}","timestamp_ns":1,"logs":[]}}"#),
            "block_hash must be 0x-prefixed hex",
        ),
        (
            format!(r#"{{"schema_version":1,"type":"ProposedBlock","block_number":10,"block_hash":"{h1}","parent_hash":"","timestamp_ns":1,"logs":[]}}"#),
            "parent_hash must be 0x-prefixed hex",
        ),
        (
            format!(r#"{{"schema_version":1,"type":"ProposedBlock","block_number":10,"block_hash":"0x1234","parent_hash":"{h0}","timestamp_ns":1,"logs":[]}}"#),
            "32-byte 0x-prefixed hex",
        ),
        (
            format!(r#"{{"schema_version":1,"type":"FinalizedBlock","block_number":10,"block_hash":"{h1}","parent_hash":"{h0}","timestamp_ns":1}}"#),
            "invalid chain event stream JSON",
        ),
        (
            json!({
                "schema_version": 1,
                "type": "FinalizedBlock",
                "block_number": 101,
                "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(100),
                "timestamp_ns": block_ts_ns(101),
                "logs": [rpc_log_json(101, None, &MARKET_A_ADDR[2..], &[TRADE_TOPIC], 0, 1, None)],
            })
            .to_string(),
            "log[0].address must be 0x-prefixed hex",
        ),
        (
            json!({
                "schema_version": 1,
                "type": "FinalizedBlock",
                "block_number": 101,
                "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(100),
                "timestamp_ns": block_ts_ns(101),
                "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &["0x1234"], 0, 1, None)],
            })
            .to_string(),
            "log[0].topics[0] must be a 32-byte 0x-prefixed hex",
        ),
    ];
    for (input, expected) in &cases {
        let error = parse_wire_frame(input).unwrap_err();
        let message = format!("{error:#}");
        assert!(
            message.contains(expected),
            "input {input:?}: expected {expected:?} in {message:?}"
        );
    }

    // Log claiming a different block number than the frame.
    let wrong_block = json!({
        "schema_version": 1,
        "type": "FinalizedBlock",
        "block_number": 101,
        "block_hash": canonical_hash(101),
        "parent_hash": canonical_hash(100),
        "timestamp_ns": block_ts_ns(101),
        "logs": [rpc_log_json(102, Some(&canonical_hash(101)), MARKET_A_ADDR, &[TRADE_TOPIC], 0, 0, None)],
    })
    .to_string();
    assert!(
        format!("{:#}", parse_wire_frame(&wrong_block).unwrap_err())
            .contains("does not match frame block_number")
    );

    // Log claiming a different block hash than the frame.
    let wrong_hash = json!({
        "schema_version": 1,
        "type": "FinalizedBlock",
        "block_number": 101,
        "block_hash": canonical_hash(101),
        "parent_hash": canonical_hash(100),
        "timestamp_ns": block_ts_ns(101),
        "logs": [rpc_log_json(101, Some(&canonical_hash(999)), MARKET_A_ADDR, &[TRADE_TOPIC], 0, 0, None)],
    })
    .to_string();
    assert!(
        format!("{:#}", parse_wire_frame(&wrong_hash).unwrap_err())
            .contains("does not match frame block_hash")
    );
}

#[test]
fn local_log_filtering_matches_addresses_positional_topics_and_sorts_in_chain_order() {
    let filters = vec![
        json!({
            "address": "0xAAaAaAaaAaAaAaaAaAAAAAAAAaaaAaAaAaaAaaAa",
            "topics": [[TRADE_TOPIC], null, OTHER_TOPIC],
        }),
        json!({
            "address": [MARKET_B_ADDR],
            "topics": [TRADE_TOPIC],
        }),
    ];
    let logs = vec![
        // Matches filter 2, tx 2 log 0
        make_rpc_log(101, None, MARKET_B_ADDR, &[TRADE_TOPIC], 2, 0, None),
        // Wrong topic2 for filter 1
        make_rpc_log(101, None, MARKET_A_ADDR, &[TRADE_TOPIC, "0x00"], 0, 1, None),
        // Removed log must be dropped
        make_rpc_log(101, None, MARKET_B_ADDR, &[TRADE_TOPIC], 0, 0, Some(true)),
        // Unrelated address
        make_rpc_log(101, None, NOISE_ADDR, &[TRADE_TOPIC], 0, 2, None),
        // Matches filter 1 with mixed-case hex, tx 1 log 3
        make_rpc_log(
            101,
            None,
            MARKET_A_ADDR,
            &[&TRADE_TOPIC.to_ascii_uppercase(), "0xdead", OTHER_TOPIC],
            1,
            3,
            Some(false),
        ),
        // Matches filter 2, tx 1 log 1 (should sort before tx 1 log 3)
        make_rpc_log(101, None, MARKET_B_ADDR, &[TRADE_TOPIC], 1, 1, None),
    ];

    let selected = filter_logs(&logs, &filters);
    let positions: Vec<(&str, &str, &str)> = selected
        .iter()
        .map(|log| {
            (
                log.address.as_deref().unwrap(),
                log.transaction_index.as_str(),
                log.log_index.as_str(),
            )
        })
        .collect();
    assert_eq!(
        positions,
        vec![
            (MARKET_B_ADDR, "0x1", "0x1"),
            (MARKET_A_ADDR, "0x1", "0x3"),
            (MARKET_B_ADDR, "0x2", "0x0"),
        ]
    );
}

#[tokio::test]
async fn push_log_source_serves_cached_blocks_locally_and_fills_only_gaps() {
    let mut fallback = CountingLogSource::default();
    fallback.block_logs.insert(
        101,
        vec![make_rpc_log(
            101,
            Some(&canonical_hash(101)),
            MARKET_A_ADDR,
            &[TRADE_TOPIC],
            0,
            0,
            None,
        )],
    );
    fallback.block_logs.insert(
        103,
        vec![make_rpc_log(
            103,
            Some(&canonical_hash(103)),
            MARKET_B_ADDR,
            &[TRADE_TOPIC],
            0,
            0,
            None,
        )],
    );

    let push = PushLogSource::new(&fallback);
    let filters = FilteredVenue::new().log_filters();

    // Push block 102 with empty logs and block 104 with one matching + one noise log.
    push.record_finalized(
        BlockRef {
            number: 102,
            hash: canonical_hash(102),
            timestamp_ns: block_ts_ns(102),
        },
        Vec::new(),
    );
    push.record_finalized(
        BlockRef {
            number: 104,
            hash: canonical_hash(104),
            timestamp_ns: block_ts_ns(104),
        },
        vec![
            make_rpc_log(
                104,
                Some(&canonical_hash(104)),
                NOISE_ADDR,
                &[TRADE_TOPIC],
                0,
                0,
                None,
            ),
            make_rpc_log(
                104,
                Some(&canonical_hash(104)),
                MARKET_A_ADDR,
                &[TRADE_TOPIC],
                0,
                1,
                None,
            ),
        ],
    );

    // Fully cached empty block makes zero fallback calls.
    push.prefetch_blocks(102, 102).await.unwrap();
    assert!(push.logs(&filters, 102, 102).await.unwrap().is_empty());
    assert_eq!(push.block(102).await.unwrap().number, 102);
    assert!(fallback.logs_calls.borrow().is_empty());
    assert!(fallback.prefetch_calls.borrow().is_empty());
    assert!(fallback.block_calls.borrow().is_empty());

    // Mixed range [101, 104] fetches ONLY the missing blocks 101 and 103 from fallback.
    push.prefetch_blocks(101, 104).await.unwrap();
    assert_eq!(
        *fallback.prefetch_calls.borrow(),
        vec![(101, 101), (103, 103)]
    );

    let merged = push.logs(&filters, 101, 104).await.unwrap();
    assert_eq!(*fallback.logs_calls.borrow(), vec![(101, 101), (103, 103)]);
    let blocks: Vec<u64> = merged
        .iter()
        .map(|log| parse_hex_u64(&log.block_number).unwrap())
        .collect();
    assert_eq!(blocks, vec![101, 103, 104]);

    // Pruning raw logs drops pushed log payloads while keeping headers cached.
    push.prune_logs_through(104);
    assert!(push.cached_block(104).is_some());
    assert_eq!(push.block(104).await.unwrap().number, 104);
    assert!(fallback.block_calls.borrow().is_empty());
}

#[tokio::test]
async fn stream_fails_fast_on_eof_truncated_frame_malformed_json_and_oversized_frame() {
    // Immediate EOF.
    let mut empty = ChainEventStream::from_reader(&b""[..], "test://eof");
    let err = empty.next_event().await.unwrap_err();
    assert!(format!("{err:#}").contains("EOF"), "{err:#}");

    // Mid-frame EOF without trailing newline.
    let partial = br#"{"schema_version":1,"type":"Heartbeat","timestamp_ns":1}"#;
    let mut mid_eof = ChainEventStream::from_reader(&partial[..], "test://mid-eof");
    let err = mid_eof.next_event().await.unwrap_err();
    assert!(format!("{err:#}").contains("mid-frame"), "{err:#}");

    // Malformed JSON frame terminated by newline.
    let mut bad_json = ChainEventStream::from_reader(&b"{bad}\n"[..], "test://bad-json");
    let err = bad_json.next_event().await.unwrap_err();
    assert!(format!("{err:#}").contains("protocol error"), "{err:#}");

    // Oversized frame exceeding max_frame_bytes.
    let huge = format!(
        "{{\"schema_version\":1,\"type\":\"Heartbeat\",\"timestamp_ns\":1,\"pad\":\"{}\"}}\n",
        "a".repeat(256)
    );
    let mut capped =
        ChainEventStream::from_reader(huge.as_bytes(), "test://oversized").with_max_frame_bytes(64);
    let err = capped.next_event().await.unwrap_err();
    assert!(
        format!("{err:#}").contains("exceeds maximum size"),
        "{err:#}"
    );

    // CRLF framing is accepted cleanly.
    let crlf = "{\"schema_version\":1,\"type\":\"Heartbeat\",\"timestamp_ns\":42}\r\n";
    let mut stream = ChainEventStream::from_reader(crlf.as_bytes(), "test://crlf");
    match stream.next_event().await.unwrap() {
        ChainEvent::Heartbeat { timestamp_ns } => assert_eq!(timestamp_ns, 42),
        other => panic!("unexpected event: {other:?}"),
    }
}

/// End-to-end async test over a real localhost TCP stream exercising:
/// - Heartbeat keepalive
/// - Pushed ProposedBlock + FinalizedBlock with local filtering and zero RPC
/// - Competing proposal abandoned via explicit AbandonedBlock -> immediate
///   `.proposed` resync, followed by the winning proposal & finalization
/// - Skipped block gap catchup via fallback LogSource (only for the skipped block)
/// - Segment window close & exact Avro archive rows + live sink outputs
/// - Fail-fast error on TCP EOF
#[tokio::test]
async fn tcp_end_to_end_push_stream_skips_rpc_handles_abandoned_reorg_and_fills_gaps() {
    let dir = TempDir::new("tcp_e2e");
    let settings = engine_settings(dir.path());

    // Fallback chain holds block 103 (which the push stream intentionally skips).
    let mut fallback = CountingLogSource::default();
    fallback.block_logs.insert(
        103,
        vec![make_rpc_log(
            103,
            Some(&canonical_hash(103)),
            MARKET_B_ADDR,
            &[TRADE_TOPIC],
            0,
            7,
            None,
        )],
    );

    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    // Silent startup catch-up through block 100.
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = EventStreamEndpoint::parse(&format!("tcp://{addr}")).unwrap();

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let frames = vec![
            json!({
                "schema_version": 1,
                "type": "Heartbeat",
                "timestamp_ns": block_ts_ns(100),
            }),
            // Block 101 proposed: 1 matching log for A, 1 noise address, 1 wrong topic, 1 removed.
            json!({
                "schema_version": 1,
                "type": "ProposedBlock",
                "block_number": 101,
                "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(100),
                "timestamp_ns": block_ts_ns(101),
                "logs": [
                    rpc_log_json(101, None, NOISE_ADDR, &[TRADE_TOPIC], 0, 0, None),
                    rpc_log_json(101, None, MARKET_A_ADDR, &[OTHER_TOPIC], 0, 1, None),
                    rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 2, Some(true)),
                    rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 3, None),
                ],
            }),
            // Block 101 finalized with the same logs.
            json!({
                "schema_version": 1,
                "type": "FinalizedBlock",
                "block_number": 101,
                "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(100),
                "timestamp_ns": block_ts_ns(101),
                "logs": [
                    rpc_log_json(101, None, NOISE_ADDR, &[TRADE_TOPIC], 0, 0, None),
                    rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 3, None),
                ],
            }),
            // Block 102 competing proposal that gets abandoned.
            json!({
                "schema_version": 1,
                "type": "ProposedBlock",
                "block_number": 102,
                "block_hash": "0xbad0000000000000000000000000000000000000000000000000000000000102",
                "parent_hash": canonical_hash(101),
                "timestamp_ns": block_ts_ns(102),
                "logs": [
                    rpc_log_json(102, None, MARKET_B_ADDR, &[TRADE_TOPIC], 0, 9, None),
                ],
            }),
            json!({
                "schema_version": 1,
                "type": "AbandonedBlock",
                "block_number": 102,
                "block_hash": "0xbad0000000000000000000000000000000000000000000000000000000000102",
            }),
            // Winning block 102 proposed (logs intentionally out of order to verify sorting).
            json!({
                "schema_version": 1,
                "type": "ProposedBlock",
                "block_number": 102,
                "block_hash": canonical_hash(102),
                "parent_hash": canonical_hash(101),
                "timestamp_ns": block_ts_ns(102),
                "logs": [
                    rpc_log_json(102, None, MARKET_A_ADDR, &[TRADE_TOPIC], 1, 5, None),
                    rpc_log_json(102, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 4, None),
                ],
            }),
            json!({
                "schema_version": 1,
                "type": "FinalizedBlock",
                "block_number": 102,
                "block_hash": canonical_hash(102),
                "parent_hash": canonical_hash(101),
                "timestamp_ns": block_ts_ns(102),
                "logs": [
                    rpc_log_json(102, None, MARKET_A_ADDR, &[TRADE_TOPIC], 1, 5, None),
                    rpc_log_json(102, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 4, None),
                ],
            }),
            // Block 103 is intentionally skipped on the push stream -> fallback gap fill!
            // Block 104 lands on T0_S + 60s, closing the [T0_S, T0_S + 60s) window!
            json!({
                "schema_version": 1,
                "type": "FinalizedBlock",
                "block_number": 104,
                "block_hash": canonical_hash(104),
                "parent_hash": canonical_hash(103),
                "timestamp_ns": block_ts_ns(104),
                "logs": [
                    rpc_log_json(104, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 8, None),
                ],
            }),
        ];
        for frame in frames {
            let mut line = frame.to_string();
            line.push('\n');
            socket.write_all(line.as_bytes()).await.unwrap();
        }
        socket.shutdown().await.unwrap();
    });

    let mut stream = ChainEventStream::connect(&endpoint).await.unwrap();
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();
    server.await.unwrap();

    // Stream EOF fails fast with a descriptive error.
    assert!(
        format!("{err:#}").contains("EOF"),
        "expected fail-fast EOF error, got: {err:#}"
    );

    // Zero eth_getBlockReceipts / proposed_logs RPC calls.
    assert!(
        fallback.proposed_calls.borrow().is_empty(),
        "pushed proposals must not poll proposed_logs"
    );
    // Zero eth_getLogs calls for pushed blocks 101, 102, 104; ONLY skipped gap block 103!
    assert_eq!(
        *fallback.logs_calls.borrow(),
        vec![(103, 103)],
        "only the skipped gap block should hit fallback logs()"
    );
    assert!(
        !fallback.block_calls.borrow().is_empty()
            && fallback.block_calls.borrow().iter().all(|&h| h == 103),
        "only gap block 103 should hit fallback block(), got {:?}",
        *fallback.block_calls.borrow()
    );
    assert_eq!(
        *fallback.prefetch_calls.borrow(),
        vec![(103, 103)],
        "only the skipped gap block should hit fallback prefetch_blocks()"
    );

    // Verify exact finalized (`default`) live sink output:
    // - starting snapshots (as of 100)
    // - block 101: A log 3 (count 1)
    // - block 102: A log 4 (count 2), A log 5 (count 3)
    // - block 103 (gap filled): B log 7 (count 1)
    // - minute boundary snapshots at T0_S + 60s (before block 104 applies): A count=3, B count=1
    // - block 104: A log 8 (count 4)
    assert_eq!(
        finalized_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=3 count=1",
            "trade MARKET_A log=4 count=2",
            "trade MARKET_A log=5 count=3",
            "trade MARKET_B log=7 count=1",
            "snapshot MARKET_A count=3",
            "snapshot MARKET_B count=1",
            "trade MARKET_A log=8 count=4",
        ]
    );

    // Verify exact `.proposed` live sink output:
    // - starting snapshots (as of 100)
    // - block 101 published once when proposed (not duplicated on finalize)
    // - abandoned block 102 (0xbad) published, then immediately resynced on new session back to 101!
    // - winning block 102 published on new session (not duplicated on finalize)
    // - gap block 103 + block 104 forwarded from finalized (with minute snapshot due at block 104)
    assert_eq!(
        proposed_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=3 count=1",
            "trade MARKET_B log=9 count=1",
            "session",
            "snapshot MARKET_A count=1",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=4 count=2",
            "trade MARKET_A log=5 count=3",
            "trade MARKET_B log=7 count=1",
            "trade MARKET_A log=8 count=4",
            "snapshot MARKET_A count=4",
            "snapshot MARKET_B count=1",
        ]
    );

    // Verify Avro segments written to disk for the closed [T0_S, T0_S + 60s) window!
    // Market A should have 3 incremental rows from blocks 101 (log 3) and 102 (logs 4, 5),
    // each stamped with a non-null receivedTimestampNs.
    let a_rows = read_avro_rows(&dir.path().join("fake/incremental").join(MARKET_A_ADDR));
    let a_parsed: Vec<(i64, i64, Option<i64>)> = a_rows
        .iter()
        .map(|row| {
            let AvroValue::Record(fields) = row else {
                panic!("expected record");
            };
            let AvroValue::Long(block) = fields[0].1 else {
                panic!("expected block");
            };
            let AvroValue::Long(log_idx) = fields[1].1 else {
                panic!("expected logIndex");
            };
            let received = match &fields[2].1 {
                AvroValue::Union(1, boxed) => match boxed.as_ref() {
                    AvroValue::Long(ns) => Some(*ns),
                    _ => panic!("expected long"),
                },
                AvroValue::Union(0, _) => None,
                other => panic!("unexpected union: {other:?}"),
            };
            (block, log_idx, received)
        })
        .collect();
    assert_eq!(a_parsed.len(), 3);
    assert_eq!(
        a_parsed
            .iter()
            .map(|(b, l, _)| (*b, *l))
            .collect::<Vec<_>>(),
        vec![(101, 3), (102, 4), (102, 5)]
    );
    assert!(
        a_parsed.iter().all(|(_, _, ts)| ts.is_some()),
        "live pushed rows must have receivedTimestampNs stamped: {a_parsed:?}"
    );

    // Market B should have 1 incremental row from gap-filled block 103 (log 7) —
    // NOT the abandoned 0xbad block 102!
    let b_rows = read_avro_rows(&dir.path().join("fake/incremental").join(MARKET_B_ADDR));
    assert_eq!(b_rows.len(), 1);
    let AvroValue::Record(fields) = &b_rows[0] else {
        panic!("expected record");
    };
    assert_eq!(fields[0].1, AvroValue::Long(103));
    assert_eq!(fields[1].1, AvroValue::Long(7));

    // Market A & B snapshot segments for the closed window have the initial seed snapshot
    // (at block 99 with 0 events).
    let a_snaps = read_avro_rows(&dir.path().join("fake/snapshot").join(MARKET_A_ADDR));
    assert_eq!(a_snaps.len(), 1);
    let b_snaps = read_avro_rows(&dir.path().join("fake/snapshot").join(MARKET_B_ADDR));
    assert_eq!(b_snaps.len(), 1);
}

/// Reorg without an explicit `AbandonedBlock` frame: a different `FinalizedBlock`
/// at the same height triggers a `.proposed` resync while keeping `default` clean.
#[tokio::test]
async fn competing_finalized_block_without_abandoned_frame_resyncs_proposed_channel() {
    let dir = TempDir::new("competing_finalized");
    let settings = engine_settings(dir.path());
    let fallback = CountingLogSource::default();
    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = [
        json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": 101,
            "block_hash": "0xdeed000000000000000000000000000000000000000000000000000000000101",
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [rpc_log_json(101, None, MARKET_B_ADDR, &[TRADE_TOPIC], 0, 1, None)],
        }),
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 2, None)],
        }),
    ]
    .iter()
    .map(|v| format!("{v}\n"))
    .collect::<String>();

    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://reorg");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("EOF"), "{err:#}");
    assert!(fallback.logs_calls.borrow().is_empty());
    assert!(fallback.block_calls.borrow().is_empty());

    assert_eq!(
        finalized_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=2 count=1",
        ]
    );
    assert_eq!(
        proposed_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_B log=1 count=1",
            "session",
            "snapshot MARKET_A count=1",
            "snapshot MARKET_B count=0",
        ]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_end_to_end_push_stream_drives_engine_and_speculator() {
    let dir = TempDir::new("unix_e2e");
    let sock_path = dir.path().join("events.sock");
    let settings = engine_settings(dir.path());
    let fallback = CountingLogSource::default();
    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let endpoint = EventStreamEndpoint::parse(&format!("unix://{}", sock_path.display())).unwrap();

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let frames = [
            json!({
                "schema_version": 1,
                "type": "ProposedBlock",
                "block_number": 101,
                "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(100),
                "timestamp_sec": block_ts_s(101),
                "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
            }),
            json!({
                "schema_version": 1,
                "type": "FinalizedBlock",
                "block_number": 101,
                "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(100),
                "timestamp_sec": block_ts_s(101),
                "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
            }),
        ];
        for frame in frames {
            let mut line = frame.to_string();
            line.push('\n');
            socket.write_all(line.as_bytes()).await.unwrap();
        }
        socket.shutdown().await.unwrap();
    });

    let mut stream = ChainEventStream::connect(&endpoint).await.unwrap();
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();
    server.await.unwrap();

    assert!(format!("{err:#}").contains("EOF"), "{err:#}");
    assert!(fallback.logs_calls.borrow().is_empty());
    assert!(fallback.proposed_calls.borrow().is_empty());
    assert!(fallback.block_calls.borrow().is_empty());
    assert_eq!(
        finalized_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=1 count=1",
        ]
    );
    assert_eq!(
        proposed_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=1 count=1",
        ]
    );
}

#[tokio::test]
async fn out_of_order_proposals_apply_in_order_and_finalized_hash_mismatch_fails_fast() {
    let dir = TempDir::new("ooo_and_dup");
    let settings = engine_settings(dir.path());
    let fallback = CountingLogSource::default();
    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = [
        // 102 arrives BEFORE its parent 101.
        json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": 102,
            "block_hash": canonical_hash(102),
            "parent_hash": canonical_hash(101),
            "timestamp_ns": block_ts_ns(102),
            "logs": [rpc_log_json(102, None, MARKET_B_ADDR, &[TRADE_TOPIC], 0, 2, None)],
        }),
        // 101 arrives: both 101 and 102 must apply immediately in chain order.
        json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
        }),
        // Finalize 101, then send a matching duplicate 101 (ignored), then a conflicting 101 (fails fast).
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
        }),
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
        }),
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": "0xdead000000000000000000000000000000000000000000000000000000000101",
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [],
        }),
    ]
    .iter()
    .map(|v| format!("{v}\n"))
    .collect::<String>();

    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://ooo");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("hash mismatch"),
        "expected finalized hash mismatch error, got: {err:#}"
    );
    assert!(fallback.logs_calls.borrow().is_empty());
    assert_eq!(
        proposed_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=1 count=1",
            "trade MARKET_B log=2 count=1",
        ]
    );
    assert_eq!(
        finalized_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=1 count=1",
        ]
    );
}

/// Exercise `onchain::run::run` end-to-end with `ONCHAIN_EVENT_STREAM_URL` set:
/// startup catch-up uses `FakeChain` over JSON-RPC, then live finalized blocks
/// arrive over TCP and close a segment window on disk before TCP EOF fails fast.
#[test]
fn run_wires_event_stream_url_end_to_end_with_rpc_catchup() {
    use crate::evm_rpc::EvmRpcClient;
    use crate::onchain::run::{RunConfig, run};
    use crate::onchain::test_chain::FakeChain;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = TempDir::new("run_wiring");
    let rpc_url = FakeChain::new(START, block_ts_s(START) as u64, START).serve();

    let (stream_url, server) = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let frames = [
                json!({
                    "schema_version": 1,
                    "type": "ProposedBlock",
                    "block_number": 101,
                    "block_hash": canonical_hash(101),
                    "parent_hash": canonical_hash(100),
                    "timestamp_ns": block_ts_ns(101),
                    "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
                }),
                json!({
                    "schema_version": 1,
                    "type": "FinalizedBlock",
                    "block_number": 101,
                    "block_hash": canonical_hash(101),
                    "parent_hash": canonical_hash(100),
                    "timestamp_ns": block_ts_ns(101),
                    "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
                }),
                // Block 104 crosses the 60s window boundary (with FakeChain serving gap 102..=103).
                json!({
                    "schema_version": 1,
                    "type": "FinalizedBlock",
                    "block_number": 104,
                    "block_hash": canonical_hash(104),
                    "parent_hash": canonical_hash(103),
                    "timestamp_ns": block_ts_ns(104),
                    "logs": [],
                }),
            ];
            for frame in frames {
                let mut line = frame.to_string();
                line.push('\n');
                socket.write_all(line.as_bytes()).await.unwrap();
            }
            socket.shutdown().await.unwrap();
        });
        (format!("tcp://{addr}"), handle)
    });

    let root_str = dir.path().to_str().unwrap().to_owned();
    let start_str = START.to_string();
    let mut run_result = Ok(());
    crate::test_env::with_env(
        &[
            ("MARKET_DATA_ROOT", Some(&root_str)),
            ("START_BLOCK", Some(&start_str)),
            ("END_BLOCK", None),
            ("FOLLOW", None),
            ("SEGMENT_SECONDS", Some("60")),
            ("BATCH_BLOCKS", None),
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("ONCHAIN_EVENT_STREAM_URL", Some(&stream_url)),
            ("ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS", None),
            ("NATS_URL", None),
        ],
        || {
            let config = RunConfig::from_env().unwrap();
            let rpc = EvmRpcClient::new(rpc_url.clone(), None, 5).unwrap();
            run_result = runtime.block_on(run(FilteredVenue::new(), rpc, &config, "test-writer"));
        },
    );
    runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(5), server).await })
        .expect("event stream test server timed out")
        .unwrap();

    let err = run_result.unwrap_err();
    assert!(format!("{err:#}").contains("EOF"), "{err:#}");

    let a_rows = read_avro_rows(&dir.path().join("fake/incremental").join(MARKET_A_ADDR));
    assert_eq!(a_rows.len(), 1);
    let AvroValue::Record(fields) = &a_rows[0] else {
        panic!("expected record");
    };
    assert_eq!(fields[0].1, AvroValue::Long(101));
    assert_eq!(fields[1].1, AvroValue::Long(1));
}

#[tokio::test]
async fn finalized_contiguous_invalid_header_rejected_without_recording() {
    for (parent, timestamp, expected) in [
        (999, block_ts_ns(101), "parent_hash mismatch"),
        (100, block_ts_ns(99), "timestamp regressed"),
    ] {
        let dir = TempDir::new("contiguous_parent_mismatch");
        let settings = engine_settings(dir.path());
        let fallback = CountingLogSource::default();
        let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
            .await
            .unwrap();
        let mut finalized_sink = RecordingSink::default();
        engine
            .record_to(&fallback, &settings, &mut finalized_sink, START)
            .await
            .unwrap();
        fallback.reset_counts();

        let wire = format!(
            "{}\n",
            json!({
                "schema_version": 1,
                "type": "FinalizedBlock",
                "block_number": 101,
                "block_hash": canonical_hash(101),
                "parent_hash": canonical_hash(parent),
                "timestamp_ns": timestamp,
                "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
            })
        );

        let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://bad-parent");
        let proposed_sink = RecordingSink::default();
        let err = follow_event_stream(
            &mut engine,
            &fallback,
            &settings,
            &mut stream,
            &mut finalized_sink,
            proposed_sink.clone(),
        )
        .await
        .unwrap_err();

        assert!(
            format!("{err:#}").contains(expected),
            "expected {expected} error, got: {err:#}"
        );
        assert_eq!(engine.last_block().number, 100);
        assert_eq!(engine.last_block().hash, canonical_hash(100));
        assert_eq!(engine.next_block(), 101);
        assert!(fallback.logs_calls.borrow().is_empty());
        assert!(fallback.block_calls.borrow().is_empty());
        assert!(fallback.prefetch_calls.borrow().is_empty());
        assert_eq!(
            finalized_sink.take(),
            vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
        );
        assert_eq!(
            proposed_sink.take(),
            vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
        );
    }
}

#[tokio::test]
async fn finalized_gap_rejects_bad_parent_hash_before_recovering_missing_heights() {
    let dir = TempDir::new("gap_parent_mismatch");
    let settings = engine_settings(dir.path());
    let mut fallback = CountingLogSource::default();
    fallback.block_logs.insert(
        101,
        vec![make_rpc_log(
            101,
            Some(&canonical_hash(101)),
            MARKET_B_ADDR,
            &[TRADE_TOPIC],
            0,
            7,
            None,
        )],
    );

    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = format!(
        "{}\n",
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 102,
            "block_hash": canonical_hash(102),
            "parent_hash": canonical_hash(999),
            "timestamp_ns": block_ts_ns(102),
            "logs": [rpc_log_json(102, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 8, None)],
        })
    );

    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://gap-bad-parent");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();

    assert!(
        format!("{err:#}").contains("parent_hash mismatch"),
        "expected parent_hash mismatch error, got: {err:#}"
    );
    // Pre-validating parent_hash against block 101 fails fast BEFORE recording gap block 101
    // or publishing any live updates.
    assert_eq!(engine.last_block().number, START);
    assert_eq!(engine.last_block().hash, canonical_hash(START));
    assert_eq!(engine.next_block(), 101);
    assert_eq!(*fallback.block_calls.borrow(), vec![101]);
    assert!(fallback.logs_calls.borrow().is_empty());
    assert!(fallback.prefetch_calls.borrow().is_empty());
    assert_eq!(
        finalized_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
        ]
    );
    assert_eq!(
        proposed_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
        ]
    );
}

#[tokio::test]
async fn duplicate_tx_and_log_index_rejected_in_proposed_and_finalized_frames() {
    // Identical (transactionIndex, logIndex) in FinalizedBlock.
    let dup_finalized = json!({
        "schema_version": 1,
        "type": "FinalizedBlock",
        "block_number": 101,
        "block_hash": canonical_hash(101),
        "parent_hash": canonical_hash(100),
        "timestamp_ns": block_ts_ns(101),
        "logs": [
            rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 1, 2, None),
            rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 1, 2, None),
        ],
    })
    .to_string();
    let err = parse_wire_frame(&dup_finalized).unwrap_err();
    assert!(
        format!("{err:#}").contains("duplicate (transactionIndex, logIndex)"),
        "expected duplicate log error, got: {err:#}"
    );

    // Differently formatted hex strings representing the same (transactionIndex, logIndex) in ProposedBlock.
    let mut padded_dup = rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 10, None);
    padded_dup["transactionIndex"] = json!("0x00");
    padded_dup["logIndex"] = json!("0x0A");
    let dup_proposed = json!({
        "schema_version": 1,
        "type": "ProposedBlock",
        "block_number": 101,
        "block_hash": canonical_hash(101),
        "parent_hash": canonical_hash(100),
        "timestamp_ns": block_ts_ns(101),
        "logs": [
            rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 10, None),
            padded_dup,
        ],
    })
    .to_string();
    let err = parse_wire_frame(&dup_proposed).unwrap_err();
    assert!(
        format!("{err:#}").contains("duplicate (transactionIndex, logIndex)"),
        "expected duplicate log error, got: {err:#}"
    );

    // Distinct (transactionIndex, logIndex) pairs remain accepted.
    let distinct = json!({
        "schema_version": 1,
        "type": "FinalizedBlock",
        "block_number": 101,
        "block_hash": canonical_hash(101),
        "parent_hash": canonical_hash(100),
        "timestamp_ns": block_ts_ns(101),
        "logs": [
            rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None),
            rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 2, None),
            rpc_log_json(101, None, MARKET_B_ADDR, &[TRADE_TOPIC], 1, 1, None),
        ],
    })
    .to_string();
    assert!(parse_wire_frame(&distinct).is_ok());

    // Stream-level check: duplicate trade log fails fast and never applies or double-applies.
    let dir = TempDir::new("dup_log_stream");
    let settings = engine_settings(dir.path());
    let fallback = CountingLogSource::default();
    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = format!("{dup_finalized}\n");
    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://dup-log");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();

    assert!(
        format!("{err:#}").contains("duplicate (transactionIndex, logIndex)"),
        "expected duplicate log error, got: {err:#}"
    );
    assert_eq!(engine.last_block().number, 100);
    assert_eq!(
        finalized_sink.take(),
        vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
    );
    assert_eq!(
        proposed_sink.take(),
        vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
    );
}

#[tokio::test]
async fn incomplete_finalized_block_falls_back_to_rpc_logs_while_complete_uses_zero_rpc() {
    let dir = TempDir::new("incomplete_finalized");
    let settings = engine_settings(dir.path());
    let mut fallback = CountingLogSource::default();
    // Block 101: stream marks logs_complete=false with logs=[]; RPC holds real trade.
    fallback.block_logs.insert(
        101,
        vec![make_rpc_log(
            101,
            Some(&canonical_hash(101)),
            MARKET_A_ADDR,
            &[TRADE_TOPIC],
            0,
            5,
            None,
        )],
    );
    // Block 102: stream omits logs_complete (default true) with logs=[]; fallback must NOT be called.
    fallback.block_logs.insert(
        102,
        vec![make_rpc_log(
            102,
            Some(&canonical_hash(102)),
            MARKET_B_ADDR,
            &[TRADE_TOPIC],
            0,
            6,
            None,
        )],
    );
    // Block 103: stream explicitly sets logs_complete=true with pushed log; fallback must NOT be called.
    fallback.block_logs.insert(
        103,
        vec![make_rpc_log(
            103,
            Some(&canonical_hash(103)),
            MARKET_B_ADDR,
            &[TRADE_TOPIC],
            0,
            99,
            None,
        )],
    );
    // Block 104: stream marks logs_complete=false with partial logs; RPC replaces them cleanly without duplication.
    fallback.block_logs.insert(
        104,
        vec![
            make_rpc_log(
                104,
                Some(&canonical_hash(104)),
                MARKET_B_ADDR,
                &[TRADE_TOPIC],
                0,
                1,
                None,
            ),
            make_rpc_log(
                104,
                Some(&canonical_hash(104)),
                MARKET_A_ADDR,
                &[TRADE_TOPIC],
                0,
                2,
                None,
            ),
        ],
    );

    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = [
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [],
            "logs_complete": false,
        }),
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 102,
            "block_hash": canonical_hash(102),
            "parent_hash": canonical_hash(101),
            "timestamp_ns": block_ts_ns(102),
            "logs": [],
        }),
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 103,
            "block_hash": canonical_hash(103),
            "parent_hash": canonical_hash(102),
            "timestamp_ns": block_ts_ns(103),
            "logs": [rpc_log_json(103, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 9, None)],
            "logs_complete": true,
        }),
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 104,
            "block_hash": canonical_hash(104),
            "parent_hash": canonical_hash(103),
            "timestamp_ns": block_ts_ns(104),
            "logs": [rpc_log_json(104, None, MARKET_B_ADDR, &[TRADE_TOPIC], 0, 1, None)],
            "logs_complete": false,
        }),
    ]
    .iter()
    .map(|v| format!("{v}\n"))
    .collect::<String>();

    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://incomplete-finalized");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("EOF"), "{err:#}");

    // Fallback logs() and canonical header verification ran ONLY for
    // logs_complete=false blocks 101 and 104; complete blocks 102 and 103 made
    // zero fallback RPC calls.
    assert_eq!(*fallback.logs_calls.borrow(), vec![(101, 101), (104, 104)]);
    assert_eq!(*fallback.block_calls.borrow(), vec![101, 104]);
    assert!(fallback.prefetch_calls.borrow().is_empty());

    assert_eq!(
        finalized_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=5 count=1",
            "trade MARKET_A log=9 count=2",
            "snapshot MARKET_A count=2",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=2 count=3",
            "trade MARKET_B log=1 count=1",
        ]
    );
    assert_eq!(
        proposed_sink.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=5 count=1",
            "trade MARKET_A log=9 count=2",
            "trade MARKET_A log=2 count=3",
            "trade MARKET_B log=1 count=1",
            "snapshot MARKET_A count=3",
            "snapshot MARKET_B count=1",
        ]
    );
}

#[tokio::test]
async fn incomplete_proposed_block_skips_speculative_application() {
    let dir = TempDir::new("incomplete_proposed");
    let settings = engine_settings(dir.path());
    let fallback = CountingLogSource::default();
    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    // Case 1: only an incomplete ProposedBlock arrives before EOF -> zero speculative trades.
    let partial_only = format!(
        "{}\n",
        json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
            "logs_complete": false,
        })
    );
    let mut stream = ChainEventStream::from_reader(partial_only.as_bytes(), "test://partial-only");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("EOF"), "{err:#}");
    assert_eq!(
        proposed_sink.take(),
        vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
    );

    // Case 2: incomplete ProposedBlock 101 + complete ProposedBlock 102 + complete FinalizedBlock 101.
    // Partial 101 is skipped (no speculative publish and no resync on finalization);
    // once 101 finalizes, 101 forwards cleanly and queued complete proposal 102 drains next.
    let dir2 = TempDir::new("incomplete_proposed_then_finalize");
    let settings2 = engine_settings(dir2.path());
    let mut engine2 = Engine::open(FilteredVenue::new(), &fallback, &settings2, START)
        .await
        .unwrap();
    let mut finalized_sink2 = RecordingSink::default();
    engine2
        .record_to(&fallback, &settings2, &mut finalized_sink2, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = [
        json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
            "logs_complete": false,
        }),
        json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": 102,
            "block_hash": canonical_hash(102),
            "parent_hash": canonical_hash(101),
            "timestamp_ns": block_ts_ns(102),
            "logs": [rpc_log_json(102, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 3, None)],
            "logs_complete": true,
        }),
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [
                rpc_log_json(101, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None),
                rpc_log_json(101, None, MARKET_B_ADDR, &[TRADE_TOPIC], 0, 2, None),
            ],
        }),
    ]
    .iter()
    .map(|v| format!("{v}\n"))
    .collect::<String>();

    let mut stream2 = ChainEventStream::from_reader(wire.as_bytes(), "test://partial-then-fin");
    let proposed_sink2 = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine2,
        &fallback,
        &settings2,
        &mut stream2,
        &mut finalized_sink2,
        proposed_sink2.clone(),
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("EOF"), "{err:#}");
    assert!(fallback.logs_calls.borrow().is_empty());
    assert_eq!(
        finalized_sink2.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=1 count=1",
            "trade MARKET_B log=2 count=1",
        ]
    );
    assert_eq!(
        proposed_sink2.take(),
        vec![
            "snapshot MARKET_A count=0",
            "snapshot MARKET_B count=0",
            "trade MARKET_A log=1 count=1",
            "trade MARKET_B log=2 count=1",
            "trade MARKET_A log=3 count=2",
        ]
    );
}

#[tokio::test]
async fn incomplete_finalized_block_rejects_mismatched_rpc_log_hash() {
    let dir = TempDir::new("incomplete_mismatched_log_hash");
    let settings = engine_settings(dir.path());
    let mut fallback = CountingLogSource::default();
    // Fallback block(101) returns canonical_hash(101), but eth_getLogs returns
    // a log tagged with a different fork hash.
    fallback.block_logs.insert(
        101,
        vec![make_rpc_log(
            101,
            Some(&canonical_hash(999)),
            MARKET_A_ADDR,
            &[TRADE_TOPIC],
            0,
            5,
            None,
        )],
    );

    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = format!(
        "{}\n",
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [],
            "logs_complete": false,
        })
    );
    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://mismatch-log-hash");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();

    assert!(
        format!("{err:#}").contains("does not match expected finalized hash"),
        "expected log blockHash mismatch error, got: {err:#}"
    );
    assert_eq!(engine.last_block().number, 100);
    assert_eq!(engine.next_block(), 101);
    assert_eq!(*fallback.block_calls.borrow(), vec![101]);
    assert_eq!(*fallback.logs_calls.borrow(), vec![(101, 101)]);
    assert_eq!(
        finalized_sink.take(),
        vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
    );
    assert_eq!(
        proposed_sink.take(),
        vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
    );
}

#[tokio::test]
async fn incomplete_finalized_block_rejects_missing_rpc_log_hash() {
    let dir = TempDir::new("incomplete_missing_log_hash");
    let settings = engine_settings(dir.path());
    let mut fallback = CountingLogSource::default();
    fallback.block_logs.insert(
        101,
        vec![make_rpc_log(
            101,
            None,
            MARKET_A_ADDR,
            &[TRADE_TOPIC],
            0,
            5,
            None,
        )],
    );

    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = format!(
        "{}\n",
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [],
            "logs_complete": false,
        })
    );
    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://missing-log-hash");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();

    assert!(
        format!("{err:#}").contains("missing blockHash"),
        "expected missing blockHash error, got: {err:#}"
    );
    assert_eq!(engine.last_block().number, 100);
    assert_eq!(engine.next_block(), 101);
    assert_eq!(*fallback.block_calls.borrow(), vec![101]);
    assert_eq!(*fallback.logs_calls.borrow(), vec![(101, 101)]);
}

#[tokio::test]
async fn incomplete_finalized_block_rejects_mismatched_or_lagging_rpc_header() {
    let wire = format!(
        "{}\n",
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [],
            "logs_complete": false,
        })
    );

    // Case 1: fallback RPC serves a different block hash for 101 while eth_getLogs
    // would return []. Must fail fast before calling logs() and never record empty 101.
    let dir1 = TempDir::new("incomplete_mismatched_header");
    let settings1 = engine_settings(dir1.path());
    let mut mismatched = CountingLogSource::default();
    mismatched
        .block_hash_overrides
        .insert(101, canonical_hash(999));
    let mut engine1 = Engine::open(FilteredVenue::new(), &mismatched, &settings1, START)
        .await
        .unwrap();
    let mut finalized_sink1 = RecordingSink::default();
    engine1
        .record_to(&mismatched, &settings1, &mut finalized_sink1, START)
        .await
        .unwrap();
    mismatched.reset_counts();

    let mut stream1 = ChainEventStream::from_reader(wire.as_bytes(), "test://mismatched-header");
    let err1 = follow_event_stream(
        &mut engine1,
        &mismatched,
        &settings1,
        &mut stream1,
        &mut finalized_sink1,
        RecordingSink::default(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err1:#}").contains("hash mismatch"),
        "expected RPC header hash mismatch, got: {err1:#}"
    );
    assert_eq!(engine1.last_block().number, 100);
    assert_eq!(*mismatched.block_calls.borrow(), vec![101]);
    assert!(
        mismatched.logs_calls.borrow().is_empty(),
        "fallback logs() must not be called when canonical header check fails"
    );

    // Case 2: fallback RPC lags behind block 101 and returns an error from block(101).
    let dir2 = TempDir::new("incomplete_lagging_header");
    let settings2 = engine_settings(dir2.path());
    let mut lagging = CountingLogSource::default();
    lagging.failing_blocks.insert(101);
    let mut engine2 = Engine::open(FilteredVenue::new(), &lagging, &settings2, START)
        .await
        .unwrap();
    let mut finalized_sink2 = RecordingSink::default();
    engine2
        .record_to(&lagging, &settings2, &mut finalized_sink2, START)
        .await
        .unwrap();
    lagging.reset_counts();

    let mut stream2 = ChainEventStream::from_reader(wire.as_bytes(), "test://lagging-header");
    let err2 = follow_event_stream(
        &mut engine2,
        &lagging,
        &settings2,
        &mut stream2,
        &mut finalized_sink2,
        RecordingSink::default(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err2:#}").contains("Block requested not found"),
        "expected lagging RPC header error, got: {err2:#}"
    );
    assert_eq!(engine2.last_block().number, 100);
    assert_eq!(*lagging.block_calls.borrow(), vec![101]);
    assert!(
        lagging.logs_calls.borrow().is_empty(),
        "fallback logs() must not be called when RPC lags behind header"
    );
}

#[tokio::test]
async fn incomplete_finalized_block_accepts_verified_empty_rpc_result() {
    let dir = TempDir::new("incomplete_verified_empty");
    let settings = engine_settings(dir.path());
    let fallback = CountingLogSource::default();

    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let wire = format!(
        "{}\n",
        json!({
            "schema_version": 1,
            "type": "FinalizedBlock",
            "block_number": 101,
            "block_hash": canonical_hash(101),
            "parent_hash": canonical_hash(100),
            "timestamp_ns": block_ts_ns(101),
            "logs": [],
            "logs_complete": false,
        })
    );
    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://verified-empty");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();

    assert!(format!("{err:#}").contains("EOF"), "{err:#}");
    assert_eq!(engine.last_block().number, 101);
    assert_eq!(engine.last_block().hash, canonical_hash(101));
    assert_eq!(engine.next_block(), 102);
    assert_eq!(*fallback.block_calls.borrow(), vec![101]);
    assert_eq!(*fallback.logs_calls.borrow(), vec![(101, 101)]);
    assert_eq!(
        finalized_sink.take(),
        vec!["snapshot MARKET_A count=0", "snapshot MARKET_B count=0"]
    );
}

#[tokio::test]
async fn fallback_rpc_deduplicates_overlapping_filter_logs_and_rejects_conflicting_positions() {
    let filters = FilteredVenue::new().log_filters();

    // Case 1: identical log repeated (e.g. overlapping RPC filters, mixed hex case)
    // is cleanly deduplicated to one log.
    let mut dup_fallback = CountingLogSource::default();
    let first = make_rpc_log(
        101,
        Some(&canonical_hash(101)),
        MARKET_A_ADDR,
        &[TRADE_TOPIC],
        0,
        5,
        None,
    );
    let mut repeated_mixed_case = make_rpc_log(
        101,
        Some(&canonical_hash(101).to_ascii_uppercase()),
        &MARKET_A_ADDR.to_ascii_uppercase(),
        &[&TRADE_TOPIC.to_ascii_uppercase()],
        0,
        5,
        None,
    );
    repeated_mixed_case.transaction_hash = first.transaction_hash.to_ascii_uppercase();
    dup_fallback.block_logs.insert(
        101,
        vec![
            first,
            repeated_mixed_case,
            make_rpc_log(
                101,
                Some(&canonical_hash(101)),
                MARKET_B_ADDR,
                &[TRADE_TOPIC],
                0,
                6,
                None,
            ),
        ],
    );
    let push_dup = PushLogSource::new(&dup_fallback);
    push_dup.remember_block(BlockRef {
        number: 101,
        hash: canonical_hash(101),
        timestamp_ns: block_ts_ns(101),
    });
    let deduped = push_dup.logs(&filters, 101, 101).await.unwrap();
    assert_eq!(deduped.len(), 2);
    assert_eq!(deduped[0].log_index, "0x5");
    assert_eq!(deduped[1].log_index, "0x6");

    // Case 2: two distinct logs colliding at the same (block, tx_idx, log_idx)
    // fail fast rather than silently keeping one.
    let mut conflict_fallback = CountingLogSource::default();
    let mut conflicting = make_rpc_log(
        101,
        Some(&canonical_hash(101)),
        MARKET_A_ADDR,
        &[TRADE_TOPIC],
        0,
        5,
        None,
    );
    conflicting.data = "0xdeadbeef".into();
    conflict_fallback.block_logs.insert(
        101,
        vec![
            make_rpc_log(
                101,
                Some(&canonical_hash(101)),
                MARKET_A_ADDR,
                &[TRADE_TOPIC],
                0,
                5,
                None,
            ),
            conflicting,
        ],
    );
    let push_conflict = PushLogSource::new(&conflict_fallback);
    push_conflict.remember_block(BlockRef {
        number: 101,
        hash: canonical_hash(101),
        timestamp_ns: block_ts_ns(101),
    });
    let err = push_conflict.logs(&filters, 101, 101).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("conflicting logs"),
        "expected conflicting logs error, got: {err:#}"
    );

    // Case 3: log reporting a blockNumber outside the requested range fails fast.
    let mut out_of_range_fallback = CountingLogSource::default();
    out_of_range_fallback.block_logs.insert(
        101,
        vec![make_rpc_log(
            102,
            Some(&canonical_hash(102)),
            MARKET_A_ADDR,
            &[TRADE_TOPIC],
            0,
            1,
            None,
        )],
    );
    let push_oor = PushLogSource::new(&out_of_range_fallback);
    let err = push_oor.logs(&filters, 101, 101).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("outside requested range"),
        "expected out-of-range blockNumber error, got: {err:#}"
    );
}

#[tokio::test]
async fn event_stream_read_timeout_fails_fast_on_silent_stream() {
    // Silent half-open connection: peer writes one heartbeat, then stays silent.
    let (mut writer, reader) = tokio::io::duplex(1024);
    let mut stream = ChainEventStream::from_reader(reader, "test://silent")
        .with_read_timeout(Duration::from_millis(50));

    let heartbeat = "{\"schema_version\":1,\"type\":\"Heartbeat\",\"timestamp_ns\":42}\n";
    writer.write_all(heartbeat.as_bytes()).await.unwrap();
    match stream.next_event().await.unwrap() {
        ChainEvent::Heartbeat { timestamp_ns } => assert_eq!(timestamp_ns, 42),
        other => panic!("unexpected event: {other:?}"),
    }

    // Keep `writer` alive without sending more data; next_event must time out.
    let err = stream.next_event().await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("chain event stream silent for") && msg.contains("test://silent"),
        "expected silent stream timeout error, got: {msg}"
    );
    drop(writer);

    // Mid-frame stall (partial JSON without newline) must also time out.
    let (mut partial_writer, partial_reader) = tokio::io::duplex(1024);
    let mut partial_stream = ChainEventStream::from_reader(partial_reader, "test://partial-stall")
        .with_read_timeout(Duration::from_millis(50));
    partial_writer
        .write_all(br#"{"schema_version":1,"type":"Heartbeat""#)
        .await
        .unwrap();
    let err = partial_stream.next_event().await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("chain event stream silent for") && msg.contains("test://partial-stall"),
        "expected silent timeout on stalled partial frame, got: {msg}"
    );
    drop(partial_writer);
}

#[tokio::test]
async fn proposed_log_cache_full_of_future_proposals_still_applies_base_plus_one() {
    let dir = TempDir::new("proposed_cache_eviction");
    let settings = engine_settings(dir.path());
    let fallback = CountingLogSource::default();
    let mut engine = Engine::open(FilteredVenue::new(), &fallback, &settings, START)
        .await
        .unwrap();
    let mut finalized_sink = RecordingSink::default();
    engine
        .record_to(&fallback, &settings, &mut finalized_sink, START)
        .await
        .unwrap();
    fallback.reset_counts();

    let mut wire = String::new();
    // Fill proposed_logs to capacity with future proposals at heights > START + 1.
    for i in 0..PROPOSED_LOG_CACHE_LIMIT {
        let h = START + 2 + (i as u64);
        wire.push_str(&format!(
            "{}\n",
            json!({
                "schema_version": 1,
                "type": "ProposedBlock",
                "block_number": h,
                "block_hash": canonical_hash(h),
                "parent_hash": canonical_hash(h - 1),
                "timestamp_ns": block_ts_ns(h),
                "logs": [rpc_log_json(h, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
            })
        ));
    }
    // Now deliver the missing START + 1 proposal; it must be drained/applied rather than evicted.
    wire.push_str(&format!(
        "{}\n",
        json!({
            "schema_version": 1,
            "type": "ProposedBlock",
            "block_number": START + 1,
            "block_hash": canonical_hash(START + 1),
            "parent_hash": canonical_hash(START),
            "timestamp_ns": block_ts_ns(START + 1),
            "logs": [rpc_log_json(START + 1, None, MARKET_A_ADDR, &[TRADE_TOPIC], 0, 1, None)],
        })
    ));

    let mut stream = ChainEventStream::from_reader(wire.as_bytes(), "test://cache-eviction");
    let proposed_sink = RecordingSink::default();
    let err = follow_event_stream(
        &mut engine,
        &fallback,
        &settings,
        &mut stream,
        &mut finalized_sink,
        proposed_sink.clone(),
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("EOF"), "{err:#}");

    let events = proposed_sink.take();
    assert!(
        events.iter().any(|e| e == "trade MARKET_A log=1 count=1"),
        "expected START+1 proposal to be applied rather than evicted, got: {events:?}"
    );
}
