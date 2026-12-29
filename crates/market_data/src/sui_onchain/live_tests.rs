//! The real [`run::run`] path end to end against a live full node: a bounded
//! run, real Avro segments, read back. Ignored by default, since it reads
//! from the network:
//!
//! ```sh
//! SUI_GRPC_URL=https://fullnode.mainnet.sui.io:443 \
//!     cargo test -p monte-market-data --lib sui_onchain::live_tests -- \
//!     --ignored --nocapture
//! ```
//!
//! The venue records one row per event of the Aftermath Perpetuals events
//! module and counts them in its snapshot. It decodes nothing: it stands in
//! for a real venue so the engine, the run, and the files are exercised on
//! real checkpoints.
use super::run::{self, RunConfig};
use super::source::{CheckpointSource, GrpcCheckpointSource};
use super::{
    CHECKPOINT_FIELD, CheckpointOutput, CheckpointRef, EVENT_INDEX_FIELD, EVENT_SUB_INDEX_FIELD,
    EventFilter, RowKey, SuiVenue,
};
use crate::aftermath_perps::events::EVENTS_MODULE;
use crate::onchain::{DatasetSpec, Datasets, HeldMarkets, MarketKey, Seed};
use crate::test_env::with_env;
use anyhow::Result;
use apache_avro::{Reader, Schema, types::Value as AvroValue};
use monte_engine::MarketDataUpdate;
use monte_venues::sui::chain::{ChainEvent, CheckpointFeed};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::LazyLock;

static ROW: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"PerpsEvent","fields":[
            {"name":"timestampNs","type":"long"},
            {"name":"eventType","type":"string"},
            {"name":"transactionDigest","type":"string"},
            {"name":"contentsBytes","type":"long"},
            {"name":"checkpoint","type":"long"},
            {"name":"eventIndex","type":"long"},
            {"name":"eventSubIndex","type":"long"},
            {"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#,
    )
    .unwrap()
});
static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"PerpsEventCount","fields":[
            {"name":"timestampNs","type":"long"},
            {"name":"snapshotCheckpoint","type":"long"},
            {"name":"snapshotCheckpointDigest","type":"string"},
            {"name":"events","type":"long"},
            {"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#,
    )
    .unwrap()
});

const DIR: &str = "events";
const DEFINITION: &str = r#"{"module":"aftermath-perps-events"}"#;

/// One row per event of [`EVENTS_MODULE`], in one market.
struct EventLog {
    markets: Vec<MarketKey>,
    /// Rows emitted for each checkpoint applied, by sequence number.
    emitted: Rc<RefCell<BTreeMap<u64, u64>>>,
}

impl SuiVenue for EventLog {
    /// Events applied so far.
    type State = i64;

    fn exchange(&self) -> &'static str {
        "SUI_EVENT_LOG"
    }
    fn market_type(&self) -> &'static str {
        "perp"
    }
    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "sui_event_log",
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
        EventFilter::prefixes([format!("{EVENTS_MODULE}::")])
    }
    fn empty_state(&self) -> i64 {
        0
    }
    async fn seed(&self, _: &Path, _: Option<&CheckpointRef>) -> Result<Option<Seed<i64>>> {
        Ok(None)
    }
    fn apply_checkpoint(
        &mut self,
        state: &mut i64,
        checkpoint: &CheckpointRef,
        events: &[ChainEvent],
        _: &HeldMarkets,
    ) -> Result<CheckpointOutput> {
        let mut output = CheckpointOutput::default();
        for event in events {
            *state += 1;
            let row = AvroValue::Record(vec![
                (
                    "timestampNs".into(),
                    AvroValue::Long(checkpoint.timestamp_ns),
                ),
                (
                    "eventType".into(),
                    AvroValue::String(event.event_type.clone()),
                ),
                (
                    "transactionDigest".into(),
                    AvroValue::String(event.transaction_digest.clone()),
                ),
                (
                    "contentsBytes".into(),
                    AvroValue::Long(event.contents.len() as i64),
                ),
            ]);
            output.row(0, event, 0, row);
        }
        self.emitted
            .borrow_mut()
            .insert(checkpoint.sequence, events.len() as u64);
        Ok(output)
    }
    fn snapshot(
        &self,
        state: &i64,
        _: usize,
        at: &CheckpointRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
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
            ("events".into(), AvroValue::Long(*state)),
        ])))
    }
    fn live_snapshot(&self, _: &i64, _: usize, _: i64) -> Option<MarketDataUpdate> {
        None
    }
}

fn segments(dir: PathBuf) -> Vec<PathBuf> {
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
                false if path.extension().is_some_and(|ext| ext == "avro") => found.push(path),
                false => {}
            }
        }
    }
    found.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    found
}

fn read(path: &Path) -> (BTreeMap<String, String>, Vec<AvroValue>) {
    let reader = Reader::new(fs::File::open(path).unwrap()).unwrap();
    let header = reader
        .user_metadata()
        .iter()
        .map(|(key, value)| (key.clone(), String::from_utf8(value.clone()).unwrap()))
        .collect();
    (header, reader.map(Result::unwrap).collect())
}

#[tokio::test]
#[ignore = "reads mainnet checkpoints over the network; set SUI_GRPC_URL"]
async fn a_bounded_run_records_real_checkpoints_into_segments() {
    const CHECKPOINTS: u64 = 300;
    let url = std::env::var("SUI_GRPC_URL").expect("SUI_GRPC_URL");
    let probe = GrpcCheckpointSource::new(CheckpointFeed::connect(url.trim()).unwrap())
        .with_in_flight(1)
        .unwrap();
    // End a little below the newest, so the checkpoint after the run exists
    // and the run can tell whether it closed its last window.
    let end = probe.latest_sequence().await.unwrap() - 5;
    let start = end + 1 - CHECKPOINTS;
    let root = std::env::temp_dir().join(format!("sui_onchain_live_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let (start_text, end_text) = (start.to_string(), end.to_string());
    let root_text = root.to_string_lossy().into_owned();
    let mut configured = None;
    with_env(
        &[
            ("MARKET_DATA_ROOT", Some(root_text.as_str())),
            ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
            ("START_CHECKPOINT", Some(start_text.as_str())),
            ("END_CHECKPOINT", Some(end_text.as_str())),
            // One-minute segments: a few hundred checkpoints span a minute
            // or two, and only a closed window is written.
            ("SEGMENT_SECONDS", Some("60")),
            // Other recorders share the public node: one request at a time.
            ("SUI_CHECKPOINTS_IN_FLIGHT", Some("1")),
            ("FOLLOW", None),
            ("START_BLOCK", None),
            ("END_BLOCK", None),
            ("BATCH_CHECKPOINTS", None),
            ("AVRO_CODEC", None),
        ],
        || {
            configured = Some((
                RunConfig::from_env().unwrap(),
                GrpcCheckpointSource::from_env().unwrap(),
            ))
        },
    );
    let (config, source) = configured.unwrap();
    let emitted = Rc::new(RefCell::new(BTreeMap::new()));
    let venue = EventLog {
        markets: vec![MarketKey {
            dir: DIR.into(),
            instrument: "AFTERMATH_PERPS.EVENTS".into(),
            symbol: "EVENTS".into(),
            definition: Some(DEFINITION.into()),
        }],
        emitted: emitted.clone(),
    };
    let started = std::time::Instant::now();
    run::run(venue, &source, &config, "sui-onchain-live-test")
        .await
        .unwrap();
    eprintln!(
        "recorded checkpoints {start}..={end} in {:.1} s, {} requests retried",
        started.elapsed().as_secs_f64(),
        source.retries()
    );
    let applied = emitted.borrow().clone();
    assert_eq!(
        applied.keys().copied().collect::<Vec<_>>(),
        (start..=end).collect::<Vec<_>>(),
        "every checkpoint applied once, in order"
    );

    let venue_root = root.join("sui_event_log");
    let incremental = segments(venue_root.join("incremental").join(DIR));
    let snapshots = segments(venue_root.join("snapshot").join(DIR));
    assert!(!incremental.is_empty(), "no window closed");
    assert_eq!(incremental.len(), snapshots.len());
    let mut previous: Option<RowKey> = None;
    let mut rows_read = 0u64;
    let mut last_through = start - 1;
    for (path, snapshot_path) in incremental.iter().zip(&snapshots) {
        assert_eq!(path.file_name(), snapshot_path.file_name());
        let (header, rows) = read(path);
        let (snapshot_header, snapshot_rows) = read(snapshot_path);
        let through: u64 = header["last_checkpoint"].parse().unwrap();
        let digest = &header["last_checkpoint_digest"];
        assert_eq!(
            header.get("market_definition").map(String::as_str),
            Some(DEFINITION)
        );
        assert_eq!(
            snapshot_header["last_checkpoint"],
            header["last_checkpoint"]
        );
        assert_eq!(&snapshot_header["last_checkpoint_digest"], digest);
        // Independent of the engine: the node's own digest for it.
        let fetched = source.checkpoint(through).await.unwrap();
        assert_eq!(&fetched.digest, digest, "{}", path.display());
        let window_end: i64 = header["window_end_ns"].parse().unwrap();
        assert!((fetched.timestamp_ms as i64) * 1_000_000 < window_end);
        let after = source.checkpoint(through + 1).await.unwrap();
        assert!((after.timestamp_ms as i64) * 1_000_000 >= window_end);
        for row in &rows {
            let key = RowKey::of(row).expect("every row is keyed");
            assert!(previous.is_none_or(|previous| previous < key), "{key:?}");
            assert!((last_through + 1..=through).contains(&key.checkpoint));
            assert_eq!(key.sub_index, 0);
            let AvroValue::Record(fields) = row else {
                unreachable!()
            };
            let field = |name: &str| &fields.iter().find(|(field, _)| field == name).unwrap().1;
            assert!(
                matches!(field("eventType"), AvroValue::String(t) if t.starts_with(EVENTS_MODULE))
            );
            assert_eq!(
                field("receivedTimestampNs"),
                &AvroValue::Union(0, Box::new(AvroValue::Null)),
                "a backfill receives nothing live"
            );
            for name in [CHECKPOINT_FIELD, EVENT_INDEX_FIELD, EVENT_SUB_INDEX_FIELD] {
                assert!(matches!(field(name), AvroValue::Long(_)), "{name}");
            }
            previous = Some(key);
        }
        let expected: u64 = applied
            .range(last_through + 1..=through)
            .map(|(_, n)| n)
            .sum();
        assert_eq!(rows.len() as u64, expected, "{}", path.display());
        rows_read += rows.len() as u64;
        eprintln!(
            "{}: {} rows, {} snapshot(s); last_checkpoint {through}, last_checkpoint_digest \
             {digest}, market_definition {}",
            path.file_name().unwrap().to_string_lossy(),
            rows.len(),
            snapshot_rows.len(),
            header["market_definition"],
        );
        last_through = through;
    }
    let total: u64 = applied.values().sum();
    eprintln!(
        "{} segments per dataset; {rows_read} rows read back through checkpoint \
         {last_through}; {total} matching events in all {CHECKPOINTS} checkpoints",
        incremental.len()
    );
    let _ = fs::remove_dir_all(&root);
}
