//! Recovery of the fills that earlier runs missed.
//!
//! A watcher starts at the chain's latest block, so the fills of a restart are
//! skipped, yet they stay on chain. Once per run, this reads them back and
//! keeps those the archive lacks.
//!
//! They go through the same channel as live fills, with their own block time
//! and a receive time of now. Finalized segments are never rewritten. Stamping
//! them as received in the gap would also keep a feed without books looking
//! alive there, and a strategy would quote around the book from before it.
use super::{
    BlockHeader, ChainFillConfig, Deduplicator, DispatchedFill, EvmRpcClient, FillPollError,
    JsonValue, RpcLog, STALLED_RETRY, VENUE, WatchedTarget, fetch_block_header, fetch_range_fills,
    order_filled_v2_topic, parse_hex_u64,
};
use crate::avro_decode::read_rows;
use crate::avro_files::{discover_avro_files, parse_avro_file_name};
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use serde_json::json;
use std::collections::{BTreeSet, HashMap, HashSet, hash_map::Entry};
use std::path::{Path, PathBuf};
use tokio::sync::mpsc;
use tokio::time::Duration;

/// Attempts at a request that an otherwise healthy RPC refuses.
const ATTEMPTS: usize = 3;

/// Where to look for fills that earlier runs recorded.
#[derive(Clone, Debug)]
pub(in crate::pendle_lob) struct CatchUp {
    pub(in crate::pendle_lob) events_dir: PathBuf,
    /// Each instrument's directory in `events_dir`, by target index.
    pub(in crate::pendle_lob) market_dirs: Vec<String>,
    pub(in crate::pendle_lob) recording_start_ns: i64,
    /// How long before `recording_start_ns` to look.
    pub(in crate::pendle_lob) lookback: Duration,
}

impl CatchUp {
    /// The instrument's segments that earlier runs wrote within the lookback.
    fn segments(&self, target: usize) -> Result<Vec<PathBuf>> {
        let from_ns = self.window_start_ns();
        let root = self.events_dir.join(&self.market_dirs[target]);
        let mut paths = discover_avro_files(&root, from_ns, self.recording_start_ns)?;
        paths.retain(|path| start_ns(path).is_some_and(|start| start < self.recording_start_ns));
        Ok(paths)
    }

    fn window_start_ns(&self) -> i64 {
        let lookback = i64::try_from(self.lookback.as_nanos()).unwrap_or(i64::MAX);
        self.recording_start_ns.saturating_sub(lookback).max(0)
    }

    /// When the instrument's recording began, within the lookback. Fills from
    /// before it are not missing: nobody was recording them, or their segments
    /// are no longer here to compare with.
    fn since_ns(&self, target: usize) -> Result<i64> {
        let first = self.segments(target)?.iter().find_map(|p| start_ns(p));
        Ok(first.map_or(self.recording_start_ns, |start| {
            start.max(self.window_start_ns())
        }))
    }
}

fn start_ns(path: &Path) -> Option<i64> {
    parse_avro_file_name(path).map(|window| window.start_ns)
}

#[derive(Deserialize)]
struct Row {
    payload: Payload,
}

/// The payload union, read by branch index.
#[derive(Deserialize)]
enum Payload {
    Snapshot {},
    L2Update {},
    Trade {
        #[serde(rename = "tradeId")]
        trade_id: String,
    },
}

fn trade_ids(paths: &[PathBuf]) -> Result<HashSet<String>> {
    let mut ids = HashSet::new();
    for path in paths {
        read_rows(path, |row: Row| {
            if let Payload::Trade { trade_id } = row.payload {
                ids.insert(trade_id);
            }
            Ok(())
        })?;
    }
    Ok(ids)
}

/// A chain's recovery, ready to run once its start block is settled.
pub(super) struct ChainCatchUp {
    pub(super) catch_up: CatchUp,
    pub(super) cfg: ChainFillConfig,
    pub(super) rpc: EvmRpcClient,
    pub(super) yt_topic_words: Vec<String>,
    pub(super) targets_by_yt: HashMap<String, Vec<WatchedTarget>>,
    /// The block after which the live watcher took over.
    pub(super) start_block: u64,
    pub(super) start_hash: String,
}

impl ChainCatchUp {
    /// Failing here loses nothing that the next start cannot recover, so it is
    /// reported and never stops the recorder.
    pub(super) async fn run(self, tx: mpsc::Sender<Result<Vec<DispatchedFill>>>) {
        let chain_id = self.cfg.chain_id;
        match self.recover(&tx).await {
            Ok(0) => {}
            Ok(rows) => eprintln!(
                "{VENUE} chain {chain_id} recovered {rows} trade rows missing from the archive"
            ),
            Err(err) => eprintln!(
                "{err:#}; {VENUE} chain {chain_id} stopped looking for missed fills until the next start"
            ),
        }
    }

    async fn recover(&self, tx: &mpsc::Sender<Result<Vec<DispatchedFill>>>) -> Result<usize> {
        let mut since_ns = HashMap::new();
        for target in &self.cfg.targets {
            let index = target.target_index;
            since_ns.insert(index, self.catch_up.since_ns(index)?);
        }
        let Some(&oldest_ns) = since_ns.values().min() else {
            return Ok(0);
        };
        // A reorg that replaced the start block made the live watcher scan it.
        let start = self.header(self.start_block).await?;
        let unchanged = start.hash == self.start_hash;
        let to = self.start_block - u64::from(!unchanged && self.start_block > 0);

        let mut from = self.first_block_since(oldest_ns, to).await;
        let mut range = self.cfg.max_block_range;
        let mut archived: HashMap<usize, HashSet<String>> = HashMap::new();
        let mut rows = 0;
        while from <= to {
            let end = to.min(from + range - 1);
            let attempts = if range > 1 { 1 } else { ATTEMPTS };
            let blocks = match self.answer(attempts, || self.fill_blocks(from, end)).await {
                Ok(blocks) => blocks,
                // Providers cap the range at anything from 10 blocks up.
                Err(_) if range > 1 => {
                    range /= 2;
                    continue;
                }
                Err(err) => return Err(err),
            };
            for block in blocks {
                let mut fills = match self.answer(ATTEMPTS, || self.fills(block)).await {
                    Ok(fills) => fills,
                    Err(err) => {
                        eprintln!("{err:#}; fills of block {block} not recovered");
                        continue;
                    }
                };
                fills.retain(|fill| fill.block_ns >= since_ns[&fill.target_index]);
                for target in fills.iter().map(|f| f.target_index).collect::<HashSet<_>>() {
                    if let Entry::Vacant(entry) = archived.entry(target) {
                        let paths = self.catch_up.segments(target)?;
                        let ids = tokio::task::spawn_blocking(move || trade_ids(&paths))
                            .await
                            .context("reading archived fills panicked")??;
                        entry.insert(ids);
                    }
                }
                fills.retain(|f| !archived[&f.target_index].contains(&f.fill.trade_id));
                rows += fills.len();
                if !fills.is_empty() && tx.send(Ok(fills)).await.is_err() {
                    return Ok(rows);
                }
            }
            from = end + 1;
        }
        Ok(rows)
    }

    /// Wait out an RPC outage, but give up on a request that alone fails
    /// `attempts` times.
    async fn answer<T, F: Future<Output = Result<T>>>(
        &self,
        attempts: usize,
        call: impl Fn() -> F,
    ) -> Result<T> {
        let mut refusals = 0;
        loop {
            let err = match call().await {
                Ok(value) => return Ok(value),
                Err(err) => err,
            };
            let head = fetch_block_header(&self.rpc, self.cfg.chain_id, "latest").await;
            refusals += usize::from(head.is_ok());
            if refusals >= attempts {
                return Err(err);
            }
            tokio::time::sleep(STALLED_RETRY).await;
        }
    }

    async fn header(&self, number: u64) -> Result<BlockHeader> {
        let tag = format!("0x{number:x}");
        self.answer(ATTEMPTS, || async {
            fetch_block_header(&self.rpc, self.cfg.chain_id, &tag)
                .await?
                .with_context(|| format!("{VENUE} missing block {number}"))
        })
        .await
    }

    /// Whether `block` is at or after `since_ns`. One that the node cannot
    /// serve counts as older: nodes drop old blocks.
    async fn is_since(&self, since_ns: i64, block: u64) -> bool {
        match self.header(block).await {
            Ok(header) => header.timestamp_ns >= since_ns,
            Err(err) => {
                eprintln!("{err:#}; not recovering fills from block {block} or before");
                false
            }
        }
    }

    /// The first block at or after `since_ns`, or `to + 1`.
    async fn first_block_since(&self, since_ns: i64, to: u64) -> u64 {
        // Step back from the end first: a node can lack most of the chain.
        let (mut low, mut high, mut step) = (0, to + 1, 1);
        while low < high {
            let probe = high.saturating_sub(step).max(low);
            if self.is_since(since_ns, probe).await {
                high = probe;
                step *= 2;
            } else {
                low = probe + 1;
                break;
            }
        }
        while low < high {
            let probe = low + (high - low) / 2;
            if self.is_since(since_ns, probe).await {
                high = probe;
            } else {
                low = probe + 1;
            }
        }
        high
    }

    /// The blocks that hold fills. Reading logs by range, unlike the live
    /// watcher, is safe once the blocks are settled, and far cheaper.
    async fn fill_blocks(&self, from: u64, to: u64) -> Result<BTreeSet<u64>> {
        let filter = json!([{
            "address": self.cfg.limit_router,
            "fromBlock": format!("0x{from:x}"),
            "toBlock": format!("0x{to:x}"),
            "topics": [order_filled_v2_topic(), JsonValue::Null, JsonValue::Null, self.yt_topic_words],
        }]);
        let logs: Vec<RpcLog> = self.rpc.rpc("eth_getLogs", filter).await.with_context(|| {
            format!(
                "{VENUE} chain {} eth_getLogs blocks {from} to {to}",
                self.cfg.chain_id
            )
        })?;
        logs.iter()
            .map(|log| Ok(parse_hex_u64(&log.block_number)?))
            .collect()
    }

    async fn fills(&self, block: u64) -> Result<Vec<DispatchedFill>> {
        fetch_range_fills(
            &self.rpc,
            self.cfg.chain_id,
            &self.cfg.limit_router,
            &self.yt_topic_words,
            &self.targets_by_yt,
            &mut HashMap::new(),
            &mut Deduplicator::new(),
            block,
            block,
            None,
            None,
        )
        .await
        .map(|(fills, _)| fills)
        .map_err(|err| match err {
            FillPollError::Transient(err) | FillPollError::Fatal(err) => {
                anyhow!("{VENUE} chain {}: {err:#}", self.cfg.chain_id)
            }
        })
    }
}
