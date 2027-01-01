//! Throughput of the per-row buffer path, and live receive-to-publish
//! latency. Run with
//! `cargo test -p monte-market-data --release engine_row_throughput -- --ignored --nocapture`
//! or `engine_live_latency`.
use super::*;
use crate::onchain::{BlockOutput, DatasetSpec, Datasets, MarketKey, Seed, SeedTarget};
use apache_avro::Schema;
use monte_core::Side;
use monte_engine::MarketDataUpdate;
use monte_feed::TradeUpdate;
use serde_json::{Value as JsonValue, json};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    fs,
    sync::LazyLock,
};

const SECOND: i64 = 1_000_000_000;
const W0_S: i64 = 1_789_999_200;
/// Logs per block, so a run is dominated by the per-row path rather than by
/// block lookups or file writes.
const LOGS_PER_BLOCK: usize = 64;
const MARKETS: usize = 4;
const BLOCKS: u64 = 4_500;

static ROW: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(r#"{"type":"record","name":"Row","fields":[{"name":"block","type":"long"},{"name":"receivedTimestampNs","type":["null","long"],"default":null}]}"#)
        .unwrap()
});

fn timestamp_s(block: u64) -> i64 {
    W0_S + ((block as i64 - 1_000) * 2).div_euclid(5)
}

struct BenchSource;

impl LogSource for BenchSource {
    async fn logs(&self, _filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        let mut logs = Vec::with_capacity((to - from + 1) as usize * LOGS_PER_BLOCK);
        for block in from..=to {
            for index in 0..LOGS_PER_BLOCK {
                logs.push(RpcLog {
                    address: None,
                    topics: vec![],
                    data: "0x".into(),
                    block_number: format!("0x{block:x}"),
                    transaction_index: "0x0".into(),
                    log_index: format!("0x{index:x}"),
                    transaction_hash: "0x00".into(),
                    block_hash: Some(format!("0x{block:x}")),
                    block_timestamp: Some(format!("0x{:x}", timestamp_s(block))),
                    removed: Some(false),
                    received_timestamp_ns: None,
                });
            }
        }
        Ok(logs)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        Ok(BlockRef {
            number,
            hash: format!("0x{number:064x}"),
            timestamp_ns: timestamp_s(number) * SECOND,
        })
    }
}

/// Market dirs are contract addresses, so the key is a 42-character string:
/// what a clone-per-row would actually cost.
struct BenchVenue {
    markets: Vec<MarketKey>,
    /// Whether each row also goes out live as a trade.
    live: bool,
}

impl OnchainVenue for BenchVenue {
    type State = i64;

    fn exchange(&self) -> &'static str {
        "BENCH"
    }
    fn market_type(&self) -> &'static str {
        "spot"
    }
    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "bench",
            incremental: DatasetSpec {
                name: "incremental",
                schema: &ROW,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &ROW,
            },
        }
    }
    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }
    fn log_filters(&self) -> Vec<JsonValue> {
        vec![json!({})]
    }
    fn empty_state(&self) -> i64 {
        0
    }
    async fn seed(
        &self,
        _root: &std::path::Path,
        _target: SeedTarget<'_>,
    ) -> Result<Option<Seed<i64>>> {
        Ok(None)
    }
    fn apply_block(
        &mut self,
        state: &mut i64,
        block: &BlockRef,
        logs: &[RpcLog],
        _held: &crate::onchain::HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for (index, _) in logs.iter().enumerate() {
            *state += 1;
            let row =
                AvroValue::Record(vec![("block".into(), AvroValue::Long(block.number as i64))]);
            output.rows.push((index % MARKETS, row));
            if self.live {
                let trade = TradeUpdate::new(block.timestamp_ns as u64, Side::Buy, 1.0, 1.0);
                let instrument = self.markets[index % MARKETS].instrument.clone();
                output.live.push((
                    index % MARKETS,
                    MarketDataUpdate::trade_update(instrument, trade),
                ));
            }
        }
        Ok(output)
    }
    fn snapshot(
        &self,
        _state: &i64,
        _market: usize,
        at: &BlockRef,
        _timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        Ok(Some(AvroValue::Record(vec![(
            "block".into(),
            AvroValue::Long(at.number as i64),
        )])))
    }
    fn live_snapshot(&self, _: &i64, _: usize, _: i64) -> Option<MarketDataUpdate> {
        None
    }
}

struct NoLive;

impl LiveSink for NoLive {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &MarketKey,
        _: i64,
        _: i64,
        _: Vec<MarketDataUpdate>,
    ) {
    }
}

#[tokio::test]
#[ignore]
async fn engine_row_throughput() {
    let root = std::env::temp_dir().join(format!("onchain_bench_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let markets = (0..MARKETS)
        .map(|n| {
            let dir = format!("0x{:040x}", 0x1111_1111u64 + n as u64);
            MarketKey {
                instrument: format!("BENCH.M{n}"),
                symbol: format!("M{n}"),
                dir,
                definition: None,
            }
        })
        .collect();
    let settings = EngineSettings {
        root: &root,
        segment_ns: 900 * SECOND,
        snapshot_ns: 60 * SECOND,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow: false,
        write_in_background: false,
    };
    let source = BenchSource;
    let mut engine = Engine::open(
        BenchVenue {
            markets,
            live: false,
        },
        &source,
        &settings,
        1_000,
    )
    .await
    .unwrap();

    let started = std::time::Instant::now();
    engine
        .record_to(&source, &settings, &mut NoLive, 1_000 + BLOCKS - 1)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();
    let elapsed = started.elapsed();

    let rows = BLOCKS as usize * LOGS_PER_BLOCK;
    println!(
        "BENCH rows={rows} elapsed_ms={:.1} ns_per_row={:.1}",
        elapsed.as_secs_f64() * 1e3,
        elapsed.as_nanos() as f64 / rows as f64
    );
    let _ = fs::remove_dir_all(&root);
}

/// Blocks a live latency run applies.
const LIVE_BLOCKS: u64 = 2_000;

/// `published_ts_ns - received_ts_ns` of every envelope, through the real
/// NATS sink, with every log in a block going out live. Blocks come as fast
/// as the engine takes them, and each carries `LOGS_PER_BLOCK` events over
/// `MARKETS` markets, more than a typical KURU2 block, so the per-row work
/// and the markets published earlier in the block both weigh more than in
/// prod.
#[test]
#[ignore]
fn engine_live_latency() {
    use crate::latency_bench::{bench_vars, fake_nats, report};
    use crate::onchain::live::NatsLiveSink;
    let (nats_url, latencies) = fake_nats();
    let root = std::env::temp_dir().join(format!("onchain_live_bench_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    // Kept until the report: dropping it closes the connection, and with it
    // whatever the server has not read yet.
    let mut sink = None;
    crate::test_env::with_env(&bench_vars(&nats_url), || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let markets = (0..MARKETS)
                .map(|n| MarketKey {
                    instrument: format!("BENCH.M{n}"),
                    symbol: format!("M{n}"),
                    dir: format!("0x{:040x}", 0x1111_1111u64 + n as u64),
                    definition: None,
                })
                .collect();
            let settings = EngineSettings {
                root: &root,
                segment_ns: 900 * SECOND,
                snapshot_ns: 60 * SECOND,
                batch: 1,
                codec: Codec::Null,
                spool: None,
                follow: true,
                write_in_background: false,
            };
            let source = BenchSource;
            let venue = BenchVenue {
                markets,
                live: true,
            };
            let mut engine = Engine::open(venue, &source, &settings, 1_000)
                .await
                .unwrap();
            let sink = sink.insert(NatsLiveSink::from_env(
                "bench-market-data-writer",
                "bench",
                "default",
            ));
            engine.start_live(sink);
            engine
                .record_to(&source, &settings, sink, 1_000 + LIVE_BLOCKS - 1)
                .await
                .unwrap();
        });
    });
    let _ = fs::remove_dir_all(&root);
    report(LIVE_BLOCKS as usize * MARKETS, &latencies, None);
    drop(sink);
}

/// Four 900s windows at 0.4s per block.
const RT_BLOCKS: u64 = 9_000;
const RT_LOGS_PER_BLOCK: usize = 4;

/// Counts RPC round trips the way `RpcLogSource` would make them: logs cost one
/// request per batch, and a header costs one only when it misses the cache.
/// Blocks carrying logs are free, because `eth_getLogs` returns their
/// timestamp.
#[derive(Default)]
struct CountingSource {
    cached: RefCell<BTreeSet<u64>>,
    log_requests: Cell<usize>,
    header_requests: Cell<usize>,
}

impl LogSource for CountingSource {
    async fn logs(&self, _filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        self.log_requests.set(self.log_requests.get() + 1);
        let mut logs = Vec::new();
        for block in (from..=to).filter(|block| block % 5 == 0) {
            for index in 0..RT_LOGS_PER_BLOCK {
                logs.push(RpcLog {
                    address: None,
                    topics: vec![],
                    data: "0x".into(),
                    block_number: format!("0x{block:x}"),
                    transaction_index: "0x0".into(),
                    log_index: format!("0x{index:x}"),
                    transaction_hash: "0x00".into(),
                    block_hash: Some(format!("0x{block:x}")),
                    block_timestamp: Some(format!("0x{:x}", timestamp_s(block))),
                    removed: Some(false),
                    received_timestamp_ns: None,
                });
            }
        }
        Ok(logs)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        if self.cached.borrow_mut().insert(number) {
            self.header_requests.set(self.header_requests.get() + 1);
        }
        Ok(BlockRef {
            number,
            hash: format!("0x{number:064x}"),
            timestamp_ns: timestamp_s(number) * SECOND,
        })
    }

    async fn prefetch_blocks(&self, from: u64, to: u64) -> Result<()> {
        let mut cached = self.cached.borrow_mut();
        let missing = (from..=to)
            .filter(|number| !cached.contains(number))
            .count();
        for chunk in 0..missing.div_ceil(100) {
            let _ = chunk;
            self.header_requests.set(self.header_requests.get() + 1);
        }
        cached.extend(from..=to);
        Ok(())
    }
}

async fn round_trips() -> (usize, usize) {
    let root = std::env::temp_dir().join(format!("onchain_rt_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let markets = (0..MARKETS)
        .map(|n| MarketKey {
            instrument: format!("BENCH.M{n}"),
            symbol: format!("M{n}"),
            dir: format!("0x{:040x}", 0x1111_1111u64 + n as u64),
            definition: None,
        })
        .collect();
    let settings = EngineSettings {
        root: &root,
        segment_ns: 900 * SECOND,
        snapshot_ns: 60 * SECOND,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow: false,
        write_in_background: false,
    };
    let source = CountingSource::default();
    let venue = BenchVenue {
        markets,
        live: false,
    };
    let mut engine = Engine::open(venue, &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut NoLive, 1_000 + RT_BLOCKS - 1)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();
    let _ = fs::remove_dir_all(&root);
    (source.log_requests.get(), source.header_requests.get())
}

#[tokio::test]
#[ignore]
async fn engine_block_round_trips() {
    let (logs, headers) = round_trips().await;
    println!(
        "BENCH {:<34} blocks={RT_BLOCKS} round_trips={} (logs={logs} headers={headers}) \
         per_1k_blocks={:.1}",
        "kuru/crystal",
        logs + headers,
        (logs + headers) as f64 * 1_000.0 / RT_BLOCKS as f64,
    );
}
