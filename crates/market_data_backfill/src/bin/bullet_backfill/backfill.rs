//! Streaming Bullet `v1/l2` + `v1/trades` -> Monte 15-minute Avro backfill.
//!
//! - Streams `v1/l2` one row group at a time and flushes completed segments as
//!   it goes, keeping peak memory well under 500 MB even on a full BTC day.
//! - Conflates onto Bullet's 100 ms `@depth100` schedule (at most 100 levels
//!   per side, with periodic >= 8 s full snapshots and UTC-minute quiet images).
//! - Treats any `v1/l2` snapshot arriving > 1 s after a UTC hour (or an epoch
//!   change) as the end of an archive hole: writes an empty `Snapshot` right
//!   after the last row before the hole, stays invalid until the new snapshot,
//!   keeps trades, and reports hole count and total hole duration.
//! - Compares each normal hourly snapshot against the rebuilt book and reports
//!   any differences.
//! - Filters emitted rows strictly by synthetic receive time inside
//!   `[write_start_ns, write_end_ns)` so back-to-back ranges `[a, b)` + `[b, c)`
//!   never collide and replay identically to `[a, c)`.
//! - Uses `v1/manifest.json` to distinguish "not published yet" from "missing"
//!   and fails if `trades` is absent while `l2` exists.

use crate::client::{ArchiveMarket, BulletArchiveClient};
use crate::parquet_reader::{
    BulletTradeRow, DECIMAL_SCALE, L2Group, first_l2_group, read_trades_parquet, stream_l2_groups,
};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::types::{Record, Value as AvroValue};
use apache_avro::{Codec, Schema, Writer};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, NaiveDate};
use monte_venues::bullet::{DEFINITION_SCHEMA_VERSION, MarketDefinition};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::Duration;

const BULLET_AVRO_SCHEMA: &str =
    include_str!("../../../../market_data/schemas/bullet_market_event.avsc");

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;
const US_PER_SEC: i64 = 1_000_000;
const US_PER_HOUR: i64 = 3_600 * US_PER_SEC;
const US_PER_BUCKET: i64 = 100_000; // 100 ms conflation schedule
const SNAPSHOT_INTERVAL_NS: i64 = 8 * NS_PER_SEC;
const QUIET_IMAGE_INTERVAL_NS: i64 = 60 * NS_PER_SEC;
/// If no later `v1/l2` row exists after `write_end_ns` and the last row is more
/// than 30 s before `write_end_ns`, treat the trailing gap as an archive hole.
const TRAILING_HOLE_THRESHOLD_NS: i64 = 30 * NS_PER_SEC;
/// Look back up to 1 hour before `write_start_ns` to find the seeding snapshot.
const SEED_LOOKBACK_US: i64 = US_PER_HOUR;
/// Maximum levels per side emitted, matching Bullet's `@depth100` feed.
pub(crate) const MAX_DEPTH_PER_SIDE: usize = 100;
/// Most prices the rebuilt book may hold per side, so a corrupt archive file cannot
/// exhaust memory.
pub(crate) const MAX_BOOK_LEVELS_PER_SIDE: usize = 200_000;
/// Fixed synthetic receive delay (106 ms = 86 ms median `recv - E` + 20 ms
/// median `E - T` from our 2026-12-26 live recordings). This is NOT a measured
/// receive timestamp; `data.bullet.xyz` archives contain only exchange time `T`.
pub(crate) const DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS: u64 = 106;

#[derive(Clone, Debug)]
pub(crate) struct BackfillConfig {
    pub market_data_root: PathBuf,
    pub symbols: Vec<String>,
    pub write_start_ns: i64,
    pub write_end_ns: i64,
    pub segment_duration: Duration,
    pub codec: Codec,
    pub synthetic_delay_ms: u64,
    pub overwrite: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct BackfillSummary {
    pub markets_written: usize,
    pub segments_written: usize,
    pub snapshots_written: usize,
    pub l2_updates_written: usize,
    pub trades_written: usize,
    pub holes: usize,
    pub hole_total_ns: i64,
    pub trailing_holes: usize,
    pub missing_l2_dates: Vec<NaiveDate>,
    pub hourly_snapshots_checked: usize,
    pub hourly_snapshot_mismatches: usize,
    pub hourly_snapshot_top100_mismatches: usize,
}

#[derive(Clone, Debug)]
enum EmittedPayload {
    Snapshot {
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
    L2Update {
        /// `(is_bid, price, size)` where `size == 0.0` removes/evicts the level.
        changes: Vec<(bool, f64, f64)>,
    },
    Trade {
        is_sell_aggressor: bool,
        price: f64,
        size: f64,
        trade_id: String,
    },
}

#[derive(Clone, Debug)]
struct EmittedRow {
    source_sequence: Option<i64>,
    event_ts_ns: Option<i64>,
    ts_ns: i64,
    recv_ns: i64,
    payload: EmittedPayload,
}

pub(crate) fn market_definition_from_archive(m: &ArchiveMarket) -> Result<MarketDefinition> {
    ensure!(
        m.quote_asset == "USD",
        "Bullet archive market {} has unsupported quoteAsset {}",
        m.symbol,
        m.quote_asset
    );
    let tick: f64 = m
        .tick_size
        .parse()
        .with_context(|| format!("invalid tickSize {:?} for {}", m.tick_size, m.symbol))?;
    let step: f64 = m
        .step_size
        .parse()
        .with_context(|| format!("invalid stepSize {:?} for {}", m.step_size, m.symbol))?;
    ensure!(
        tick.is_finite() && tick > 0.0 && step.is_finite() && step > 0.0,
        "non-positive tickSize/stepSize for {}",
        m.symbol
    );
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("BULLET.{}USDCP", m.base_asset),
        symbol: m.symbol.clone(),
        market_id: m.market_id,
        contract_type: "Perp".to_owned(),
        base: m.base_asset.clone(),
        quote: "USDC".to_owned(),
        tick_size: m.tick_size.clone(),
        quantity_step: m.step_size.clone(),
        min_quantity: m.step_size.clone(),
    })
}

fn top_100(
    bids: &BTreeMap<i128, i128>,
    asks: &BTreeMap<i128, i128>,
) -> (BTreeMap<i128, i128>, BTreeMap<i128, i128>) {
    let tb: BTreeMap<i128, i128> = bids
        .iter()
        .rev()
        .take(MAX_DEPTH_PER_SIDE)
        .map(|(&p, &s)| (p, s))
        .collect();
    let ta: BTreeMap<i128, i128> = asks
        .iter()
        .take(MAX_DEPTH_PER_SIDE)
        .map(|(&p, &s)| (p, s))
        .collect();
    (tb, ta)
}

fn diff_top_100(
    prev_b: &BTreeMap<i128, i128>,
    prev_a: &BTreeMap<i128, i128>,
    cur_b: &BTreeMap<i128, i128>,
    cur_a: &BTreeMap<i128, i128>,
) -> Vec<(bool, f64, f64)> {
    let mut changes = Vec::new();
    for (&p, &old_s) in prev_b {
        let new_s = cur_b.get(&p).copied().unwrap_or(0);
        if new_s != old_s {
            changes.push((true, p as f64 / DECIMAL_SCALE, new_s as f64 / DECIMAL_SCALE));
        }
    }
    for (&p, &new_s) in cur_b {
        if !prev_b.contains_key(&p) {
            changes.push((true, p as f64 / DECIMAL_SCALE, new_s as f64 / DECIMAL_SCALE));
        }
    }
    for (&p, &old_s) in prev_a {
        let new_s = cur_a.get(&p).copied().unwrap_or(0);
        if new_s != old_s {
            changes.push((
                false,
                p as f64 / DECIMAL_SCALE,
                new_s as f64 / DECIMAL_SCALE,
            ));
        }
    }
    for (&p, &new_s) in cur_a {
        if !prev_a.contains_key(&p) {
            changes.push((
                false,
                p as f64 / DECIMAL_SCALE,
                new_s as f64 / DECIMAL_SCALE,
            ));
        }
    }
    changes
}

fn levels_vec(map: &BTreeMap<i128, i128>, descending: bool) -> Vec<(f64, f64)> {
    if descending {
        map.iter()
            .rev()
            .map(|(&p, &s)| (p as f64 / DECIMAL_SCALE, s as f64 / DECIMAL_SCALE))
            .collect()
    } else {
        map.iter()
            .map(|(&p, &s)| (p as f64 / DECIMAL_SCALE, s as f64 / DECIMAL_SCALE))
            .collect()
    }
}

fn dates_covering(start_us: i64, end_us: i64) -> Result<Vec<NaiveDate>> {
    let start_dt = DateTime::from_timestamp_micros(start_us)
        .context("invalid start_us timestamp")?
        .date_naive();
    let end_dt = DateTime::from_timestamp_micros(end_us.saturating_sub(1))
        .context("invalid end_us timestamp")?
        .date_naive();
    let mut dates = Vec::new();
    let mut d = start_dt;
    while d <= end_dt {
        dates.push(d);
        d += ChronoDuration::days(1);
    }
    Ok(dates)
}

fn avro_level_record(price: f64, size: f64) -> AvroValue {
    AvroValue::Record(vec![
        ("price".to_owned(), AvroValue::Double(price)),
        ("size".to_owned(), AvroValue::Double(size)),
    ])
}

fn avro_row_record<'a>(
    schema: &'a Schema,
    seq: i64,
    pair: &str,
    inst_sym: &str,
    row: &EmittedRow,
) -> Result<Record<'a>> {
    let mut rec = Record::new(schema).context("failed creating MarketEvent Avro record")?;
    let (ev_enum_idx, ev_enum_sym, payload_val) = match &row.payload {
        EmittedPayload::Snapshot { bids, asks } => (
            1,
            "Snapshot",
            AvroValue::Union(
                0,
                Box::new(AvroValue::Record(vec![
                    (
                        "bids".to_owned(),
                        AvroValue::Array(
                            bids.iter().map(|&(p, s)| avro_level_record(p, s)).collect(),
                        ),
                    ),
                    (
                        "asks".to_owned(),
                        AvroValue::Array(
                            asks.iter().map(|&(p, s)| avro_level_record(p, s)).collect(),
                        ),
                    ),
                ])),
            ),
        ),
        EmittedPayload::L2Update { changes } => (
            2,
            "L2Update",
            AvroValue::Union(
                1,
                Box::new(AvroValue::Record(vec![(
                    "changes".to_owned(),
                    AvroValue::Array(
                        changes
                            .iter()
                            .map(|&(is_bid, p, s)| {
                                AvroValue::Record(vec![
                                    (
                                        "side".to_owned(),
                                        if is_bid {
                                            AvroValue::Enum(1, "Buy".to_owned())
                                        } else {
                                            AvroValue::Enum(2, "Sell".to_owned())
                                        },
                                    ),
                                    ("price".to_owned(), AvroValue::Double(p)),
                                    ("size".to_owned(), AvroValue::Double(s)),
                                ])
                            })
                            .collect(),
                    ),
                )])),
            ),
        ),
        EmittedPayload::Trade {
            is_sell_aggressor,
            price,
            size,
            trade_id,
        } => (
            3,
            "Trade",
            AvroValue::Union(
                2,
                Box::new(AvroValue::Record(vec![
                    (
                        "side".to_owned(),
                        if *is_sell_aggressor {
                            AvroValue::Enum(2, "Sell".to_owned())
                        } else {
                            AvroValue::Enum(1, "Buy".to_owned())
                        },
                    ),
                    ("price".to_owned(), AvroValue::Double(*price)),
                    ("size".to_owned(), AvroValue::Double(*size)),
                    ("tradeId".to_owned(), AvroValue::String(trade_id.clone())),
                    ("txHash".to_owned(), AvroValue::String(String::new())),
                ])),
            ),
        ),
    };

    rec.put(
        "eventType",
        AvroValue::Enum(ev_enum_idx, ev_enum_sym.to_owned()),
    );
    rec.put("sequenceNumber", AvroValue::Long(seq));
    rec.put(
        "sourceSequence",
        match row.source_sequence {
            Some(v) => AvroValue::Union(1, Box::new(AvroValue::Long(v))),
            None => AvroValue::Union(0, Box::new(AvroValue::Null)),
        },
    );
    rec.put(
        "eventTimestampNs",
        match row.event_ts_ns {
            Some(v) => AvroValue::Union(1, Box::new(AvroValue::Long(v))),
            None => AvroValue::Union(0, Box::new(AvroValue::Null)),
        },
    );
    rec.put("timestampNs", AvroValue::Long(row.ts_ns));
    rec.put("receivedTimestampNs", AvroValue::Long(row.recv_ns));
    rec.put("category", AvroValue::String("perp".to_owned()));
    rec.put("pair", AvroValue::String(pair.to_owned()));
    rec.put("symbol", AvroValue::String(inst_sym.to_owned()));
    rec.put("payload", payload_val);
    Ok(rec)
}

fn segment_path(root: &Path, pair: &str, seg_start_ns: i64, seg_end_ns: i64) -> PathBuf {
    let dt = DateTime::from_timestamp_nanos(seg_start_ns);
    root.join("bullet")
        .join("perp")
        .join("events")
        .join(pair)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
        .join(format!("{seg_start_ns}_{seg_end_ns}.avro"))
}

/// Streaming UTC-aligned Avro segment writer that keeps only one segment open
/// in memory/disk at a time and strictly filters `recv_ns` to `[write_start_ns, write_end_ns)`.
struct StreamingSegmentWriter<'a> {
    schema: &'a Schema,
    root: PathBuf,
    pair: String,
    inst: String,
    inst_sym: String,
    def_json: Vec<u8>,
    codec: Codec,
    seg_ns: i64,
    write_start_ns: i64,
    write_end_ns: i64,
    delay_ms: u64,
    overwrite: bool,
    seq: i64,
    active: Option<(i64, PathBuf, PathBuf, Writer<'a, File>)>,
    /// Buffer rows until we see at least one real book/trade row so an empty range writes nothing.
    deferred_until_real: Vec<EmittedRow>,
    has_real_row: bool,
    pub segments_written: usize,
    pub snapshots_written: usize,
    pub l2_updates_written: usize,
    pub trades_written: usize,
}

impl<'a> StreamingSegmentWriter<'a> {
    fn new(schema: &'a Schema, cfg: &BackfillConfig, def: &MarketDefinition) -> Result<Self> {
        let seg_ns = i64::try_from(cfg.segment_duration.as_nanos())
            .context("segment_duration overflows i64")?;
        ensure!(seg_ns > 0, "segment_duration must be positive");
        let inst_sym = def
            .instrument
            .strip_prefix("BULLET.")
            .unwrap_or(&def.instrument)
            .to_owned();
        Ok(Self {
            schema,
            root: cfg.market_data_root.clone(),
            pair: def.symbol.clone(),
            inst: def.instrument.clone(),
            inst_sym,
            def_json: serde_json::to_vec(def)?,
            codec: cfg.codec,
            seg_ns,
            write_start_ns: cfg.write_start_ns,
            write_end_ns: cfg.write_end_ns,
            delay_ms: cfg.synthetic_delay_ms,
            overwrite: cfg.overwrite,
            seq: 0,
            active: None,
            deferred_until_real: Vec::new(),
            has_real_row: false,
            segments_written: 0,
            snapshots_written: 0,
            l2_updates_written: 0,
            trades_written: 0,
        })
    }

    fn is_real(row: &EmittedRow) -> bool {
        match &row.payload {
            EmittedPayload::Snapshot { bids, asks } => !bids.is_empty() || !asks.is_empty(),
            EmittedPayload::L2Update { changes } => !changes.is_empty(),
            EmittedPayload::Trade { .. } => true,
        }
    }

    fn write_row(&mut self, row: EmittedRow) -> Result<()> {
        if row.recv_ns < self.write_start_ns || row.recv_ns >= self.write_end_ns {
            return Ok(());
        }
        if !self.has_real_row {
            if Self::is_real(&row) {
                self.has_real_row = true;
                let buffered = std::mem::take(&mut self.deferred_until_real);
                for b in buffered {
                    self.write_row_direct(b)?;
                }
                self.write_row_direct(row)?;
            } else {
                self.deferred_until_real.push(row);
            }
            return Ok(());
        }
        self.write_row_direct(row)
    }

    fn close_active(&mut self) -> Result<()> {
        if let Some((_, tmp, final_path, mut writer)) = self.active.take() {
            writer.flush()?;
            drop(writer);
            fs::rename(&tmp, &final_path)?;
            self.segments_written += 1;
        }
        Ok(())
    }

    fn write_row_direct(&mut self, row: EmittedRow) -> Result<()> {
        let bucket_start = row.recv_ns.div_euclid(self.seg_ns) * self.seg_ns;
        let seg_start = bucket_start.max(self.write_start_ns);
        let seg_end = (bucket_start + self.seg_ns).min(self.write_end_ns);
        if self
            .active
            .as_ref()
            .is_some_and(|(s, _, _, _)| *s != seg_start)
        {
            self.close_active()?;
        }
        if self.active.is_none() {
            let final_path = segment_path(&self.root, &self.pair, seg_start, seg_end);
            if final_path.exists() && !self.overwrite {
                bail!(
                    "refusing to overwrite existing segment {} (set BULLET_BACKFILL_OVERWRITE=true to replace)",
                    final_path.display()
                );
            }
            if let Some(parent) = final_path.parent() {
                fs::create_dir_all(parent)?;
            }
            let tmp = final_path.with_extension(format!("avro.tmp.{}", std::process::id()));
            let file = File::create(&tmp)?;
            let mut writer = Writer::with_codec(self.schema, file, self.codec);
            writer.add_user_metadata("pair".to_owned(), self.pair.as_bytes())?;
            writer.add_user_metadata("schema_version".to_owned(), b"v1")?;
            writer.add_user_metadata("instrument".to_owned(), self.inst.as_bytes())?;
            writer.add_user_metadata("market_definition".to_owned(), self.def_json.clone())?;
            writer.add_user_metadata(
                "synthetic_receive_delay_ms".to_owned(),
                self.delay_ms.to_string().into_bytes(),
            )?;
            self.active = Some((seg_start, tmp, final_path, writer));
        }

        self.seq += 1;
        match row.payload {
            EmittedPayload::Snapshot { .. } => self.snapshots_written += 1,
            EmittedPayload::L2Update { .. } => self.l2_updates_written += 1,
            EmittedPayload::Trade { .. } => self.trades_written += 1,
        }
        let rec = avro_row_record(self.schema, self.seq, &self.pair, &self.inst_sym, &row)?;
        let (_, _, _, writer) = self.active.as_mut().expect("active writer");
        writer.append(rec)?;
        Ok(())
    }

    fn finish(mut self, flush_deferred: bool) -> Result<(usize, usize, usize, usize, bool)> {
        if flush_deferred && !self.has_real_row && !self.deferred_until_real.is_empty() {
            let buffered = std::mem::take(&mut self.deferred_until_real);
            for b in buffered {
                self.write_row_direct(b)?;
            }
            self.has_real_row = true;
        }
        self.close_active()?;
        Ok((
            self.segments_written,
            self.snapshots_written,
            self.l2_updates_written,
            self.trades_written,
            self.has_real_row,
        ))
    }
}

// Decode one trade file at a time, advancing only as book output permits.
// A recovery tomorrow may still invalidate a book in yesterday's segment.
struct TradeDays<'a> {
    paths: std::vec::IntoIter<PathBuf>,
    symbol: &'a str,
    min_us: i64,
    max_us: i64,
    rows: std::vec::IntoIter<BulletTradeRow>,
}

impl TradeDays<'_> {
    fn next_through(&mut self, max_us: i64) -> Result<Option<BulletTradeRow>> {
        while self.rows.as_slice().is_empty() {
            let Some(path) = self.paths.next() else {
                return Ok(None);
            };
            self.rows = Default::default();
            self.rows =
                read_trades_parquet(&path, self.symbol, self.min_us, self.max_us)?.into_iter();
        }
        if self.rows.as_slice()[0].ts_us > max_us {
            return Ok(None);
        }
        Ok(self.rows.next())
    }
}

impl L2Group {
    fn snapshot_book(&self) -> (BTreeMap<i128, i128>, BTreeMap<i128, i128>) {
        let (mut bids, mut asks) = (BTreeMap::new(), BTreeMap::new());
        for &(is_bid, p, size) in &self.levels {
            if size > 0 {
                (if is_bid { &mut bids } else { &mut asks }).insert(p, size);
            }
        }
        (bids, asks)
    }
}

/// End of the 100 ms bucket holding `ts_ns`, when the book update that includes it is due.
fn bucket_end_ns(ts_ns: i64) -> i64 {
    let bucket_ns = US_PER_BUCKET * 1_000;
    (ts_ns.div_euclid(bucket_ns) + 1) * bucket_ns
}

/// Incremental streaming processor for one market: handles 100 ms conflation,
/// top-100 cap, hole detection (>1 s mid-hour snapshots & epoch changes),
/// hourly snapshot verification, UTC-minute quiet images, and trade merging.
struct MarketStreamProcessor<'a> {
    writer: StreamingSegmentWriter<'a>,
    trades: TradeDays<'a>,
    write_start_ns: i64,
    write_end_ns: i64,
    delay_ns: i64,

    bids: BTreeMap<i128, i128>,
    asks: BTreeMap<i128, i128>,
    prev_top_b: BTreeMap<i128, i128>,
    prev_top_a: BTreeMap<i128, i128>,
    cur_epoch: Option<String>,
    valid: bool,

    cur_bucket: Option<i64>,
    bucket_last_ts_ns: i64,
    bucket_last_seq: u64,
    bucket_dirty: bool,

    last_l2_ts_ns: Option<i64>,
    last_emitted_recv_ns: Option<i64>,
    /// Start of the 8 s wait for the next full snapshot. Archive snapshots restart it,
    /// so an import that begins later writes the same rows.
    snapshot_clock_ns: Option<i64>,
    last_snap_recv_ns: Option<i64>,
    last_trade_ts_ns: Option<i64>,
    opening_handled: bool,

    pub holes: usize,
    pub hole_total_ns: i64,
    pub trailing_holes: usize,
    pub hourly_snapshots_checked: usize,
    pub hourly_snapshot_mismatches: usize,
    pub hourly_snapshot_top100_mismatches: usize,
}

impl<'a> MarketStreamProcessor<'a> {
    fn new(
        writer: StreamingSegmentWriter<'a>,
        trades: TradeDays<'a>,
        write_start_ns: i64,
        write_end_ns: i64,
        delay_ns: i64,
    ) -> Self {
        Self {
            writer,
            trades,
            write_start_ns,
            write_end_ns,
            delay_ns,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            prev_top_b: BTreeMap::new(),
            prev_top_a: BTreeMap::new(),
            cur_epoch: None,
            valid: false,
            cur_bucket: None,
            bucket_last_ts_ns: 0,
            bucket_last_seq: 0,
            bucket_dirty: false,
            last_l2_ts_ns: None,
            last_emitted_recv_ns: None,
            snapshot_clock_ns: None,
            last_snap_recv_ns: None,
            last_trade_ts_ns: None,
            opening_handled: false,
            holes: 0,
            hole_total_ns: 0,
            trailing_holes: 0,
            hourly_snapshots_checked: 0,
            hourly_snapshot_mismatches: 0,
            hourly_snapshot_top100_mismatches: 0,
        }
    }

    fn emit_trades_up_to(&mut self, max_recv_ns: i64) -> Result<()> {
        let through_us = max_recv_ns.saturating_sub(self.delay_ns).div_euclid(1000);
        while let Some(tr) = self.trades.next_through(through_us)? {
            let ts_ns = tr.ts_us * 1_000;
            let recv_ns = ts_ns + self.delay_ns;
            self.last_trade_ts_ns = Some(ts_ns);
            let row = EmittedRow {
                source_sequence: None,
                event_ts_ns: Some(ts_ns),
                ts_ns,
                recv_ns,
                payload: EmittedPayload::Trade {
                    is_sell_aggressor: tr.is_sell_aggressor,
                    price: tr.price,
                    size: tr.size,
                    trade_id: tr.trade_id,
                },
            };
            self.writer.write_row(row)?;
        }
        Ok(())
    }

    fn emit_book_row(&mut self, row: EmittedRow) -> Result<()> {
        if let Some(last_recv_ns) = self.last_emitted_recv_ns {
            ensure!(
                row.recv_ns >= last_recv_ns,
                "book row received at {} would follow one received at {last_recv_ns}",
                row.recv_ns
            );
        }
        self.emit_trades_up_to(row.recv_ns)?;
        self.last_emitted_recv_ns = Some(row.recv_ns);
        self.writer.write_row(row)
    }

    /// Emit deterministic UTC-minute quiet-period images between `last_snap_recv_ns` and `up_to_recv_ns`.
    ///
    /// A trade arrives before the 100 ms book update that includes it. An image between the
    /// two would restore size the trade already took, so it waits for that update, as in the
    /// live recorder.
    fn emit_quiet_images(&mut self, up_to_recv_ns: i64) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        let Some(last_r) = self.last_snap_recv_ns else {
            return Ok(());
        };
        let next_minute =
            |ns: i64| (ns.div_euclid(QUIET_IMAGE_INTERVAL_NS) + 1) * QUIET_IMAGE_INTERVAL_NS;
        let mut due_ns = next_minute(last_r);
        while due_ns < up_to_recv_ns && due_ns < self.write_end_ns {
            self.emit_trades_up_to(due_ns)?;
            let includes_trades_ns = self
                .last_trade_ts_ns
                .map_or(due_ns, |ts_ns| bucket_end_ns(ts_ns) + self.delay_ns);
            if includes_trades_ns > due_ns {
                due_ns = includes_trades_ns;
                continue;
            }
            let row = EmittedRow {
                source_sequence: None,
                event_ts_ns: None,
                ts_ns: due_ns,
                recv_ns: due_ns,
                payload: EmittedPayload::Snapshot {
                    bids: levels_vec(&self.prev_top_b, true),
                    asks: levels_vec(&self.prev_top_a, false),
                },
            };
            self.last_snap_recv_ns = Some(due_ns);
            self.emit_book_row(row)?;
            due_ns = next_minute(due_ns);
        }
        Ok(())
    }

    fn ensure_opening_handled(
        &mut self,
        next_event_recv_ns: i64,
        next_event_ts_ns: i64,
    ) -> Result<()> {
        if self.opening_handled {
            return Ok(());
        }
        if next_event_recv_ns < self.write_start_ns {
            return Ok(());
        }
        self.opening_handled = true;
        if self.valid {
            // Always emit a complete opening snapshot at write_start_ns (whether on a whole
            // minute or mid-minute) so replay never begins with L2Update rows without a book.
            if self.last_snap_recv_ns != Some(self.write_start_ns) {
                let row = EmittedRow {
                    source_sequence: None,
                    event_ts_ns: None,
                    ts_ns: self.write_start_ns,
                    recv_ns: self.write_start_ns,
                    payload: EmittedPayload::Snapshot {
                        bids: levels_vec(&self.prev_top_b, true),
                        asks: levels_vec(&self.prev_top_a, false),
                    },
                };
                self.last_snap_recv_ns = Some(self.write_start_ns);
                self.emit_book_row(row)?;
            }
        } else if next_event_ts_ns > self.write_start_ns {
            // Opening gap: no valid book at write_start_ns and first valid snapshot is late.
            let row = EmittedRow {
                source_sequence: None,
                event_ts_ns: None,
                ts_ns: self.write_start_ns,
                recv_ns: self.write_start_ns,
                payload: EmittedPayload::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                },
            };
            self.emit_book_row(row)?;
        }
        Ok(())
    }

    /// Emit the pending 100 ms bucket, stamped at the bucket's end. When a new book follows
    /// inside the same bucket, `replaced_at_ns` stamps it at that moment instead, so the old
    /// book is never received after the one that replaces it.
    fn flush_bucket(&mut self, replaced_at_ns: Option<i64>) -> Result<()> {
        if self.cur_bucket.take().is_none() {
            return Ok(());
        }
        if !self.bucket_dirty || !self.valid {
            self.bucket_dirty = false;
            return Ok(());
        }
        self.bucket_dirty = false;
        let (tb, ta) = top_100(&self.bids, &self.asks);
        let changes = diff_top_100(&self.prev_top_b, &self.prev_top_a, &tb, &ta);
        let bucket_end_ns = bucket_end_ns(self.bucket_last_ts_ns);
        let due_ns = replaced_at_ns
            .map_or(bucket_end_ns, |ns| bucket_end_ns.min(ns))
            .max(self.bucket_last_ts_ns);
        let force_snap = self
            .snapshot_clock_ns
            .is_none_or(|start_ns| due_ns - start_ns >= SNAPSHOT_INTERVAL_NS);
        if changes.is_empty() && !force_snap {
            return Ok(());
        }
        let flush_recv_ns = due_ns + self.delay_ns;
        self.ensure_opening_handled(flush_recv_ns, self.bucket_last_ts_ns)?;
        self.emit_quiet_images(flush_recv_ns)?;
        let row = if force_snap {
            self.snapshot_clock_ns = Some(due_ns);
            self.last_snap_recv_ns = Some(flush_recv_ns);
            EmittedRow {
                source_sequence: Some(self.bucket_last_seq as i64),
                event_ts_ns: Some(self.bucket_last_ts_ns),
                ts_ns: self.bucket_last_ts_ns,
                recv_ns: flush_recv_ns,
                payload: EmittedPayload::Snapshot {
                    bids: levels_vec(&tb, true),
                    asks: levels_vec(&ta, false),
                },
            }
        } else {
            EmittedRow {
                source_sequence: Some(self.bucket_last_seq as i64),
                event_ts_ns: Some(self.bucket_last_ts_ns),
                ts_ns: self.bucket_last_ts_ns,
                recv_ns: flush_recv_ns,
                payload: EmittedPayload::L2Update { changes },
            }
        };
        self.prev_top_b = tb;
        self.prev_top_a = ta;
        self.emit_book_row(row)
    }

    fn emit_hole_invalidation(&mut self, hole_start_ns: i64, hole_end_ns: i64) -> Result<()> {
        // Count hole if it overlaps [write_start_ns, write_end_ns).
        let clamped_start = hole_start_ns.max(self.write_start_ns);
        let clamped_end = hole_end_ns.min(self.write_end_ns);
        if clamped_end > clamped_start {
            self.holes += 1;
            self.hole_total_ns += clamped_end - clamped_start;
        }
        let inv_ts_ns = hole_start_ns.saturating_add(1);
        // A quiet opening may not have emitted any book yet. Preserve its pre-hole state
        // at write_start_ns before this invalidation clears it.
        self.ensure_opening_handled(inv_ts_ns + self.delay_ns, inv_ts_ns)?;
        let min_recv = self
            .last_emitted_recv_ns
            .map_or(inv_ts_ns + self.delay_ns, |r| r.saturating_add(1));
        let inv_recv_ns = (inv_ts_ns + self.delay_ns).max(min_recv);
        self.valid = false;
        self.bids.clear();
        self.asks.clear();
        self.prev_top_b.clear();
        self.prev_top_a.clear();
        self.snapshot_clock_ns = None;
        self.last_snap_recv_ns = None;
        let row = EmittedRow {
            source_sequence: None,
            event_ts_ns: None,
            ts_ns: inv_ts_ns,
            recv_ns: inv_recv_ns,
            payload: EmittedPayload::Snapshot {
                bids: Vec::new(),
                asks: Vec::new(),
            },
        };
        self.emit_book_row(row)
    }

    fn long_silence_before(&self, ts_ns: i64) -> bool {
        self.valid
            && self
                .last_l2_ts_ns
                .is_some_and(|prev| ts_ns.saturating_sub(prev) > TRAILING_HOLE_THRESHOLD_NS)
    }

    fn on_group(&mut self, g: L2Group) -> Result<()> {
        let ts_ns = g.ts_us * 1_000;
        let bkt = g.ts_us.div_euclid(US_PER_BUCKET);
        let is_mid_hour_snap = g.is_snapshot && g.ts_us.rem_euclid(US_PER_HOUR) > US_PER_SEC;
        let epoch_changed = self
            .cur_epoch
            .as_deref()
            .is_some_and(|e| e != g.epoch.as_str());

        // Flush previous 100 ms bucket if bucket changed or a hole/snapshot is starting.
        let ends_book = is_mid_hour_snap || epoch_changed;
        if ends_book || self.cur_bucket.is_some_and(|prev| prev != bkt) {
            self.flush_bucket(ends_book.then_some(ts_ns))?;
        }

        if g.is_snapshot {
            let (snap_b, snap_a) = g.snapshot_book();

            if is_mid_hour_snap || epoch_changed {
                // Mid-hour (>1s after hour) snapshot or epoch change marks the END of a hole.
                let hole_start_ns = self.last_l2_ts_ns.unwrap_or(self.write_start_ns);
                if self.valid || self.last_l2_ts_ns.is_some() {
                    self.emit_hole_invalidation(hole_start_ns, ts_ns)?;
                } else {
                    // First snapshot itself is >1s after write_start_ns -> opening hole.
                    let clamped_end = ts_ns.min(self.write_end_ns);
                    if clamped_end > self.write_start_ns {
                        self.holes += 1;
                        self.hole_total_ns += clamped_end - self.write_start_ns;
                    }
                }
            } else if self.valid {
                // Normal hourly snapshot: compare with rebuilt book before replacing!
                let differs = snap_b != self.bids || snap_a != self.asks;
                if differs && self.long_silence_before(ts_ns) {
                    // Hourly snapshot after >30 s of silence that differs from the rebuilt book
                    // indicates missed updates during that silent stretch -> treat as a hole.
                    let hole_start_ns = self.last_l2_ts_ns.unwrap_or(self.write_start_ns);
                    self.emit_hole_invalidation(hole_start_ns, ts_ns)?;
                } else {
                    self.hourly_snapshots_checked += 1;
                    if differs {
                        self.hourly_snapshot_mismatches += 1;
                        if top_100(&snap_b, &snap_a) != top_100(&self.bids, &self.asks) {
                            self.hourly_snapshot_top100_mismatches += 1;
                        }
                    }
                }
            }

            self.bids = snap_b;
            self.asks = snap_a;
            self.cur_epoch = Some(g.epoch);
            self.snapshot_clock_ns = Some(bucket_end_ns(ts_ns));
            let was_valid = self.valid;
            let now_valid = !self.bids.is_empty() || !self.asks.is_empty();
            self.last_l2_ts_ns = Some(ts_ns);

            if !was_valid && now_valid {
                // Emit immediate snapshot when seeding or recovering from a hole.
                // It must come after the empty snapshot that ended the previous book.
                let (tb, ta) = top_100(&self.bids, &self.asks);
                let recv_ns = (ts_ns + self.delay_ns).max(
                    self.last_emitted_recv_ns
                        .map_or(i64::MIN, |r| r.saturating_add(1)),
                );
                self.ensure_opening_handled(recv_ns, ts_ns)?;
                self.valid = true;
                self.last_snap_recv_ns = Some(recv_ns);
                self.prev_top_b = tb.clone();
                self.prev_top_a = ta.clone();
                self.emit_book_row(EmittedRow {
                    source_sequence: Some(g.sequence as i64),
                    event_ts_ns: Some(ts_ns),
                    ts_ns,
                    recv_ns,
                    payload: EmittedPayload::Snapshot {
                        bids: levels_vec(&tb, true),
                        asks: levels_vec(&ta, false),
                    },
                })?;
            } else {
                self.valid = now_valid;
                if self.valid {
                    self.cur_bucket = Some(bkt);
                    self.bucket_last_ts_ns = ts_ns;
                    self.bucket_last_seq = g.sequence;
                    self.bucket_dirty = true;
                }
            }
        } else if self.valid && !epoch_changed {
            for &(is_bid, p, s) in &g.levels {
                let bk = if is_bid {
                    &mut self.bids
                } else {
                    &mut self.asks
                };
                if s > 0 {
                    bk.insert(p, s);
                    ensure!(
                        bk.len() <= MAX_BOOK_LEVELS_PER_SIDE,
                        "Bullet v1/l2 book exceeds cap of {MAX_BOOK_LEVELS_PER_SIDE} levels per side"
                    );
                } else {
                    bk.remove(&p);
                }
            }
            self.cur_bucket = Some(bkt);
            self.bucket_last_ts_ns = ts_ns;
            self.bucket_last_seq = g.sequence;
            self.bucket_dirty = true;
            self.last_l2_ts_ns = Some(ts_ns);
        } else if self.valid && epoch_changed {
            // Unexpected epoch switch on a delta without snapshot -> hole until next snapshot.
            let hole_start_ns = self.last_l2_ts_ns.unwrap_or(ts_ns);
            self.emit_hole_invalidation(hole_start_ns, ts_ns)?;
            self.cur_epoch = Some(g.epoch);
        }
        Ok(())
    }

    fn on_missing_l2_day(&mut self, date: NaiveDate) -> Result<()> {
        self.flush_bucket(None)?;
        let day_start_ns = date
            .and_hms_opt(0, 0, 0)
            .expect("midnight")
            .and_utc()
            .timestamp_nanos_opt()
            .context("missing day start overflows i64")?;
        let day_end_ns = (date + ChronoDuration::days(1))
            .and_hms_opt(0, 0, 0)
            .expect("next midnight")
            .and_utc()
            .timestamp_nanos_opt()
            .context("missing day end overflows i64")?;
        if self.valid {
            let hole_start_ns = self.last_l2_ts_ns.unwrap_or(day_start_ns);
            self.emit_hole_invalidation(hole_start_ns, day_end_ns)?;
        } else {
            let clamped_start = day_start_ns.max(self.write_start_ns);
            let clamped_end = day_end_ns.min(self.write_end_ns);
            if clamped_end > clamped_start {
                self.holes += 1;
                self.hole_total_ns += clamped_end - clamped_start;
            }
        }
        Ok(())
    }

    fn finish(
        mut self,
        lookahead: Option<L2Group>,
        archive_had_data: bool,
    ) -> Result<(
        usize,
        usize,
        usize,
        usize,
        bool,
        usize,
        i64,
        usize,
        usize,
        usize,
        usize,
    )> {
        let next_ends_book = lookahead.as_ref().is_some_and(|next| {
            let is_mid_hour_snap =
                next.is_snapshot && next.ts_us.rem_euclid(US_PER_HOUR) > US_PER_SEC;
            let epoch_changed = self
                .cur_epoch
                .as_deref()
                .is_some_and(|e| e != next.epoch.as_str());
            is_mid_hour_snap || epoch_changed
        });
        let replaced_at_ns = lookahead
            .as_ref()
            .filter(|_| next_ends_book)
            .map(|next| next.ts_us * 1_000);
        self.flush_bucket(replaced_at_ns)?;

        match lookahead {
            Some(next) => {
                let next_ts_ns = next.ts_us * 1_000;
                let hourly_hole = || {
                    if !next.is_snapshot || !self.long_silence_before(next_ts_ns) {
                        return false;
                    }
                    let (bids, asks) = next.snapshot_book();
                    bids != self.bids || asks != self.asks
                };
                if next_ends_book || hourly_hole() {
                    let hole_start_ns = self.last_l2_ts_ns.unwrap_or(self.write_start_ns);
                    if self.valid || self.last_l2_ts_ns.is_some() {
                        self.emit_hole_invalidation(hole_start_ns, next_ts_ns)?;
                    } else {
                        let clamped_end = next_ts_ns.min(self.write_end_ns);
                        if clamped_end > self.write_start_ns {
                            self.holes += 1;
                            self.hole_total_ns += clamped_end - self.write_start_ns;
                        }
                    }
                }
            }
            None => {
                if self.valid {
                    if let Some(last_ts_ns) = self.last_l2_ts_ns {
                        if self.write_end_ns - last_ts_ns > TRAILING_HOLE_THRESHOLD_NS {
                            self.emit_hole_invalidation(last_ts_ns, self.write_end_ns)?;
                            self.trailing_holes += 1;
                        }
                    }
                }
            }
        }

        self.ensure_opening_handled(self.write_end_ns, self.write_end_ns)?;
        self.emit_quiet_images(self.write_end_ns)?;
        self.emit_trades_up_to(self.write_end_ns.saturating_sub(1))?;
        let flush_deferred = archive_had_data && self.holes > 0;
        let (segs, snaps, l2s, trs, wrote_any) = self.writer.finish(flush_deferred)?;
        Ok((
            segs,
            snaps,
            l2s,
            trs,
            wrote_any,
            self.holes,
            self.hole_total_ns,
            self.trailing_holes,
            self.hourly_snapshots_checked,
            self.hourly_snapshot_mismatches,
            self.hourly_snapshot_top100_mismatches,
        ))
    }
}

fn div_ceil_i64(a: i64, b: i64) -> i64 {
    let q = a.div_euclid(b);
    let r = a.rem_euclid(b);
    if r == 0 { q } else { q + 1 }
}

pub(crate) async fn run_backfill(
    client: &mut BulletArchiveClient,
    cfg: &BackfillConfig,
) -> Result<BackfillSummary> {
    let all_markets = client.fetch_markets().await?;
    let manifest = client.fetch_manifest().await?;
    let by_sym: HashMap<String, ArchiveMarket> = all_markets
        .into_iter()
        .map(|m| (m.symbol.clone(), m))
        .collect();

    let delay_ns = i64::try_from(cfg.synthetic_delay_ms)
        .context("synthetic_delay_ms overflows i64")?
        .saturating_mul(NS_PER_MS);

    // Source exchange timestamps needed to cover receive times in [write_start_ns, write_end_ns).
    // Round exclusive upper bounds UP so sub-microsecond write_end_ns never drops a boundary row;
    // the exact receive-time filter in StreamingSegmentWriter enforces recv_ns < write_end_ns.
    let req_min_us = (cfg.write_start_ns - delay_ns).div_euclid(1_000);
    let l2_min_us = req_min_us - SEED_LOOKBACK_US;
    let l2_max_us = div_ceil_i64(cfg.write_end_ns - delay_ns, 1_000);
    // One bucket earlier: a trade just before the range can still postpone a minute image.
    let tr_min_us = req_min_us - US_PER_BUCKET;
    let tr_max_us = div_ceil_i64(cfg.write_end_ns - delay_ns, 1_000);

    let l2_dates = dates_covering(l2_min_us, l2_max_us)?;
    let requested_dates = dates_covering(
        cfg.write_start_ns.div_euclid(1_000),
        div_ceil_i64(cfg.write_end_ns, 1_000),
    )?;
    let trade_dates = dates_covering(tr_min_us, tr_max_us)?;
    let schema =
        Schema::parse_str(BULLET_AVRO_SCHEMA).context("failed parsing bullet_market_event.avsc")?;

    let mut summary = BackfillSummary::default();
    for sym in &cfg.symbols {
        let archive_market = by_sym
            .get(sym)
            .with_context(|| format!("unknown Bullet archive symbol {sym:?} in v1/markets.json"))?;
        let def = market_definition_from_archive(archive_market)?;

        // Fetch daily v1/l2 paths across l2_dates.
        let mut day_l2: Vec<(NaiveDate, Option<PathBuf>)> = Vec::with_capacity(l2_dates.len());
        let mut any_l2_exists = false;
        for &date in &l2_dates {
            let p = client.fetch_daily_parquet("l2", sym, date).await?;
            if p.is_some() {
                any_l2_exists = true;
            }
            day_l2.push((date, p));
        }

        // Validate all required files before opening output. Even a previous UTC
        // day can contribute trades received after the requested start.
        let mut paths = Vec::new();
        for (date, l2_opt) in &day_l2 {
            if trade_dates.contains(date) {
                match client.fetch_daily_parquet("trades", sym, *date).await? {
                    Some(tr_path) => paths.push(tr_path),
                    None if l2_opt.is_some() => {
                        if !manifest.has_date("trades", *date) {
                            bail!(
                                "Bullet trades for {sym} on {date} are not published yet in v1/manifest.json (v1/l2 exists)"
                            );
                        } else {
                            bail!(
                                "Bullet trades file for {sym} on {date} is missing (404) despite being listed in v1/manifest.json (v1/l2 exists)"
                            );
                        }
                    }
                    None => {}
                }
            }
        }
        let trades = TradeDays {
            paths: paths.into_iter(),
            symbol: sym,
            min_us: tr_min_us,
            max_us: tr_max_us,
            rows: Default::default(),
        };
        let writer = StreamingSegmentWriter::new(&schema, cfg, &def)?;
        let mut proc = MarketStreamProcessor::new(
            writer,
            trades,
            cfg.write_start_ns,
            cfg.write_end_ns,
            delay_ns,
        );
        let mut last_present_l2 = None;
        for (date, l2_opt) in &day_l2 {
            if let Some(l2_path) = l2_opt {
                last_present_l2 = Some(l2_path.clone());
                stream_l2_groups(l2_path, l2_min_us, l2_max_us, |g| {
                    proc.on_group(g)?;
                    Ok(true)
                })?;
            } else if requested_dates.contains(date) && any_l2_exists {
                // Missing v1/l2 day inside a requested range where the market has archive data:
                // mark as a hole (if after first listing) and list in summary, never carrying
                // the previous book across it.
                if last_present_l2.is_some() {
                    proc.on_missing_l2_day(*date)?;
                }
                if !summary.missing_l2_dates.contains(date) {
                    summary.missing_l2_dates.push(*date);
                }
            }
        }

        // Look ahead to the next v1/l2 row at or after l2_max_us (including the next UTC day)
        // so ranges ending inside an archive hole still invalidate the book at the hole start.
        let mut lookahead: Option<L2Group> = None;
        if let Some(last_path) = &last_present_l2 {
            lookahead = first_l2_group(last_path, l2_max_us)?;
        }
        if lookahead.is_none() {
            if let Some(&last_date) = l2_dates.last() {
                let next_date = last_date + ChronoDuration::days(1);
                if let Some(next_path) = client.fetch_daily_parquet("l2", sym, next_date).await? {
                    lookahead = first_l2_group(&next_path, l2_max_us)?;
                }
            }
        }

        let archive_had_data = any_l2_exists || lookahead.is_some();
        let (
            segs,
            snaps,
            l2s,
            trs,
            wrote_any,
            holes,
            hole_total_ns,
            trailing_holes,
            checked,
            mismatches,
            top100_mismatches,
        ) = proc.finish(lookahead, archive_had_data)?;

        summary.segments_written += segs;
        summary.snapshots_written += snaps;
        summary.l2_updates_written += l2s;
        summary.trades_written += trs;
        summary.holes += holes;
        summary.hole_total_ns += hole_total_ns;
        summary.trailing_holes += trailing_holes;
        summary.hourly_snapshots_checked += checked;
        summary.hourly_snapshot_mismatches += mismatches;
        summary.hourly_snapshot_top100_mismatches += top100_mismatches;
        if wrote_any {
            summary.markets_written += 1;
        }
    }
    Ok(summary)
}
