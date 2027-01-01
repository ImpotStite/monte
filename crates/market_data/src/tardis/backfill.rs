//! Tardis historical CSV backfill (`tardis_backfill`).
//!
//! For each configured `(exchange, symbol)` and each UTC day overlapping
//! `[write_start_ns, write_end_ns)`:
//! 1. Download (or open from `file://`) the day's `.csv.gz` files for
//!    `incremental_book_L2` (required), `trades` (optional), and `book_ticker`
//!    (optional).
//! 2. Stream-merge all three files in monotonic `(received_timestamp_ns,
//!    timestamp_ns, sort_rank)` order in O(book) memory.
//! 3. Maintain a `LocalBook` from 00:00 UTC so that when `write_start_ns` is
//!    mid-day, the first emitted row is a full seed `Snapshot`, and thereafter
//!    emit periodic 1-minute `Snapshot` rows into the event stream so replay
//!    can seed close to any start time.
//! 4. Write UTC-aligned `SEGMENT_SECONDS` (900s) Avro segments via
//!    `RotatingAvroWriter` and finalize at `write_end_ns`.

use super::config::{BackfillConfig, MarketConfig};
use super::csv::{BookTickerReader, L2Batch, L2BatchReader, TradeReader};
use super::events::{TardisEvent, TardisPayload};
use super::writer_spec;
use crate::local_book::LocalBook;
use crate::rotating_writer::RotatingAvroWriter;
use anyhow::{Context, Result, bail};
use apache_avro::Schema as AvroSchema;
use chrono::{Datelike, NaiveDate, TimeZone, Utc};
use reqwest::StatusCode;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Interval between periodic book snapshots written into the `events` stream.
pub(crate) const SNAPSHOT_INTERVAL_NS: i64 = 60 * 1_000_000_000;

const MAX_DOWNLOAD_ATTEMPTS: usize = 5;

pub(crate) struct BackfillApp {
    config: BackfillConfig,
    schema: &'static AvroSchema,
}

impl BackfillApp {
    pub(crate) fn new(config: BackfillConfig, schema: &'static AvroSchema) -> Self {
        Self { config, schema }
    }

    pub(crate) async fn run(&self) -> Result<()> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(60))
            .build()
            .context("failed to build Tardis datasets HTTP client")?;

        for market in &self.config.markets {
            self.backfill_market(&http, market).await?;
        }
        Ok(())
    }

    async fn backfill_market(&self, http: &reqwest::Client, market: &MarketConfig) -> Result<()> {
        let mut writer = RotatingAvroWriter::new(writer_spec(
            self.schema,
            self.config.avro_codec.codec(),
            &self.config.data_dir,
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        ));

        let days = utc_days_covering(self.config.write_start_ns, self.config.write_end_ns)?;
        let segment_duration_ns = self
            .config
            .segment_duration
            .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX));
        let mut state = MarketBackfillState::new(
            market.exchange.as_str().to_owned(),
            market.tardis_symbol.clone(),
            self.config.write_start_ns,
            self.config.write_end_ns,
            segment_duration_ns,
        );

        for day in days {
            let temp_dir = TempDayDir::new(market, day)?;
            let l2_path = self
                .fetch_csv_file(
                    http,
                    market,
                    "incremental_book_L2",
                    day,
                    temp_dir.path(),
                    true,
                )
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Tardis incremental_book_L2 missing for {}/{} on {day}",
                        market.exchange,
                        market.tardis_symbol
                    )
                })?;

            let trades_path = if market.has_trades {
                self.fetch_csv_file(http, market, "trades", day, temp_dir.path(), false)
                    .await?
            } else {
                None
            };

            let bbo_path = if market.has_book_ticker {
                self.fetch_csv_file(http, market, "book_ticker", day, temp_dir.path(), false)
                    .await?
            } else {
                None
            };

            let mut l2 = L2BatchReader::open(&l2_path)?;
            let mut trades = trades_path
                .as_deref()
                .map(|p| {
                    TradeReader::open(
                        p,
                        market.exchange.as_str().to_owned(),
                        market.tardis_symbol.clone(),
                    )
                })
                .transpose()?;
            let mut bbo = bbo_path
                .as_deref()
                .map(|p| {
                    BookTickerReader::open(
                        p,
                        market.exchange.as_str().to_owned(),
                        market.tardis_symbol.clone(),
                    )
                })
                .transpose()?;

            state.process_day(&mut l2, trades.as_mut(), bbo.as_mut(), &mut writer)?;
        }

        state.flush_trailing_snapshots(&mut writer)?;
        writer.close_at(self.config.write_end_ns)?;
        eprintln!(
            "Tardis backfill complete for {} ({}/{}): {} rows written",
            market.instrument, market.exchange, market.tardis_symbol, state.sequence_number
        );
        Ok(())
    }

    async fn fetch_csv_file(
        &self,
        http: &reqwest::Client,
        market: &MarketConfig,
        data_type: &str,
        day: NaiveDate,
        temp_dir: &Path,
        required: bool,
    ) -> Result<Option<PathBuf>> {
        let rel_path = format!(
            "{}/{}/{:04}/{:02}/{:02}/{}.csv.gz",
            market.exchange.as_str(),
            data_type,
            day.year(),
            day.month(),
            day.day(),
            market.tardis_symbol
        );

        if let Some(local_root) = self.config.datasets_url.strip_prefix("file://") {
            let path = PathBuf::from(local_root).join(&rel_path);
            if path.exists() {
                return Ok(Some(path));
            }
            if required {
                bail!("missing local Tardis CSV fixture {}", path.display());
            }
            return Ok(None);
        }

        let encoded_symbol = percent_encode_path_segment(&market.tardis_symbol);
        let url = format!(
            "{}/{}/{}/{:04}/{:02}/{:02}/{}.csv.gz",
            self.config.datasets_url,
            market.exchange.as_str(),
            data_type,
            day.year(),
            day.month(),
            day.day(),
            encoded_symbol
        );
        let dest = temp_dir.join(format!("{data_type}.csv.gz"));

        let mut backoff = Duration::from_millis(500);
        for attempt in 1..=MAX_DOWNLOAD_ATTEMPTS {
            let mut req = http.get(&url);
            if let Some(key) = self.config.api_key.as_deref() {
                req = req.bearer_auth(key);
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status == StatusCode::NOT_FOUND {
                        if required {
                            bail!("Tardis dataset {url} returned HTTP 404");
                        }
                        return Ok(None);
                    }
                    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                        if attempt == MAX_DOWNLOAD_ATTEMPTS {
                            bail!(
                                "Tardis dataset {url} failed with HTTP {status} after {attempt} attempts"
                            );
                        }
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(16));
                        continue;
                    }
                    if !status.is_success() {
                        let body = resp.text().await.unwrap_or_default();
                        bail!("Tardis dataset {url} returned HTTP {status}: {body}");
                    }

                    let mut resp = resp;
                    let mut file = File::create(&dest).with_context(|| {
                        format!("failed to create temp file {}", dest.display())
                    })?;
                    let mut stream_err: Option<reqwest::Error> = None;
                    loop {
                        match resp.chunk().await {
                            Ok(Some(bytes)) => file.write_all(&bytes)?,
                            Ok(None) => break,
                            Err(err) => {
                                stream_err = Some(err);
                                break;
                            }
                        }
                    }
                    if let Some(err) = stream_err {
                        drop(file);
                        let _ = std::fs::remove_file(&dest);
                        if attempt == MAX_DOWNLOAD_ATTEMPTS {
                            return Err(err).with_context(|| {
                                format!("failed reading response body from {url} after {attempt} attempts")
                            });
                        }
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(16));
                        continue;
                    }
                    file.flush()?;
                    return Ok(Some(dest));
                }
                Err(err) => {
                    if attempt == MAX_DOWNLOAD_ATTEMPTS {
                        return Err(err)
                            .with_context(|| format!("failed downloading Tardis dataset {url}"));
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(16));
                }
            }
        }
        unreachable!()
    }
}

struct MarketBackfillState {
    exchange: String,
    symbol: String,
    write_start_ns: i64,
    write_end_ns: i64,
    segment_duration_ns: Option<i64>,
    book: LocalBook,
    book_seeded: bool,
    last_book_venue_ts_ns: i64,
    last_written_ns: Option<i64>,
    emitted_initial_snapshot: bool,
    next_snapshot_ns: i64,
    sequence_number: i64,
}

impl MarketBackfillState {
    fn new(
        exchange: String,
        symbol: String,
        write_start_ns: i64,
        write_end_ns: i64,
        segment_duration_ns: Option<i64>,
    ) -> Self {
        Self {
            exchange,
            symbol,
            write_start_ns,
            write_end_ns,
            segment_duration_ns,
            book: LocalBook::default(),
            book_seeded: false,
            last_book_venue_ts_ns: write_start_ns,
            last_written_ns: None,
            emitted_initial_snapshot: false,
            next_snapshot_ns: write_start_ns.saturating_add(SNAPSHOT_INTERVAL_NS),
            sequence_number: 0,
        }
    }

    fn process_day(
        &mut self,
        l2: &mut L2BatchReader,
        mut trades: Option<&mut TradeReader>,
        mut bbo: Option<&mut BookTickerReader>,
        writer: &mut RotatingAvroWriter,
    ) -> Result<()> {
        let mut next_l2 = l2.next_batch()?;
        let mut next_trade =
            next_trade_in_window(&mut trades, self.write_start_ns, self.write_end_ns)?;
        let mut next_bbo = next_bbo_in_window(&mut bbo, self.write_start_ns, self.write_end_ns)?;

        loop {
            // Stop reading L2 once past write_end_ns.
            if next_l2
                .as_ref()
                .is_some_and(|b| b.received_timestamp_ns >= self.write_end_ns)
            {
                next_l2 = None;
            }

            let pick = pick_next(next_l2.as_ref(), next_trade.as_ref(), next_bbo.as_ref());
            match pick {
                None => break,
                Some(StreamPick::L2) => {
                    let batch = next_l2.take().expect("L2 present");
                    next_l2 = l2.next_batch()?;
                    self.handle_l2_batch(batch, writer)?;
                }
                Some(StreamPick::Bbo) => {
                    let event = next_bbo.take().expect("Bbo present");
                    next_bbo =
                        next_bbo_in_window(&mut bbo, self.write_start_ns, self.write_end_ns)?;
                    self.maybe_emit_seed_or_periodic_snapshot(event.received_timestamp_ns, writer)?;
                    self.write_event(&event, writer)?;
                }
                Some(StreamPick::Trade) => {
                    let event = next_trade.take().expect("Trade present");
                    next_trade =
                        next_trade_in_window(&mut trades, self.write_start_ns, self.write_end_ns)?;
                    self.maybe_emit_seed_or_periodic_snapshot(event.received_timestamp_ns, writer)?;
                    self.write_event(&event, writer)?;
                }
            }
        }
        Ok(())
    }

    fn handle_l2_batch(&mut self, batch: L2Batch, writer: &mut RotatingAvroWriter) -> Result<()> {
        if batch.is_snapshot {
            if batch.received_timestamp_ns > self.write_start_ns {
                self.maybe_emit_seed_or_periodic_snapshot(batch.received_timestamp_ns - 1, writer)?;
            }
            self.book.reset(&batch.bids, &batch.asks);
            self.book_seeded = true;
            self.last_book_venue_ts_ns = batch.timestamp_ns;

            if batch.received_timestamp_ns >= self.write_start_ns {
                let (bids, asks) = self.book.image();
                let event = TardisEvent {
                    timestamp_ns: batch.timestamp_ns,
                    received_timestamp_ns: batch.received_timestamp_ns,
                    exchange: self.exchange.clone(),
                    symbol: self.symbol.clone(),
                    payload: TardisPayload::Snapshot { bids, asks },
                };
                self.write_event(&event, writer)?;
                self.emitted_initial_snapshot = true;
                self.next_snapshot_ns = batch
                    .received_timestamp_ns
                    .saturating_add(SNAPSHOT_INTERVAL_NS);
            }
        } else {
            // Emit seed/periodic snapshot BEFORE mutating self.book so a
            // mid-day seed snapshot at write_start_ns never leaks future delta
            // state, and periodic snapshots aren't followed by a duplicate delta.
            if batch.received_timestamp_ns >= self.write_start_ns {
                self.maybe_emit_seed_or_periodic_snapshot(batch.received_timestamp_ns, writer)?;
            }
            self.book.apply(&batch.changes);
            self.last_book_venue_ts_ns = batch.timestamp_ns;

            if batch.received_timestamp_ns >= self.write_start_ns && !batch.changes.is_empty() {
                let event = TardisEvent {
                    timestamp_ns: batch.timestamp_ns,
                    received_timestamp_ns: batch.received_timestamp_ns,
                    exchange: self.exchange.clone(),
                    symbol: self.symbol.clone(),
                    payload: TardisPayload::L2Update {
                        changes: batch.changes,
                    },
                };
                self.write_event(&event, writer)?;
            }
        }
        Ok(())
    }

    fn maybe_emit_seed_or_periodic_snapshot(
        &mut self,
        event_recv_ns: i64,
        writer: &mut RotatingAvroWriter,
    ) -> Result<()> {
        if !self.book_seeded {
            return Ok(());
        }
        if !self.emitted_initial_snapshot {
            let (bids, asks) = self.book.image();
            let snapshot_recv_ns = self.write_start_ns.min(event_recv_ns);
            let event = TardisEvent {
                timestamp_ns: self.last_book_venue_ts_ns,
                received_timestamp_ns: snapshot_recv_ns,
                exchange: self.exchange.clone(),
                symbol: self.symbol.clone(),
                payload: TardisPayload::Snapshot { bids, asks },
            };
            self.write_event(&event, writer)?;
            self.emitted_initial_snapshot = true;
            self.next_snapshot_ns = snapshot_recv_ns.saturating_add(SNAPSHOT_INTERVAL_NS);
        }
        while event_recv_ns >= self.next_snapshot_ns {
            let (bids, asks) = self.book.image();
            let snap_recv_ns = self.next_snapshot_ns;
            let event = TardisEvent {
                timestamp_ns: self.last_book_venue_ts_ns,
                received_timestamp_ns: snap_recv_ns,
                exchange: self.exchange.clone(),
                symbol: self.symbol.clone(),
                payload: TardisPayload::Snapshot { bids, asks },
            };
            self.write_event(&event, writer)?;
            self.next_snapshot_ns = snap_recv_ns.saturating_add(SNAPSHOT_INTERVAL_NS);
        }
        Ok(())
    }

    fn flush_trailing_snapshots(&mut self, writer: &mut RotatingAvroWriter) -> Result<()> {
        if !self.book_seeded || self.write_start_ns >= self.write_end_ns {
            return Ok(());
        }
        if !self.emitted_initial_snapshot {
            let (bids, asks) = self.book.image();
            let event = TardisEvent {
                timestamp_ns: self.last_book_venue_ts_ns,
                received_timestamp_ns: self.write_start_ns,
                exchange: self.exchange.clone(),
                symbol: self.symbol.clone(),
                payload: TardisPayload::Snapshot { bids, asks },
            };
            self.write_event(&event, writer)?;
            self.emitted_initial_snapshot = true;
            self.next_snapshot_ns = self.write_start_ns.saturating_add(SNAPSHOT_INTERVAL_NS);
        }
        while self.next_snapshot_ns < self.write_end_ns {
            let (bids, asks) = self.book.image();
            let snap_recv_ns = self.next_snapshot_ns;
            let event = TardisEvent {
                timestamp_ns: self.last_book_venue_ts_ns,
                received_timestamp_ns: snap_recv_ns,
                exchange: self.exchange.clone(),
                symbol: self.symbol.clone(),
                payload: TardisPayload::Snapshot { bids, asks },
            };
            self.write_event(&event, writer)?;
            self.next_snapshot_ns = snap_recv_ns.saturating_add(SNAPSHOT_INTERVAL_NS);
        }
        let last_seg_start = crate::avro_files::live_segment_start_for(
            self.write_end_ns - 1,
            self.write_start_ns,
            self.segment_duration_ns,
        );
        if last_seg_start < self.write_end_ns
            && self.last_written_ns.is_none_or(|ts| ts < last_seg_start)
        {
            let (bids, asks) = self.book.image();
            let event = TardisEvent {
                timestamp_ns: self.last_book_venue_ts_ns,
                received_timestamp_ns: last_seg_start,
                exchange: self.exchange.clone(),
                symbol: self.symbol.clone(),
                payload: TardisPayload::Snapshot { bids, asks },
            };
            self.write_event(&event, writer)?;
        }
        Ok(())
    }

    fn write_event(&mut self, event: &TardisEvent, writer: &mut RotatingAvroWriter) -> Result<()> {
        writer.append(
            event.received_timestamp_ns,
            event.to_avro(self.sequence_number),
        )?;
        self.last_written_ns = Some(event.received_timestamp_ns);
        self.sequence_number += 1;
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StreamPick {
    L2,
    Bbo,
    Trade,
}

fn pick_next(
    l2: Option<&L2Batch>,
    trade: Option<&TardisEvent>,
    bbo: Option<&TardisEvent>,
) -> Option<StreamPick> {
    let mut best: Option<(i64, i64, u8, StreamPick)> = None;

    if let Some(b) = l2 {
        let rank = if b.is_snapshot { 0 } else { 1 };
        let key = (
            b.received_timestamp_ns,
            b.timestamp_ns,
            rank,
            StreamPick::L2,
        );
        best = Some(key);
    }
    if let Some(e) = bbo {
        let key = (
            e.received_timestamp_ns,
            e.timestamp_ns,
            e.sort_rank(),
            StreamPick::Bbo,
        );
        if best.is_none_or(|b| (key.0, key.1, key.2) < (b.0, b.1, b.2)) {
            best = Some(key);
        }
    }
    if let Some(e) = trade {
        let key = (
            e.received_timestamp_ns,
            e.timestamp_ns,
            e.sort_rank(),
            StreamPick::Trade,
        );
        if best.is_none_or(|b| (key.0, key.1, key.2) < (b.0, b.1, b.2)) {
            best = Some(key);
        }
    }

    best.map(|(_, _, _, pick)| pick)
}

fn next_trade_in_window(
    reader: &mut Option<&mut TradeReader>,
    write_start_ns: i64,
    write_end_ns: i64,
) -> Result<Option<TardisEvent>> {
    let Some(r) = reader.as_deref_mut() else {
        return Ok(None);
    };
    while let Some(ev) = r.next_event()? {
        if ev.received_timestamp_ns >= write_end_ns {
            return Ok(None);
        }
        if ev.received_timestamp_ns >= write_start_ns {
            return Ok(Some(ev));
        }
    }
    Ok(None)
}

fn next_bbo_in_window(
    reader: &mut Option<&mut BookTickerReader>,
    write_start_ns: i64,
    write_end_ns: i64,
) -> Result<Option<TardisEvent>> {
    let Some(r) = reader.as_deref_mut() else {
        return Ok(None);
    };
    while let Some(ev) = r.next_event()? {
        if ev.received_timestamp_ns >= write_end_ns {
            return Ok(None);
        }
        if ev.received_timestamp_ns >= write_start_ns {
            return Ok(Some(ev));
        }
    }
    Ok(None)
}

fn utc_days_covering(start_ns: i64, end_ns: i64) -> Result<Vec<NaiveDate>> {
    let start_date = Utc.timestamp_nanos(start_ns).date_naive();
    // `end_ns` is exclusive, so subtract 1ns to avoid pulling an extra day when
    // `end_ns` lands exactly on 00:00:00Z.
    let last_inclusive_ns = end_ns.saturating_sub(1).max(start_ns);
    let end_date = Utc.timestamp_nanos(last_inclusive_ns).date_naive();
    let mut days = Vec::new();
    let mut cur = start_date;
    while cur <= end_date {
        days.push(cur);
        cur = cur
            .succ_opt()
            .ok_or_else(|| anyhow::anyhow!("UTC date overflow after {cur}"))?;
    }
    Ok(days)
}

fn percent_encode_path_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Temporary directory for one UTC day's downloaded `.csv.gz` files, cleaned up
/// automatically on drop.
struct TempDayDir {
    path: PathBuf,
}

impl TempDayDir {
    fn new(market: &MarketConfig, day: NaiveDate) -> Result<Self> {
        let nanos = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let safe_symbol: String = market
            .tardis_symbol
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let path = std::env::temp_dir().join(format!(
            "monte-tardis-{}-{}-{}-{}-{}",
            market.exchange.as_str(),
            safe_symbol,
            day,
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&path)
            .with_context(|| format!("failed to create temp dir {}", path.display()))?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDayDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}
