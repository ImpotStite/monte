//! Core CryptoHFTData -> Monte Avro backfill engine.
//!
//! Currently supports `aster_futures` (writing Monte's existing Aster archive
//! format `aster_market_event.avsc` with `data_source = "cryptohftdata"` so
//! Monte's existing Aster replay reads it with no new reader). Structured via
//! [`SupportedExchange`] so a second exchange can be added cleanly later.

use crate::client::CryptoHftDataClient;
use crate::parquet_reader::{OrderbookMessage, OrderbookMessageReader, TradeRow, TradeRowReader};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::Codec;
use chrono::{DateTime, TimeZone, Utc};
use monte_market_data::aster::avro_schema as aster_avro_schema;
use monte_market_data::aster::book::{
    Book as AsterBook, Event as AsterEvent, InvalidationReason, Row as AsterRow,
};
use monte_market_data::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use monte_venues::aster::MarketDefinition as AsterMarketDefinition;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SECOND: i64 = 1_000_000_000;
const NS_PER_MINUTE: i64 = 60 * NS_PER_SECOND;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SECOND;
const DATA_GAPS_DOC_URL: &str = "https://www.cryptohftdata.com/docs/data-gaps-and-corrections";

/// CryptoHFTData exchanges supported by this backfill binary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SupportedExchange {
    AsterFutures,
}

impl SupportedExchange {
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        match raw {
            "aster_futures" => Ok(Self::AsterFutures),
            other => bail!(
                "unsupported CryptoHFTData exchange {other:?}; only \"aster_futures\" is supported"
            ),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::AsterFutures => "aster_futures",
        }
    }
}

/// Entry shape in `MARKET_DATA_RECORDED_INSTRUMENTS`:
/// `{"instruments": [{"exchange": "aster_futures", "symbol": "BTCUSDT"}]}`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordedInstrument {
    pub exchange: String,
    pub symbol: String,
}

#[derive(Clone, Debug)]
pub(crate) struct BackfillConfig {
    pub market_data_root: PathBuf,
    pub write_start_ns: i64,
    pub write_end_ns: i64,
    pub segment_duration: Duration,
    pub codec: Codec,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct MarketBackfillSummary {
    pub exchange: String,
    pub symbol: String,
    pub instrument: String,
    pub hours_requested: usize,
    pub orderbook_files_loaded: usize,
    pub trade_files_loaded: usize,
    pub missing_orderbook_files: Vec<String>,
    pub missing_trade_files: Vec<String>,
    pub chain_breaks: usize,
    pub outages: usize,
    pub total_outage_ns: i64,
    pub crossed_books: usize,
    pub clamped_book_updates: usize,
    pub snapshots_written: usize,
    pub minute_images_written: usize,
    pub l2_updates_written: usize,
    pub trades_written: usize,
    pub non_market_trades_dropped: usize,
}

pub(crate) fn utc_hours_covering(start_ns: i64, end_ns: i64) -> Result<Vec<DateTime<Utc>>> {
    ensure!(
        start_ns < end_ns,
        "write_start_ns must be before write_end_ns"
    );
    let first_hour_ns = start_ns.div_euclid(NS_PER_HOUR) * NS_PER_HOUR;
    let last_hour_ns = (end_ns - 1).div_euclid(NS_PER_HOUR) * NS_PER_HOUR;
    let mut hours = Vec::new();
    let mut current = first_hour_ns;
    while current <= last_hour_ns {
        hours.push(Utc.timestamp_nanos(current));
        current = current
            .checked_add(NS_PER_HOUR)
            .context("UTC hour timestamp overflow")?;
    }
    Ok(hours)
}

fn next_utc_minute_after(ts_ns: i64) -> i64 {
    (ts_ns.div_euclid(NS_PER_MINUTE) + 1) * NS_PER_MINUTE
}

fn ms_to_ns(ms: i64, label: &str) -> Result<i64> {
    ensure!(ms > 0, "non-positive {label} timestamp {ms}ms");
    ms.checked_mul(NS_PER_MS)
        .ok_or_else(|| anyhow::anyhow!("{label} timestamp overflow: {ms}ms"))
}

struct AsterMarketState {
    symbol: String,
    write_start_ns: i64,
    write_end_ns: i64,
    book: AsterBook,
    writer: RotatingAvroWriter,
    sequence_number: i64,
    emitted_opening_seed: bool,
    next_image_ns: i64,
    /// Minimum `received_ns` allowed for book updates following the latest
    /// snapshot, so updates never go backward behind the snapshot they follow.
    min_book_received_ns: Option<i64>,
    /// Start timestamp of an active outage (cleared when a recovery snapshot
    /// arrives or at `write_end_ns`).
    active_outage_start_ns: Option<i64>,
    summary: MarketBackfillSummary,
}

impl AsterMarketState {
    fn new(
        definition: &AsterMarketDefinition,
        config: &BackfillConfig,
        hours_requested: usize,
    ) -> Result<Self> {
        let schema = aster_avro_schema()?;
        let writer = RotatingAvroWriter::new(RotatingWriterSpec {
            schema,
            codec: config.codec,
            dataset_dir: config.market_data_root.join("aster").join("events"),
            market_dir: definition.symbol.clone(),
            metadata: vec![
                ("dataset_kind".into(), "events".into()),
                ("exchange".into(), "aster".into()),
                ("data_source".into(), "cryptohftdata".into()),
                ("venue_symbol".into(), definition.symbol.clone()),
                ("symbol".into(), definition.instrument_symbol().into()),
                ("instrument".into(), definition.instrument.clone()),
                (
                    "market_definition".into(),
                    serde_json::to_string(definition)?,
                ),
                ("schema_version".into(), "v1".into()),
            ],
            recording_start_ns: config.write_start_ns,
            segment_duration: Some(config.segment_duration),
            label: "Aster (CryptoHFTData)",
        })
        .with_deterministic_marker();

        Ok(Self {
            symbol: definition.symbol.clone(),
            write_start_ns: config.write_start_ns,
            write_end_ns: config.write_end_ns,
            book: AsterBook::default(),
            writer,
            sequence_number: 0,
            emitted_opening_seed: false,
            next_image_ns: next_utc_minute_after(config.write_start_ns),
            min_book_received_ns: None,
            active_outage_start_ns: None,
            summary: MarketBackfillSummary {
                exchange: SupportedExchange::AsterFutures.as_str().into(),
                symbol: definition.symbol.clone(),
                instrument: definition.instrument.clone(),
                hours_requested,
                ..Default::default()
            },
        })
    }

    fn effective_ob_received_ns(&self, msg: &OrderbookMessage) -> i64 {
        match msg {
            OrderbookMessage::Snapshot(s) => s.received_time_ns,
            OrderbookMessage::Update(u) => match self.min_book_received_ns {
                Some(min_ns) if u.received_time_ns < min_ns => min_ns,
                _ => u.received_time_ns,
            },
        }
    }

    fn write_row(&mut self, row: AsterRow, received_ns: i64, is_minute_image: bool) -> Result<()> {
        self.sequence_number += 1;
        if is_minute_image {
            self.summary.minute_images_written += 1;
        } else if row.is_snapshot() {
            self.summary.snapshots_written += 1;
        } else if row.is_l2_update() {
            self.summary.l2_updates_written += 1;
        } else if row.is_trade() {
            self.summary.trades_written += 1;
        }
        let value = row.avro(&self.symbol, received_ns, self.sequence_number);
        self.writer.append(received_ns, value)
    }

    fn ensure_opening_seed(
        &mut self,
        current_received_ns: i64,
        current_is_snapshot: bool,
    ) -> Result<()> {
        if self.emitted_opening_seed {
            return Ok(());
        }
        self.emitted_opening_seed = true;
        if current_is_snapshot && current_received_ns == self.write_start_ns {
            return Ok(());
        }
        if !self.book.is_seeded() && self.active_outage_start_ns.is_none() {
            self.active_outage_start_ns = Some(self.write_start_ns);
        }
        // Emit the current book image at `write_start_ns` if seeded, or an
        // empty `Snapshot` if no valid book exists at the start of the range
        // (so replay never carries an earlier segment's book across a gap).
        let image = self.book.image();
        self.write_row(image, self.write_start_ns, false)?;
        Ok(())
    }

    fn emit_due_minute_images(
        &mut self,
        until_ns: i64,
        skip_exact_snapshot_at: Option<i64>,
    ) -> Result<()> {
        let limit = until_ns.min(self.write_end_ns - 1);
        while self.next_image_ns <= limit {
            let image_ns = self.next_image_ns;
            self.next_image_ns += NS_PER_MINUTE;
            if self.book.is_seeded() && skip_exact_snapshot_at != Some(image_ns) {
                let image = self.book.image();
                self.write_row(image, image_ns, true)?;
            }
        }
        Ok(())
    }

    /// Close an active outage at `end_ns` (recovery snapshot or window end),
    /// recording the overlap with `[write_start_ns, write_end_ns)`.
    fn close_outage_at(&mut self, end_ns: i64) {
        let Some(start_ns) = self.active_outage_start_ns.take() else {
            return;
        };
        let overlap_start = start_ns.max(self.write_start_ns);
        let overlap_end = end_ns.min(self.write_end_ns);
        if overlap_end > overlap_start {
            self.summary.outages += 1;
            self.summary.total_outage_ns += overlap_end - overlap_start;
        }
    }

    /// Invalidate the book immediately after the last good update at
    /// `last_good_ns`, so no stale minute images are emitted during the silence
    /// preceding a reconnect snapshot or missing orderbook hour.
    fn begin_outage_at(&mut self, last_good_ns: i64, is_chain_break: bool) -> Result<()> {
        if is_chain_break {
            self.summary.chain_breaks += 1;
        }
        if self.active_outage_start_ns.is_none() {
            self.active_outage_start_ns = Some(last_good_ns);
        }
        if let Some(invalidation) = self.book.invalidate()
            && last_good_ns >= self.write_start_ns
            && last_good_ns < self.write_end_ns
        {
            self.write_row(invalidation, last_good_ns, false)?;
        }
        self.min_book_received_ns = None;
        Ok(())
    }

    /// Check whether the lookahead orderbook message `peek` breaks continuity
    /// with the currently seeded book.
    fn next_ob_breaks_chain(&self, peek: Option<&OrderbookMessage>) -> Option<bool> {
        if !self.book.is_seeded() {
            return None;
        }
        match peek {
            None => Some(false), // missing next hour orderbook file
            Some(OrderbookMessage::Snapshot(s)) => {
                if self.book.last_update_id() != Some(s.last_update_id) {
                    Some(true)
                } else {
                    None
                }
            }
            Some(OrderbookMessage::Update(u)) => {
                if self
                    .book
                    .would_gap(u.first_update_id, u.final_update_id, u.prev_final_update_id)
                {
                    Some(true)
                } else {
                    None
                }
            }
        }
    }

    fn handle_missing_orderbook_hour(&mut self, hour_start_ns: i64) -> Result<()> {
        let gap_ts = hour_start_ns.max(self.write_start_ns);
        if gap_ts >= self.write_end_ns {
            return Ok(());
        }
        if hour_start_ns >= self.write_start_ns && self.book.is_seeded() {
            self.ensure_opening_seed(gap_ts, false)?;
            self.emit_due_minute_images(gap_ts.saturating_sub(1), None)?;
        }
        if self.book.is_seeded() {
            self.begin_outage_at(gap_ts, false)?;
        } else if self.active_outage_start_ns.is_none() {
            self.active_outage_start_ns = Some(gap_ts);
        }
        Ok(())
    }

    /// Apply one orderbook message and return the effective `received_ns` if
    /// the book is seeded afterward (for lookahead outage checks).
    fn handle_orderbook_message(&mut self, msg: OrderbookMessage) -> Result<Option<i64>> {
        let raw_received_ns = msg.received_time_ns();
        let received_ns = self.effective_ob_received_ns(&msg);
        if matches!(msg, OrderbookMessage::Update(_)) && received_ns > raw_received_ns {
            self.summary.clamped_book_updates += 1;
        }
        let in_window = received_ns >= self.write_start_ns && received_ns < self.write_end_ns;
        if in_window {
            self.ensure_opening_seed(received_ns, msg.is_snapshot())?;
            let skip = msg.is_snapshot().then_some(received_ns);
            self.emit_due_minute_images(received_ns, skip)?;
        }

        match msg {
            OrderbookMessage::Snapshot(snap) => {
                if self.book.is_seeded() && self.book.last_update_id() != Some(snap.last_update_id)
                {
                    self.summary.chain_breaks += 1;
                    if let Some(invalidation) = self.book.invalidate()
                        && in_window
                    {
                        self.write_row(invalidation, received_ns, false)?;
                    }
                }
                self.close_outage_at(received_ns);
                let time_ns = ms_to_ns(
                    snap.transaction_time_ms.unwrap_or(snap.event_time_ms),
                    "snapshot time",
                )?;
                let event_ns = Some(ms_to_ns(snap.event_time_ms, "snapshot event_time")?);
                let row = self.book.seed_historical_snapshot(
                    snap.last_update_id,
                    snap.bids,
                    snap.asks,
                    time_ns,
                    event_ns,
                )?;
                self.min_book_received_ns = Some(received_ns);
                if in_window {
                    self.write_row(row, received_ns, false)?;
                }
                Ok(Some(received_ns))
            }
            OrderbookMessage::Update(upd) => {
                let bids: Vec<[&str; 2]> = upd
                    .bids
                    .iter()
                    .map(|[p, q]| [p.as_str(), q.as_str()])
                    .collect();
                let asks: Vec<[&str; 2]> = upd
                    .asks
                    .iter()
                    .map(|[p, q]| [p.as_str(), q.as_str()])
                    .collect();
                let event = AsterEvent::depth(
                    &upd.symbol,
                    upd.event_time_ms,
                    upd.transaction_time_ms,
                    upd.first_update_id,
                    upd.final_update_id,
                    upd.prev_final_update_id,
                    bids,
                    asks,
                );
                let maybe_row = self.book.apply(event)?;
                if let Some(reason) = self.book.take_invalidation_reason() {
                    match reason {
                        InvalidationReason::SequenceGap => {
                            self.summary.chain_breaks += 1;
                            if self.active_outage_start_ns.is_none() {
                                self.active_outage_start_ns = Some(received_ns);
                            }
                        }
                        InvalidationReason::BookInvariant => {
                            self.summary.crossed_books += 1;
                            if self.active_outage_start_ns.is_none() {
                                self.active_outage_start_ns = Some(received_ns);
                            }
                        }
                    }
                    self.min_book_received_ns = None;
                }
                if let Some(row) = maybe_row
                    && in_window
                {
                    self.write_row(row, received_ns, false)?;
                }
                Ok(self.book.is_seeded().then_some(received_ns))
            }
        }
    }

    fn handle_trade(&mut self, trade: TradeRow) -> Result<()> {
        let received_ns = trade.received_time_ns;
        let in_window = received_ns >= self.write_start_ns && received_ns < self.write_end_ns;
        if in_window {
            self.ensure_opening_seed(received_ns, false)?;
            self.emit_due_minute_images(received_ns, None)?;
        }
        if !trade.order_type.eq_ignore_ascii_case("MARKET") {
            self.summary.non_market_trades_dropped += 1;
        }
        let event = AsterEvent::trade(
            &trade.symbol,
            trade.event_time_ms,
            trade.trade_time_ms,
            trade.trade_id,
            &trade.price,
            &trade.quantity,
            Some(&trade.order_type),
            trade.is_buyer_maker,
        );
        if let Some(row) = self.book.apply(event)?
            && in_window
        {
            self.write_row(row, received_ns, false)?;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<MarketBackfillSummary> {
        if !self.emitted_opening_seed && self.book.is_seeded() {
            self.emitted_opening_seed = true;
            let image = self.book.image();
            self.write_row(image, self.write_start_ns, false)?;
        }
        self.emit_due_minute_images(self.write_end_ns - 1, None)?;
        self.close_outage_at(self.write_end_ns);
        self.writer.close_at(self.write_end_ns)?;
        Ok(self.summary)
    }
}

struct PrefetchedOrderbook {
    reader: Option<OrderbookMessageReader>,
    first_msg: Option<OrderbookMessage>,
}

async fn open_hour_orderbook(
    client: &mut CryptoHftDataClient,
    exchange: &str,
    hour: DateTime<Utc>,
    symbol: &str,
    summary: &mut MarketBackfillSummary,
) -> Result<PrefetchedOrderbook> {
    match client
        .fetch_parquet(exchange, hour, symbol, "orderbook")
        .await?
    {
        Some(path) => {
            summary.orderbook_files_loaded += 1;
            let mut reader = OrderbookMessageReader::open(&path, symbol)?;
            let first_msg = reader.next_message()?;
            Ok(PrefetchedOrderbook {
                reader: Some(reader),
                first_msg,
            })
        }
        None => {
            let key = CryptoHftDataClient::file_key(exchange, hour, symbol, "orderbook");
            eprintln!("CryptoHFTData missing orderbook file {key} (check {DATA_GAPS_DOC_URL})");
            summary.missing_orderbook_files.push(key);
            Ok(PrefetchedOrderbook {
                reader: None,
                first_msg: None,
            })
        }
    }
}

/// Peek at only the first orderbook message of `hour` (used past the end of the
/// requested range to detect an outage crossing the final hour boundary) without
/// writing anything or counting the file in `MarketBackfillSummary`.
async fn peek_hour_first_orderbook(
    client: &mut CryptoHftDataClient,
    exchange: &str,
    hour: DateTime<Utc>,
    symbol: &str,
) -> Result<Option<OrderbookMessage>> {
    match client
        .fetch_parquet(exchange, hour, symbol, "orderbook")
        .await?
    {
        Some(path) => {
            let mut reader = OrderbookMessageReader::open(&path, symbol)?;
            reader.next_message()
        }
        None => Ok(None),
    }
}

/// Run CryptoHFTData backfill for one resolved Aster USD-M perpetual market.
pub(crate) async fn backfill_aster_market(
    client: &mut CryptoHftDataClient,
    definition: &AsterMarketDefinition,
    config: &BackfillConfig,
) -> Result<MarketBackfillSummary> {
    let hours = utc_hours_covering(config.write_start_ns, config.write_end_ns)?;
    let mut state = AsterMarketState::new(definition, config, hours.len())?;
    let exchange = SupportedExchange::AsterFutures.as_str();
    let mut prefetched_ob: Option<PrefetchedOrderbook> = None;

    for hour_idx in 0..hours.len() {
        let hour = hours[hour_idx];
        let hour_start_ns = hour
            .timestamp_nanos_opt()
            .context("hour timestamp out of range")?;

        let current_ob = match prefetched_ob.take() {
            Some(pre) => pre,
            None => {
                open_hour_orderbook(
                    client,
                    exchange,
                    hour,
                    &definition.symbol,
                    &mut state.summary,
                )
                .await?
            }
        };
        let mut ob_reader = current_ob.reader;
        let mut next_ob = current_ob.first_msg;
        if ob_reader.is_none() {
            state.handle_missing_orderbook_hour(hour_start_ns)?;
        }

        let tr_path = client
            .fetch_parquet(exchange, hour, &definition.symbol, "trades")
            .await?;
        let mut tr_reader = match tr_path {
            Some(path) => {
                state.summary.trade_files_loaded += 1;
                Some(TradeRowReader::open(&path, &definition.symbol)?)
            }
            None => {
                let key =
                    CryptoHftDataClient::file_key(exchange, hour, &definition.symbol, "trades");
                eprintln!("CryptoHFTData missing trade file {key} (check {DATA_GAPS_DOC_URL})");
                state.summary.missing_trade_files.push(key);
                None
            }
        };
        let mut next_tr = match tr_reader.as_mut() {
            Some(r) => r.next_trade()?,
            None => None,
        };

        loop {
            let take_ob = match (&next_ob, &next_tr) {
                (Some(ob), Some(tr)) => state.effective_ob_received_ns(ob) <= tr.received_time_ns,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };

            if take_ob {
                let ob = next_ob.take().expect("checked Some");
                let ob_recv_ns = state.effective_ob_received_ns(&ob);
                if ob_recv_ns >= config.write_end_ns {
                    next_ob = None;
                    if next_tr
                        .as_ref()
                        .is_some_and(|t| t.received_time_ns >= config.write_end_ns)
                    {
                        break;
                    }
                    continue;
                }
                let seeded_at_ns = state.handle_orderbook_message(ob)?;
                next_ob = match ob_reader.as_mut() {
                    Some(r) => r.next_message()?,
                    None => None,
                };

                // Lookahead: if the next orderbook message (in this hour or the
                // next hour in range) breaks the chain or is missing, invalidate
                // immediately at `last_good_ns` so no stale minute images are
                // written during the silence.
                if let Some(last_good_ns) = seeded_at_ns {
                    if let Some(ref peek) = next_ob {
                        if let Some(is_break) = state.next_ob_breaks_chain(Some(peek)) {
                            state.begin_outage_at(last_good_ns, is_break)?;
                        }
                    } else if hour_idx + 1 < hours.len() {
                        let next_hour = hours[hour_idx + 1];
                        let pre = open_hour_orderbook(
                            client,
                            exchange,
                            next_hour,
                            &definition.symbol,
                            &mut state.summary,
                        )
                        .await?;
                        if let Some(is_break) = state.next_ob_breaks_chain(pre.first_msg.as_ref()) {
                            state.begin_outage_at(last_good_ns, is_break)?;
                        }
                        prefetched_ob = Some(pre);
                    } else {
                        let next_hour = hour + chrono::Duration::hours(1);
                        let peek_msg = peek_hour_first_orderbook(
                            client,
                            exchange,
                            next_hour,
                            &definition.symbol,
                        )
                        .await?;
                        if let Some(is_break) = state.next_ob_breaks_chain(peek_msg.as_ref()) {
                            state.begin_outage_at(last_good_ns, is_break)?;
                        }
                    }
                }
            } else {
                let tr = next_tr.take().expect("checked Some");
                if tr.received_time_ns >= config.write_end_ns {
                    next_tr = None;
                    if next_ob
                        .as_ref()
                        .is_some_and(|o| state.effective_ob_received_ns(o) >= config.write_end_ns)
                    {
                        break;
                    }
                    continue;
                }
                state.handle_trade(tr)?;
                next_tr = match tr_reader.as_mut() {
                    Some(r) => r.next_trade()?,
                    None => None,
                };
            }
        }
    }

    state.finish()
}
