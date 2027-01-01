//! Databento historical backfill (`databento_backfill`), shared across
//! top-of-book (`mbp-1` / `cmbp-1`), 10-level (`mbp-10`), and order-by-order
//! (`mbo` + 1-minute `snapshots`) subscriptions.

use super::config::{BackfillConfig, MarketConfig};
use super::events::{DatabentoEvent, DatabentoPayload};
use super::mbo::{MboBookState, MboRecord, SNAPSHOT_INTERVAL_NS};
use super::{dbn_book_schema, snapshot_writer_spec, writer_spec};
use crate::rotating_writer::RotatingAvroWriter;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::Schema as AvroSchema;
use databento::dbn::{
    Cmbp1Msg, MboMsg, Mbp1Msg, Mbp10Msg, SType, Schema as DbnSchema, TradeMsg,
    decode::{DbnDecoder, DecodeRecord},
};
use monte_core::InstrumentId;
use std::io::Cursor;

/// 20:30 `America/New_York` (`01:30 UTC` in EST, `00:30 UTC` in EDT): inside
/// the daily 20:00–21:00 ET maintenance pause for 23/5 US equity MBO venues
/// (`XNAS.ITCH`, `ARCX.PILLAR`, and `EDGX.PITCH`, which launched 23/5 trading
/// on 2026-12-06 and begin accepting/queuing orders for the Overnight session
/// at 20:55–21:00 ET), inside the 20:00–02:30 ET closed window for `BATS.PITCH`
/// (where early order acceptance starts at 02:30 ET), and inside the
/// 16:00–06:30 ET closed window for `XNYS.PILLAR` (where pre-opening order
/// entry starts at 06:30 ET). 20:30 local time is never ambiguous or
/// nonexistent across US DST transitions.
pub(super) fn default_mbo_seed_start_ns(write_start_ns: i64) -> i64 {
    let dt_utc = chrono::DateTime::from_timestamp_nanos(write_start_ns);
    let dt_et = dt_utc.with_timezone(&chrono_tz::America::New_York);
    let date_et = dt_et.date_naive();
    let seed_today = eastern_2030_ns(date_et);
    if write_start_ns >= seed_today {
        seed_today.max(0)
    } else {
        date_et.pred_opt().map(eastern_2030_ns).unwrap_or(0).max(0)
    }
}

fn eastern_2030_ns(date: chrono::NaiveDate) -> i64 {
    let naive = date
        .and_hms_opt(20, 30, 0)
        .expect("20:30:00 is a valid wall-clock time");
    let dt = chrono::TimeZone::from_local_datetime(&chrono_tz::America::New_York, &naive)
        .single()
        .expect("20:30 America/New_York is never ambiguous or nonexistent");
    dt.timestamp_nanos_opt().unwrap_or(0)
}

pub(super) struct BackfillApp {
    config: BackfillConfig,
    schema: &'static AvroSchema,
    snapshot_schema: Option<&'static AvroSchema>,
}

impl BackfillApp {
    pub(super) fn new(
        config: BackfillConfig,
        schema: &'static AvroSchema,
        snapshot_schema: Option<&'static AvroSchema>,
    ) -> Result<Self> {
        Ok(Self {
            config,
            schema,
            snapshot_schema,
        })
    }

    pub(super) async fn run(&self) -> Result<()> {
        let client = reqwest::Client::new();

        for market in &self.config.markets {
            if self.config.book_schema.is_order_by_order() {
                self.backfill_mbo_market(&client, market).await?;
            } else {
                self.backfill_market(&client, market).await?;
            }
        }
        Ok(())
    }

    async fn backfill_market(&self, client: &reqwest::Client, market: &MarketConfig) -> Result<()> {
        let mut writer = RotatingAvroWriter::new(writer_spec(
            self.schema,
            self.config.avro_codec.codec(),
            self.config.data_dir.join(&self.config.namespace_dir),
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        ));
        let mut sequence_number = 0;
        let mut chunk_start_ns = self.config.write_start_ns;
        while chunk_start_ns < self.config.write_end_ns {
            let chunk_end_ns = chunk_start_ns
                .saturating_add(self.config.query_chunk_ns)
                .min(self.config.write_end_ns);
            let mut events = self
                .fetch_chunk_events(client, market, chunk_start_ns, chunk_end_ns)
                .await?;
            // Write in receive-time order: the clock that segments the files
            // and that replay filters by.
            events.sort_by_key(|event| {
                (
                    event.ts_recv_ns,
                    event.ts_event_ns,
                    event.sort_rank(),
                    event.source_sequence.unwrap_or_default(),
                )
            });
            for event in events {
                let timestamp_ns = event.ts_recv_ns;
                writer.append(timestamp_ns, event.to_avro(sequence_number))?;
                sequence_number += 1;
            }
            chunk_start_ns = chunk_end_ns;
        }
        // The run stops at its configured end, which need not be a window
        // boundary, so the last file must not claim the rest of its window.
        writer.close_at(self.config.write_end_ns)
    }

    async fn backfill_mbo_market(
        &self,
        client: &reqwest::Client,
        market: &MarketConfig,
    ) -> Result<()> {
        let snapshot_schema = self
            .snapshot_schema
            .ok_or_else(|| anyhow!("missing MBO snapshot schema"))?;
        let dataset_root = self.config.data_dir.join(&self.config.namespace_dir);
        let instrument =
            InstrumentId::from(format!("{}.{}", market.dataset.venue, market.symbol).as_str());
        let mut book = MboBookState::default();
        // Starting from the most recent 20:30 America/New_York pause window (or
        // an explicit DATABENTO_MBO_SEED_START_NS pointing at an empty book)
        // guarantees the book image is complete before applying seed events.
        book.mark_complete_empty();

        let seed_start_ns = self
            .config
            .mbo_seed_start_ns
            .unwrap_or_else(|| default_mbo_seed_start_ns(self.config.write_start_ns));
        let mut seed_chunk_start = seed_start_ns;
        while seed_chunk_start < self.config.write_start_ns {
            let seed_chunk_end = seed_chunk_start
                .saturating_add(self.config.query_chunk_ns)
                .min(self.config.write_start_ns);
            let mut events = self
                .fetch_schema_events(
                    client,
                    market,
                    DbnSchema::Mbo,
                    seed_chunk_start,
                    seed_chunk_end,
                    seed_start_ns,
                    self.config.write_start_ns,
                )
                .await?;
            events.sort_by_key(|event| {
                (
                    event.ts_recv_ns,
                    event.ts_event_ns,
                    event.source_sequence.unwrap_or_default(),
                )
            });
            for event in &events {
                if let DatabentoPayload::Mbo {
                    action,
                    side,
                    order_id,
                    price,
                    size,
                    flags,
                } = &event.payload
                {
                    book.apply_record(
                        &instrument,
                        &MboRecord {
                            timestamp_ns: event.ts_recv_ns,
                            action,
                            side: *side,
                            order_id,
                            price: *price,
                            size: *size,
                            flags: *flags,
                        },
                    );
                }
            }
            seed_chunk_start = seed_chunk_end;
        }

        let mut writer = RotatingAvroWriter::new(writer_spec(
            self.schema,
            self.config.avro_codec.codec(),
            dataset_root.clone(),
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        ));
        let mut snapshot_writer = RotatingAvroWriter::new(snapshot_writer_spec(
            snapshot_schema,
            self.config.avro_codec.codec(),
            dataset_root,
            market,
            self.config.write_start_ns,
            self.config.segment_duration,
        ));

        let mut sequence_number = 0i64;
        let mut next_snapshot_ns = if book.is_complete() {
            // Sequence -1 marks the pre-window seed snapshot so an in-window
            // event at write_start_ns (sequence 0) is never skipped by replay.
            snapshot_writer.append(
                self.config.write_start_ns,
                book.to_snapshot_avro(self.config.write_start_ns, -1, &market.raw_symbol),
            )?;
            Some(
                self.config
                    .write_start_ns
                    .saturating_add(SNAPSHOT_INTERVAL_NS),
            )
        } else {
            None
        };

        let mut chunk_start_ns = self.config.write_start_ns;
        while chunk_start_ns < self.config.write_end_ns {
            let chunk_end_ns = chunk_start_ns
                .saturating_add(self.config.query_chunk_ns)
                .min(self.config.write_end_ns);
            let mut events = self
                .fetch_schema_events(
                    client,
                    market,
                    DbnSchema::Mbo,
                    chunk_start_ns,
                    chunk_end_ns,
                    self.config.write_start_ns,
                    self.config.write_end_ns,
                )
                .await?;
            events.sort_by_key(|event| {
                (
                    event.ts_recv_ns,
                    event.ts_event_ns,
                    event.source_sequence.unwrap_or_default(),
                )
            });
            let mut snapshot_due_at: Option<(i64, i64)> = None;
            for event in events {
                let timestamp_ns = event.ts_recv_ns;
                if let Some((due_ts, last_seq)) = snapshot_due_at
                    && timestamp_ns != due_ts
                {
                    if book.is_complete() && !book.in_snapshot() {
                        snapshot_writer.append(
                            due_ts,
                            book.to_snapshot_avro(due_ts, last_seq, &market.raw_symbol),
                        )?;
                        next_snapshot_ns = Some(due_ts.saturating_add(SNAPSHOT_INTERVAL_NS));
                    }
                    snapshot_due_at = None;
                }
                if let DatabentoPayload::Mbo {
                    action,
                    side,
                    order_id,
                    price,
                    size,
                    flags,
                } = &event.payload
                {
                    book.apply_record(
                        &instrument,
                        &MboRecord {
                            timestamp_ns,
                            action,
                            side: *side,
                            order_id,
                            price: *price,
                            size: *size,
                            flags: *flags,
                        },
                    );
                }
                writer.append(timestamp_ns, event.to_avro(sequence_number))?;
                if snapshot_due_at.is_some()
                    || (book.is_complete()
                        && !book.in_snapshot()
                        && next_snapshot_ns.is_none_or(|due| timestamp_ns >= due))
                {
                    snapshot_due_at = Some((timestamp_ns, sequence_number));
                }
                sequence_number += 1;
            }
            if let Some((due_ts, last_seq)) = snapshot_due_at
                && book.is_complete()
                && !book.in_snapshot()
            {
                snapshot_writer.append(
                    due_ts,
                    book.to_snapshot_avro(due_ts, last_seq, &market.raw_symbol),
                )?;
                next_snapshot_ns = Some(due_ts.saturating_add(SNAPSHOT_INTERVAL_NS));
            }
            chunk_start_ns = chunk_end_ns;
        }
        writer.close_at(self.config.write_end_ns)?;
        snapshot_writer.close_at(self.config.write_end_ns)
    }

    async fn fetch_chunk_events(
        &self,
        client: &reqwest::Client,
        market: &MarketConfig,
        chunk_start_ns: i64,
        chunk_end_ns: i64,
    ) -> Result<Vec<DatabentoEvent>> {
        let (mut events, mut trade_events) = tokio::try_join!(
            self.fetch_schema_events(
                client,
                market,
                dbn_book_schema(self.config.book_schema),
                chunk_start_ns,
                chunk_end_ns,
                self.config.write_start_ns,
                self.config.write_end_ns,
            ),
            self.fetch_schema_events(
                client,
                market,
                DbnSchema::Trades,
                chunk_start_ns,
                chunk_end_ns,
                self.config.write_start_ns,
                self.config.write_end_ns,
            ),
        )?;
        events.append(&mut trade_events);
        Ok(events)
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_schema_events(
        &self,
        client: &reqwest::Client,
        market: &MarketConfig,
        schema: DbnSchema,
        chunk_start_ns: i64,
        chunk_end_ns: i64,
        clamp_start_ns: i64,
        clamp_end_ns: i64,
    ) -> Result<Vec<DatabentoEvent>> {
        let mut events = Vec::new();
        let request_start_ns = chunk_start_ns
            .saturating_sub(self.config.request_pad_ns)
            .max(clamp_start_ns)
            .max(0);
        let request_end_ns = chunk_end_ns
            .saturating_add(self.config.request_pad_ns)
            .min(clamp_end_ns);
        let form = vec![
            ("dataset", self.config.dataset.clone()),
            ("symbols", market.raw_symbol.clone()),
            ("schema", schema.to_string()),
            ("stype_in", SType::RawSymbol.to_string()),
            ("stype_out", "instrument_id".to_string()),
            ("encoding", "dbn".to_string()),
            ("compression", "none".to_string()),
            ("start", request_start_ns.to_string()),
            ("end", request_end_ns.to_string()),
        ];
        let response = client
            .post(format!(
                "{}/v0/timeseries.get_range",
                self.config.historical_url.trim_end_matches('/')
            ))
            .basic_auth(&self.config.api_key, Some(""))
            .form(&form)
            .send()
            .await
            .with_context(|| {
                format!(
                    "failed to fetch Databento {} {} {}..{}",
                    schema, market.raw_symbol, chunk_start_ns, chunk_end_ns
                )
            })?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            bail!("Databento historical request failed with HTTP {status}: {body}");
        }
        let body = response
            .bytes()
            .await
            .context("failed to read Databento DBN body")?;
        let mut decoder = DbnDecoder::new(Cursor::new(body.as_ref()))
            .context("failed to decode Databento DBN metadata")?;
        // Filter on `ts_recv_ns` so chunk boundaries match Databento's
        // `timeseries.get_range` index, `RotatingAvroWriter` windows,
        // `close_at`, and historical replay without boundary drops or
        // out-of-order writes.
        match schema {
            DbnSchema::Mbp1 => {
                while let Some(msg) = decoder
                    .decode_record::<Mbp1Msg>()
                    .context("failed to decode Databento MBP-1 record")?
                {
                    let event = DatabentoEvent::from_mbp1(&market.raw_symbol, msg)?;
                    if event.ts_recv_ns >= chunk_start_ns && event.ts_recv_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            DbnSchema::Cmbp1 => {
                while let Some(msg) = decoder
                    .decode_record::<Cmbp1Msg>()
                    .context("failed to decode Databento CMBP-1 record")?
                {
                    let event = DatabentoEvent::from_cmbp1(&market.raw_symbol, msg)?;
                    if event.ts_recv_ns >= chunk_start_ns && event.ts_recv_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            DbnSchema::Mbp10 => {
                while let Some(msg) = decoder
                    .decode_record::<Mbp10Msg>()
                    .context("failed to decode Databento MBP-10 record")?
                {
                    let event = DatabentoEvent::from_mbp10(&market.raw_symbol, msg)?;
                    if event.ts_recv_ns >= chunk_start_ns && event.ts_recv_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            DbnSchema::Mbo => {
                while let Some(msg) = decoder
                    .decode_record::<MboMsg>()
                    .context("failed to decode Databento MBO record")?
                {
                    let event = DatabentoEvent::from_mbo(&market.raw_symbol, msg)?;
                    if event.ts_recv_ns >= chunk_start_ns && event.ts_recv_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            DbnSchema::Trades => {
                while let Some(msg) = decoder
                    .decode_record::<TradeMsg>()
                    .context("failed to decode Databento trade record")?
                {
                    let event = DatabentoEvent::from_trade(&market.raw_symbol, msg)?;
                    if event.ts_recv_ns >= chunk_start_ns && event.ts_recv_ns < chunk_end_ns {
                        events.push(event);
                    }
                }
            }
            other => bail!("unsupported Databento backfill schema {other}"),
        }
        Ok(events)
    }
}
