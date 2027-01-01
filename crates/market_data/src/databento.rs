use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveEnvelopeMeta,
    LiveMarketDataUpdate, live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorder_common::{ShutdownSignal, now_timestamp_ns};
use crate::recorder_websocket::MAX_READY_FRAMES;
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema as AvroSchema};
use backfill::BackfillApp;
use chrono::{DateTime, Datelike, Utc, Weekday};
use config::{BackfillConfig, Config, MarketConfig, SymbolCheck, normalize_raw_symbol};
use databento::{
    LiveClient,
    dbn::{
        Cmbp1Msg, MboMsg, Mbp1Msg, Mbp10Msg, PitSymbolMap, SType, Schema as DbnSchema, TradeMsg,
    },
    live::Subscription,
};
use dotenvy::dotenv;
use events::{DatabentoEvent, DatabentoPayload, finite_positive_level};
pub(crate) use events::{DatabentoTradeSideInferer, carries_trade};
use futures_util::FutureExt;
pub(crate) use mbo::{
    ArchivedMboSnapshot, ArchivedSnapshotOrder, ArchivedSnapshotSide, MboBookState, MboRecord,
};
use mbo::{SNAPSHOT_INTERVAL_NS, encode_snapshot_avro};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataUpdate;
use monte_feed::TradeUpdate;
use monte_venues::databento::BookSchema;
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, interval, sleep_until};

mod backfill;
mod config;
mod events;
mod mbo;

/// How long after the live session starts every raw symbol must be mapped.
const SYMBOL_MAPPING_TIMEOUT: Duration = Duration::from_secs(60);

fn dbn_book_schema(book_schema: BookSchema) -> DbnSchema {
    match book_schema {
        BookSchema::Mbp1 => DbnSchema::Mbp1,
        BookSchema::Cmbp1 => DbnSchema::Cmbp1,
        BookSchema::Mbp10 => DbnSchema::Mbp10,
        BookSchema::Mbo => DbnSchema::Mbo,
    }
}

/// The dataset whose live sessions map no symbols when started in
/// [`closed_until`]'s window.
const EQUS_MINI: &str = "EQUS.MINI";

/// When a live EQUS.MINI session started at `now` would first map its
/// symbols, if not now: Monday 06:00 UTC, for a start between Sunday 09:30
/// and then. Databento's gateway maps no EQUS.MINI symbol for a session
/// started in that window, which brackets its Sunday 10:30 restart; after it,
/// each session the recorder started failed the mapping check and restarted
/// it every minute. US equities do not trade in it, so nothing is lost by
/// not recording. A session already open when it begins records on until
/// the restart ends it.
fn closed_until(now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let opens = |date: chrono::NaiveDate| date.and_hms_opt(6, 0, 0).map(|at| at.and_utc());
    let today = now.date_naive();
    match now.weekday() {
        Weekday::Sun if now.time() >= chrono::NaiveTime::from_hms_opt(9, 30, 0)? => {
            opens(today.succ_opt()?)
        }
        Weekday::Mon if now.time() < chrono::NaiveTime::from_hms_opt(6, 0, 0)? => opens(today),
        _ => None,
    }
}

fn parse_event_schema() -> Result<&'static AvroSchema> {
    Ok(Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_market_event.avsc"))
            .context("failed to parse Databento Avro schema")?,
    )))
}

fn parse_snapshot_schema() -> Result<&'static AvroSchema> {
    Ok(Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_orderbook_snapshot.avsc"))
            .context("failed to parse Databento MBO snapshot Avro schema")?,
    )))
}

pub async fn run_from_env() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenv().ok();

    let config = Config::from_env()?;
    // One writer per dataset tree; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    crate::archive_lock::claim_category(&config.data_dir, &config.namespace_dir)?;
    let schema = parse_event_schema()?;
    let snapshot_schema = config
        .book_schema
        .is_order_by_order()
        .then(parse_snapshot_schema)
        .transpose()?;
    App::new(config, schema, snapshot_schema)?.run().await
}

pub async fn run_backfill_from_env() -> Result<()> {
    dotenv().ok();

    let config = BackfillConfig::from_env()?;
    crate::archive_lock::claim_category(&config.data_dir, &config.namespace_dir)?;
    let schema = parse_event_schema()?;
    let snapshot_schema = config
        .book_schema
        .is_order_by_order()
        .then(parse_snapshot_schema)
        .transpose()?;
    BackfillApp::new(config, schema, snapshot_schema)?
        .run()
        .await
}

struct App {
    config: Config,
    markets: HashMap<String, MarketRuntime>,
    /// Databento's receive time of the latest record: one that differs
    /// completes every market's gathered envelope.
    last_ts_recv_ns: Option<i64>,
}

impl App {
    fn new(
        config: Config,
        schema: &'static AvroSchema,
        snapshot_schema: Option<&'static AvroSchema>,
    ) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("databento-market-data-writer");
        let publisher_session_id = new_publisher_session_id("databento");
        let dataset_root = config.data_dir.join(&config.namespace_dir);
        let markets = config
            .markets
            .iter()
            .map(|market| {
                let instrument = InstrumentId::from(
                    format!("{}.{}", market.dataset.venue, market.symbol).as_str(),
                );
                let snapshot_writer = match snapshot_schema {
                    Some(snap_schema) => Some(new_snapshot_background(
                        snap_schema,
                        config.avro_codec.codec(),
                        dataset_root.clone(),
                        market,
                        recording_start_ns,
                        config.segment_duration,
                    )?),
                    None => None,
                };
                Ok((
                    market.raw_symbol.clone(),
                    MarketRuntime {
                        config: market.clone(),
                        instrument,
                        live: LiveBatcher::new(
                            publisher.clone(),
                            LiveEnvelopeHeader::new(
                                &LiveEnvelopeMeta::new(
                                    market.dataset.venue,
                                    market.symbol.clone(),
                                    0,
                                    &publisher_session_id,
                                    0,
                                    0,
                                )
                                .with_market_type("equity"),
                            ),
                        ),
                        writer: new_background(
                            schema,
                            config.avro_codec.codec(),
                            dataset_root.clone(),
                            market,
                            recording_start_ns,
                            config.segment_duration,
                        )?,
                        snapshot_writer,
                        mbo_book: config
                            .book_schema
                            .is_order_by_order()
                            .then(MboBookState::default),
                        next_snapshot_ns: None,
                        pending_snapshot: None,
                        side_inferer: DatabentoTradeSideInferer::default(),
                    },
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self {
            config,
            markets,
            last_ts_recv_ns: None,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        if self.config.dataset == EQUS_MINI
            && let Some(opens) = closed_until(Utc::now())
        {
            eprintln!(
                "Databento {EQUS_MINI} maps no symbols for a session started now; \
                 connecting at {opens}"
            );
            let wait = (opens - Utc::now()).to_std().unwrap_or_default();
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = shutdown.recv() => return Ok(()),
            }
        }
        let mut client = LiveClient::builder()
            .key_from_env()
            .context("DATABENTO_API_KEY is required")?
            .dataset(self.config.dataset.as_str())
            .build()
            .await
            .with_context(|| format!("failed to connect Databento {}", self.config.dataset))?;

        let symbols = self
            .config
            .markets
            .iter()
            .map(|market| market.raw_symbol.as_str())
            .collect::<Vec<_>>();
        let book_schema = dbn_book_schema(self.config.book_schema);
        if self.config.book_schema.is_order_by_order() {
            // MBO carries trades inline and supports live snapshot seeding.
            client
                .subscribe(
                    Subscription::builder()
                        .symbols(symbols)
                        .schema(book_schema)
                        .stype_in(SType::RawSymbol)
                        .use_snapshot(true)
                        .build(),
                )
                .await
                .with_context(|| format!("failed to subscribe Databento {book_schema}"))?;
        } else {
            client
                .subscribe(
                    Subscription::builder()
                        .symbols(symbols.clone())
                        .schema(book_schema)
                        .stype_in(SType::RawSymbol)
                        .build(),
                )
                .await
                .with_context(|| format!("failed to subscribe Databento {book_schema}"))?;
            client
                .subscribe(
                    Subscription::builder()
                        .symbols(symbols)
                        .schema(DbnSchema::Trades)
                        .stype_in(SType::RawSymbol)
                        .build(),
                )
                .await
                .context("failed to subscribe Databento Trades")?;
        }
        client
            .start()
            .await
            .context("failed to start Databento live session")?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut symbol_map = PitSymbolMap::new();
        let mut symbol_check = SymbolCheck::new(
            self.config
                .markets
                .iter()
                .map(|market| market.raw_symbol.as_str()),
            &self.config.dataset,
        );
        let symbols_due = Instant::now() + SYMBOL_MAPPING_TIMEOUT;
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    self.close_expired_writers(now_timestamp_ns()?)?;
                    if Instant::now() >= symbols_due {
                        symbol_check.ensure_mapped()?;
                    }
                }
                _ = shutdown.recv() => break,
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                record = client.next_record() => {
                    // Take every record that is ready before publishing, so
                    // the records of one receive time go out as one envelope
                    // per market.
                    let mut next = Some(record);
                    let mut taken = 0;
                    while let Some(record) = next.take() {
                        let Some(record) = record.context("Databento live stream error")? else {
                            bail!("Databento live stream closed");
                        };
                        if let Some(mbp1) = record.get::<Mbp1Msg>() {
                            self.handle_mbp1(&symbol_map, mbp1)?;
                        } else if let Some(cmbp1) = record.get::<Cmbp1Msg>() {
                            self.handle_cmbp1(&symbol_map, cmbp1)?;
                        } else if let Some(mbp10) = record.get::<Mbp10Msg>() {
                            self.handle_mbp10(&symbol_map, mbp10)?;
                        } else if let Some(mbo) = record.get::<MboMsg>() {
                            self.handle_mbo(&symbol_map, mbo)?;
                        } else if let Some(trade) = record.get::<TradeMsg>() {
                            self.handle_trade(&symbol_map, trade)?;
                        } else {
                            if !symbol_check.is_done() {
                                symbol_check.on_record(&record)?;
                            }
                            symbol_map
                                .on_record(record)
                                .context("failed to update Databento symbol map")?;
                        }
                        if taken >= MAX_READY_FRAMES {
                            break;
                        }
                        next = client.next_record().now_or_never();
                        taken += 1;
                    }
                }
            }
            // Publish what the records just handled gathered.
            self.flush_live()?;
        }

        Ok(())
    }

    fn handle_mbp1(&mut self, symbol_map: &PitSymbolMap, msg: &Mbp1Msg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_mbp1(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_cmbp1(&mut self, symbol_map: &PitSymbolMap, msg: &Cmbp1Msg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_cmbp1(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_mbp10(&mut self, symbol_map: &PitSymbolMap, msg: &Mbp10Msg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_mbp10(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_mbo(&mut self, symbol_map: &PitSymbolMap, msg: &MboMsg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_mbo(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn handle_trade(&mut self, symbol_map: &PitSymbolMap, msg: &TradeMsg) -> Result<()> {
        let raw_symbol = self.raw_symbol_for(symbol_map, msg.hd.instrument_id)?;
        let event = DatabentoEvent::from_trade(&raw_symbol, msg)?;
        self.append(&raw_symbol, event)
    }

    fn raw_symbol_for(&self, symbol_map: &PitSymbolMap, instrument_id: u32) -> Result<String> {
        if let Some(symbol) = symbol_map.get(instrument_id) {
            return Ok(normalize_raw_symbol(symbol));
        }
        if self.markets.len() == 1 {
            return self
                .markets
                .keys()
                .next()
                .cloned()
                .ok_or_else(|| anyhow!("Databento config has no markets"));
        }
        bail!("missing Databento symbol mapping for instrument_id {instrument_id}")
    }

    /// Hands `event` to its market, first publishing every market's gathered
    /// envelope if it was received at another time than the record before.
    fn append(&mut self, raw_symbol: &str, event: DatabentoEvent) -> Result<()> {
        if self.last_ts_recv_ns != Some(event.ts_recv_ns) {
            self.flush_live()?;
            self.last_ts_recv_ns = Some(event.ts_recv_ns);
        }
        let Some(market) = self.markets.get_mut(raw_symbol) else {
            return Ok(());
        };
        market.append_event(event)
    }

    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.flush_live()?;
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
            if let Some(snapshot_writer) = &mut market.snapshot_writer {
                snapshot_writer.close_expired(now_ns)?;
            }
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close()?;
            if let Some(snapshot_writer) = &mut market.snapshot_writer {
                snapshot_writer.close()?;
            }
        }
        Ok(())
    }
}

/// Deferred MBO snapshot scheduled for the end of the current `ts_recv_ns`
/// batch so every event sharing `(ts_recv_ns, sequence_number)` is applied
/// before the snapshot is captured.
struct PendingMboSnapshot {
    ts_event_ns: i64,
    ts_recv_ns: i64,
    source_sequence: Option<i64>,
    sequence_number: i64,
    emitted_live_snapshot: bool,
}

struct MarketRuntime {
    config: MarketConfig,
    instrument: InstrumentId,
    /// The live envelope the records of the current receive time gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    snapshot_writer: Option<BackgroundAvroWriter>,
    mbo_book: Option<MboBookState>,
    next_snapshot_ns: Option<i64>,
    pending_snapshot: Option<PendingMboSnapshot>,
    side_inferer: DatabentoTradeSideInferer,
}

impl MarketRuntime {
    fn append_event(&mut self, event: DatabentoEvent) -> Result<()> {
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.ts_recv_ns;
        let (live_updates, snapshot_due, emitted_snapshot) = self.process_event(&event);
        // Batch for the live stream first: it should not wait on the archive
        // row. Records of one receive time share an envelope, as replay
        // merges them into one packet, and every row records its sequence.
        // An envelope goes out even when there is nothing to normalize, as a
        // trade whose side cannot be inferred leaves: a consumer watching
        // publisher_sequence for lost messages has to see every number.
        let sequence_number = self.live.add(
            event.ts_event_ns,
            event.ts_recv_ns,
            event.source_sequence,
            live_updates,
        );
        if snapshot_due {
            let emitted_live = self
                .pending_snapshot
                .as_ref()
                .is_some_and(|p| p.emitted_live_snapshot)
                || emitted_snapshot;
            self.pending_snapshot = Some(PendingMboSnapshot {
                ts_event_ns: event.ts_event_ns,
                ts_recv_ns: timestamp_ns,
                source_sequence: event.source_sequence,
                sequence_number,
                emitted_live_snapshot: emitted_live,
            });
        } else if emitted_snapshot && let Some(pending) = &mut self.pending_snapshot {
            pending.emitted_live_snapshot = true;
        }
        // The writer thread builds the row: this thread reads the next
        // message once it returns.
        // Held until the envelope is published (`flush_live`): queueing
        // it wakes the writer thread, which the live stream must not wait on.
        self.writer
            .hold_with(timestamp_ns, move || event.to_avro(sequence_number));
        Ok(())
    }

    /// Finalize any deferred MBO snapshot at the end of the `ts_recv_ns` batch,
    /// flush the live envelope, and release held archive rows to background
    /// writer threads.
    fn flush_live(&mut self) -> Result<()> {
        if let Some(pending) = self.pending_snapshot.take()
            && let Some(book) = &self.mbo_book
            && book.is_complete()
            && !book.in_snapshot()
        {
            if !pending.emitted_live_snapshot
                && let Ok(ts) = Timestamp::try_from(pending.ts_recv_ns)
            {
                let updates = live_updates_from_market_data_updates(vec![
                    MarketDataUpdate::recorder_book_snapshot(
                        book.to_book_snapshot(ts, self.instrument.clone()),
                    ),
                ]);
                self.live.add(
                    pending.ts_event_ns,
                    pending.ts_recv_ns,
                    pending.source_sequence,
                    updates,
                );
            }
            if let Some(snapshot_writer) = &mut self.snapshot_writer {
                let snapshot = book.capture_snapshot();
                let raw_symbol = self.config.raw_symbol.clone();
                snapshot_writer.hold_with(pending.ts_recv_ns, move || {
                    encode_snapshot_avro(
                        pending.ts_recv_ns,
                        pending.sequence_number,
                        &raw_symbol,
                        snapshot,
                    )
                });
            }
        }
        self.live.flush();
        self.writer.release()?;
        if let Some(snapshot_writer) = &mut self.snapshot_writer {
            snapshot_writer.release()?;
        }
        Ok(())
    }

    fn process_event(&mut self, event: &DatabentoEvent) -> (Vec<LiveMarketDataUpdate>, bool, bool) {
        if let DatabentoPayload::Mbo {
            action,
            side,
            order_id,
            price,
            size,
            flags,
        } = &event.payload
        {
            let Some(book) = &mut self.mbo_book else {
                return (Vec::new(), false, false);
            };
            let mut updates = book.apply_record(
                &self.instrument,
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
            crate::replay::mark_venue_time(
                &mut updates,
                crate::replay::venue_time(event.ts_event_ns, event.ts_recv_ns),
            );
            let emitted_snapshot = updates.iter().any(|u| u.as_book_snapshot().is_some());
            let live_updates = live_updates_from_market_data_updates(updates);
            let snapshot_due = book.is_complete()
                && !book.in_snapshot()
                && self
                    .next_snapshot_ns
                    .is_none_or(|due| event.ts_recv_ns >= due);
            if snapshot_due {
                self.next_snapshot_ns = Some(event.ts_recv_ns.saturating_add(SNAPSHOT_INTERVAL_NS));
            }
            return (live_updates, snapshot_due, emitted_snapshot);
        }
        (self.live_updates_for_event(event), false, false)
    }

    fn live_updates_for_event(&mut self, event: &DatabentoEvent) -> Vec<LiveMarketDataUpdate> {
        match &event.payload {
            DatabentoPayload::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                ..
            } => {
                self.side_inferer.observe_bbo(*bid_price, *ask_price);
                let bids = finite_positive_level(*bid_price, *bid_size)
                    .map(|level| vec![level])
                    .unwrap_or_default();
                let asks = finite_positive_level(*ask_price, *ask_size)
                    .map(|level| vec![level])
                    .unwrap_or_default();
                vec![LiveMarketDataUpdate::BookSnapshot { bids, asks }]
            }
            DatabentoPayload::Book { bids, asks, .. } => {
                if let (Some(best_bid), Some(best_ask)) = (bids.first(), asks.first()) {
                    self.side_inferer
                        .observe_bbo(best_bid.price, best_ask.price);
                }
                let bids = bids
                    .iter()
                    .filter_map(|level| finite_positive_level(level.price, level.size))
                    .collect();
                let asks = asks
                    .iter()
                    .filter_map(|level| finite_positive_level(level.price, level.size))
                    .collect();
                vec![LiveMarketDataUpdate::BookSnapshot { bids, asks }]
            }
            // A trade from a publisher the instrument does not carry (a TRF
            // print in Nasdaq Basic) is archived but not published as an
            // update, nor shown to the side inferer: replay skips it too.
            DatabentoPayload::Trade { .. }
                if !carries_trade(self.config.dataset, event.publisher_id) =>
            {
                Vec::new()
            }
            DatabentoPayload::Trade { side, price, size } => self
                .side_inferer
                .side_for_trade(*side, *price)
                .and_then(|side| {
                    let ts = Timestamp::try_from(event.ts_recv_ns).ok()?;
                    let mut updates = vec![MarketDataUpdate::trade_update(
                        self.instrument.clone(),
                        TradeUpdate::new(ts, side, *price, *size),
                    )];
                    crate::replay::mark_venue_time(
                        &mut updates,
                        crate::replay::venue_time(event.ts_event_ns, event.ts_recv_ns),
                    );
                    Some(live_updates_from_market_data_updates(updates))
                })
                .unwrap_or_default(),
            DatabentoPayload::Mbo { .. } => Vec::new(),
        }
    }
}

/// How a Databento market's archive files are opened. `dataset_root` is
/// the dataset's tree, `{MARKET_DATA_ROOT}/db/equsm`.
fn writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    stream_writer_spec(
        schema,
        codec,
        dataset_root,
        "events",
        market,
        recording_start_ns,
        segment_duration,
    )
}

fn snapshot_writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    stream_writer_spec(
        schema,
        codec,
        dataset_root,
        "snapshots",
        market,
        recording_start_ns,
        segment_duration,
    )
}

fn stream_writer_spec(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    stream: &str,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> RotatingWriterSpec {
    RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: dataset_root.join(stream),
        market_dir: market.raw_symbol.clone(),
        metadata: vec![
            ("dataset_kind".to_string(), stream.to_string()),
            ("exchange".to_string(), market.dataset.archive_dir()),
            ("raw_symbol".to_string(), market.raw_symbol.clone()),
            ("market_symbol".to_string(), market.symbol.clone()),
            (
                "market_definition".to_string(),
                market.definition_json.clone(),
            ),
            ("schema_version".to_string(), "v1".to_string()),
        ],
        recording_start_ns,
        segment_duration,
        label: "Databento",
    }
}

/// One background rotating writer for a Databento market's event stream.
fn new_background(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "databento-avro-writer",
        writer_spec(
            schema,
            codec,
            dataset_root,
            market,
            recording_start_ns,
            segment_duration,
        ),
    )
}

/// One background rotating writer for a Databento MBO market's snapshot stream.
fn new_snapshot_background(
    schema: &'static AvroSchema,
    codec: Codec,
    dataset_root: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "databento-snapshot-avro-writer",
        snapshot_writer_spec(
            schema,
            codec,
            dataset_root,
            market,
            recording_start_ns,
            segment_duration,
        ),
    )
}

#[cfg(test)]
#[path = "databento_tests.rs"]
mod tests;
