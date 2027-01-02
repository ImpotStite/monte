//! Crypto.com Exchange (`CDC`) public market-data recorder for Spot pairs
//! (`CCY_PAIR`) and linear perpetual swaps (`PERPETUAL_SWAP`).
//!
//! Connects to the unified Exchange v1 public WebSocket
//! (`wss://stream.crypto.com/exchange/v1/market`), subscribing to
//! `book.<instrument_name>.<depth>` (`SNAPSHOT_AND_UPDATE`, default 50 levels
//! at 10 ms cadence) and `trade.<instrument_name>`.
//!
//! A local order book per market verifies `pu`/`u` sequence continuity,
//! resubscribes on a gap to trigger a fresh full `book` snapshot, and writes a
//! periodic minute book image so replay can seed close to any start time.

mod config;
mod parse;
#[cfg(test)]
mod tests;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::local_book::{PrevSequenceCheck, SequencedLocalBook};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns, optional_long_value,
    periodic_images_enabled,
};
use crate::recorder_output;
use crate::recorder_websocket::{ReadyFrames, connect_websocket};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use config::{Config, MarketConfig};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_venues::cdc;
use parse::{BookDeltaMsg, BookSnapshotMsg, CdcPayload, ParsedMessage, ParsedTrade, parse_message};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{Duration, Instant, interval, sleep, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// Exit if no WebSocket frame arrives within 3x Crypto.com's 30 s server
/// heartbeat interval so the service manager restarts a silently half-open
/// connection.
const SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 90 });
/// Consecutive book sequence gaps on one market before exiting with an error
/// rather than resubscribing forever.
const MAX_CONSECUTIVE_GAPS: u32 = 3;
/// Maximum channels per WebSocket subscribe/unsubscribe request.
const SUBSCRIBE_CHUNK_SIZE: usize = 50;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/cdc_market_event.avsc"))
            .context("failed to parse CDC Avro schema")?,
    ));
    let app = App::from_config(config, schema)?;
    app.run().await
}

struct App {
    ws_url: String,
    book_depth: usize,
    book_update_frequency_ms: u64,
    subscribe_delay: Duration,
    data_dir: PathBuf,
    avro_codec: Codec,
    segment_duration: Option<Duration>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    resubscribe: Vec<String>,
    pending_heartbeats: Vec<i64>,
    next_request_id: i64,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        if config.markets.is_empty() {
            bail!("the recorded instruments list no CDC market");
        }
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("cdc-market-data-writer");
        let publisher_session_id = new_publisher_session_id("cdc");
        let markets = config
            .markets
            .into_iter()
            .map(|market| {
                Ok((
                    market.instrument_name.clone(),
                    MarketRuntime::new(
                        market,
                        schema,
                        config.avro_codec.codec(),
                        config.data_dir.clone(),
                        recording_start_ns,
                        config.segment_duration,
                        publisher.clone(),
                        &publisher_session_id,
                    )?,
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self {
            ws_url: config.ws_url,
            book_depth: config.book_depth,
            book_update_frequency_ms: config.book_update_frequency_ms,
            subscribe_delay: config.subscribe_delay,
            data_dir: config.data_dir,
            avro_codec: config.avro_codec.codec(),
            segment_duration: config.segment_duration,
            run_seconds: config.run_seconds,
            schema,
            markets,
            resubscribe: Vec::new(),
            pending_heartbeats: Vec::new(),
            next_request_id: 1,
            min_event_timestamp_ns,
            publisher,
            publisher_session_id,
        })
    }

    fn book_channel(&self, instrument_name: &str) -> String {
        format!("book.{instrument_name}.{}", self.book_depth)
    }

    fn trade_channel(instrument_name: &str) -> String {
        format!("trade.{instrument_name}")
    }

    fn take_request_id(&mut self) -> i64 {
        let id = self.next_request_id;
        self.next_request_id = self.next_request_id.saturating_add(1);
        id
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        if !self.subscribe_delay.is_zero() {
            tokio::select! {
                _ = sleep(self.subscribe_delay) => {}
                _ = shutdown.recv() => return Ok(()),
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => return Ok(()),
            }
        }

        let mut instruments: Vec<String> = self.markets.keys().cloned().collect();
        instruments.sort();
        self.subscribe(&mut ws, &instruments).await?;

        let mut last_message = Instant::now();
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail!(
                            "CDC websocket silent for {:?}",
                            last_message.elapsed()
                        );
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    self.write_due_images(now_timestamp_ns()?)?;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, new_config).await?;
                    } else {
                        config_refresh = None;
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
                message = ws.next() => {
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail!("CDC websocket closed");
                        };
                        last_message = Instant::now();
                        match message.context("CDC websocket error")? {
                            Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                            Message::Binary(bytes) => {
                                let text = std::str::from_utf8(&bytes)
                                    .context("CDC websocket binary message is not UTF-8")?;
                                self.handle_text(text, received_timestamp_ns)?;
                            }
                            Message::Ping(payload) => {
                                ws.send(Message::Pong(payload))
                                    .await
                                    .context("failed to send CDC pong")?;
                            }
                            Message::Close(frame) => bail!(
                                "CDC websocket closed by the venue: {frame:?}"
                            ),
                            Message::Pong(_) | Message::Frame(_) => {}
                        }
                        self.respond_heartbeats(&mut ws).await?;
                        self.resubscribe_lost_books(&mut ws).await?;
                        let Some(next) = ready.next(&mut ws, &receive_clock) else {
                            break;
                        };
                        frame = (next.message, next.received_ns);
                    }
                }
            }
            self.flush_live()?;
        }

        Ok(())
    }

    async fn subscribe<S>(&mut self, ws: &mut S, instruments: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for chunk in instruments.chunks(SUBSCRIBE_CHUNK_SIZE) {
            let book_channels: Vec<String> =
                chunk.iter().map(|inst| self.book_channel(inst)).collect();
            let id = self.take_request_id();
            self.send_ws(
                ws,
                json!({
                    "id": id,
                    "method": "subscribe",
                    "nonce": unix_ms(),
                    "params": {
                        "channels": book_channels,
                        "book_subscription_type": "SNAPSHOT_AND_UPDATE",
                        "book_update_frequency": self.book_update_frequency_ms,
                    },
                }),
            )
            .await?;

            let trade_channels: Vec<String> =
                chunk.iter().map(|inst| Self::trade_channel(inst)).collect();
            let id = self.take_request_id();
            self.send_ws(
                ws,
                json!({
                    "id": id,
                    "method": "subscribe",
                    "nonce": unix_ms(),
                    "params": {
                        "channels": trade_channels,
                    },
                }),
            )
            .await?;
        }
        Ok(())
    }

    async fn respond_heartbeats<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.pending_heartbeats.is_empty() {
            return Ok(());
        }
        let ids = std::mem::take(&mut self.pending_heartbeats);
        for id in ids {
            self.send_ws(
                ws,
                json!({
                    "id": id,
                    "method": "public/respond-heartbeat",
                }),
            )
            .await?;
        }
        Ok(())
    }

    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let instruments = std::mem::take(&mut self.resubscribe);
        for chunk in instruments.chunks(SUBSCRIBE_CHUNK_SIZE) {
            let book_channels: Vec<String> =
                chunk.iter().map(|inst| self.book_channel(inst)).collect();
            let unsub_id = self.take_request_id();
            self.send_ws(
                ws,
                json!({
                    "id": unsub_id,
                    "method": "unsubscribe",
                    "nonce": unix_ms(),
                    "params": {
                        "channels": book_channels,
                    },
                }),
            )
            .await?;
            let sub_id = self.take_request_id();
            self.send_ws(
                ws,
                json!({
                    "id": sub_id,
                    "method": "subscribe",
                    "nonce": unix_ms(),
                    "params": {
                        "channels": book_channels,
                        "book_subscription_type": "SNAPSHOT_AND_UPDATE",
                        "book_update_frequency": self.book_update_frequency_ms,
                    },
                }),
            )
            .await?;
        }
        Ok(())
    }

    async fn send_ws<S>(&self, ws: &mut S, body: serde_json::Value) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        ws.send(Message::Text(body.to_string().into()))
            .await
            .context("failed to send CDC websocket request")
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.ws_url
            || new_config.book_depth != self.book_depth
            || new_config.book_update_frequency_ms != self.book_update_frequency_ms
        {
            crate::events::restart_required(
                "cdc",
                crate::events::RestartSetting::Connection,
                "websocket URL or book parameters",
            );
            return Ok(());
        }
        let new_markets: Vec<MarketConfig> = new_config
            .markets
            .into_iter()
            .filter(|m| !self.markets.contains_key(&m.instrument_name))
            .collect();
        if new_markets.is_empty() {
            return Ok(());
        }
        let recording_start_ns = now_timestamp_ns()?;
        let mut added = Vec::with_capacity(new_markets.len());
        for market in new_markets {
            let name = market.instrument_name.clone();
            let runtime = MarketRuntime::new(
                market,
                self.schema,
                self.avro_codec,
                self.data_dir.clone(),
                recording_start_ns,
                self.segment_duration,
                self.publisher.clone(),
                &self.publisher_session_id,
            )?;
            self.markets.insert(name.clone(), runtime);
            added.push(name);
        }
        self.subscribe(ws, &added).await?;
        for name in &added {
            crate::events::market_added("cdc", None, name);
        }
        Ok(())
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        match parse_message(text)? {
            ParsedMessage::Control => Ok(()),
            ParsedMessage::Heartbeat(id) => {
                self.pending_heartbeats.push(id);
                Ok(())
            }
            ParsedMessage::Error(err) => bail!("CDC websocket error: {err}"),
            ParsedMessage::BookSnapshots(snaps) => {
                for snap in snaps {
                    self.handle_book_snapshot(snap, received_timestamp_ns)?;
                }
                Ok(())
            }
            ParsedMessage::BookDeltas(deltas) => {
                for delta in deltas {
                    self.handle_book_delta(delta, received_timestamp_ns)?;
                }
                Ok(())
            }
            ParsedMessage::Trades(trades) => self.handle_trades(trades, received_timestamp_ns),
        }
    }

    fn handle_book_snapshot(
        &mut self,
        snap: BookSnapshotMsg,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let Some(market) = self.markets.get_mut(&snap.instrument_name) else {
            return Ok(());
        };
        market.book.reset(&snap.bids, &snap.asks, snap.update_id);
        market.last_book_received_ns = Some(received_timestamp_ns);
        market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
        let (bids, asks) = market.book.image();
        market.append_event(
            snap.timestamp_ns,
            snap.event_timestamp_ns,
            received_timestamp_ns,
            Some(snap.update_id),
            CdcPayload::Snapshot { bids, asks },
        )
    }

    fn handle_book_delta(&mut self, delta: BookDeltaMsg, received_timestamp_ns: i64) -> Result<()> {
        let Some(market) = self.markets.get_mut(&delta.instrument_name) else {
            return Ok(());
        };
        if !market.book.is_synced() {
            return Ok(());
        }
        match market
            .book
            .check_prev_sequence(Some(delta.prev_update_id), delta.update_id)
        {
            None | Some(PrevSequenceCheck::Stale) => return Ok(()),
            Some(PrevSequenceCheck::Gap {
                expected_prev,
                got_prev,
            }) => {
                let got_pu = got_prev.unwrap_or(-1);
                market.consecutive_gaps += 1;
                if market.consecutive_gaps >= MAX_CONSECUTIVE_GAPS {
                    bail!(
                        "CDC {} book hit {} consecutive sequence gaps \
                         (expected pu={expected_prev}, got pu={got_pu}, u={})",
                        delta.instrument_name,
                        market.consecutive_gaps,
                        delta.update_id
                    );
                }
                crate::events::BookGap {
                    venue: "cdc",
                    symbol: Some(&delta.instrument_name),
                    expected: Some(expected_prev),
                    got: got_prev,
                    gaps_in_a_row: Some(market.consecutive_gaps),
                    ..Default::default()
                }
                .log();
                market.book.invalidate();
                market.next_image_ns = None;
                market.last_book_received_ns = None;
                // Emit an empty snapshot marker so live and replay consumers
                // unseed the book until the resubscribe snapshot arrives.
                market.append_event(
                    delta.timestamp_ns,
                    delta.event_timestamp_ns,
                    received_timestamp_ns,
                    None,
                    CdcPayload::Snapshot {
                        bids: Vec::new(),
                        asks: Vec::new(),
                    },
                )?;
                if !self.resubscribe.contains(&delta.instrument_name) {
                    self.resubscribe.push(delta.instrument_name);
                }
                return Ok(());
            }
            Some(PrevSequenceCheck::Apply) => {
                market.consecutive_gaps = 0;
                market.last_book_received_ns = Some(received_timestamp_ns);
            }
        }
        let timestamp_ns = delta.timestamp_ns;
        let event_timestamp_ns = delta.event_timestamp_ns;
        let update_id = delta.update_id;
        let changes = delta.into_changes();
        market.book.apply(&changes, update_id);
        if changes.is_empty() {
            return Ok(());
        }
        market.append_event(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            Some(update_id),
            CdcPayload::L2Update { changes },
        )
    }

    fn handle_trades(
        &mut self,
        trades: Vec<ParsedTrade>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        // Entries may name their own instrument. Each market needs its own
        // boundary even if several appear in the same trade message.
        let single = trades.len() == 1;
        let mut started = std::collections::HashSet::new();
        for trade in trades {
            if trade.timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let Some(market) = self.markets.get_mut(&trade.instrument_name) else {
                continue;
            };
            market.append_event(
                trade.timestamp_ns,
                None,
                received_timestamp_ns,
                None,
                CdcPayload::Trade {
                    side: trade.side,
                    price: trade.price,
                    size: trade.size,
                    trade_id: trade.trade_id,
                    extra: crate::level_events::TradeBatchStart(
                        single || started.insert(trade.instrument_name),
                    ),
                },
            )?;
        }
        Ok(())
    }

    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            if !market.book.is_synced() || market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns)
            {
                continue;
            }
            let Some(last_received_ns) = market.last_book_received_ns else {
                continue;
            };
            market.next_image_ns = Some(next_image_ns(now_ns));
            let (bids, asks) = market.book.image();
            // Synthetic minute image: timestamp_ns == received_timestamp_ns so
            // replay::venue_time returns None, and event_timestamp_ns is None.
            market.append_minute_image(
                now_ns,
                last_received_ns,
                market.book.last_update_id(),
                CdcPayload::Snapshot { bids, asks },
            )?;
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        recorder_output::close_expired(self.markets.values_mut().map(|m| &mut m.writer), now_ns)
    }

    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_all(&mut self.markets, |m| (&mut m.live, &mut m.writer))
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets.values_mut().map(|m| &mut m.writer))
    }
}

struct MarketRuntime {
    config: MarketConfig,
    book: SequencedLocalBook,
    consecutive_gaps: u32,
    next_image_ns: Option<i64>,
    last_book_received_ns: Option<i64>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    #[allow(clippy::too_many_arguments)]
    fn new(
        config: MarketConfig,
        schema: &'static Schema,
        codec: Codec,
        data_dir: PathBuf,
        recording_start_ns: i64,
        segment_duration: Option<Duration>,
        publisher: BestEffortNatsPublisher,
        publisher_session_id: &str,
    ) -> Result<Self> {
        let live = LiveBatcher::new(
            publisher,
            LiveEnvelopeHeader::for_market(
                cdc::VENUE,
                &config.instrument_symbol,
                Some(config.kind.as_str()),
                publisher_session_id,
            ),
        );
        let writer = RotatingAvroWriter::spawn(
            "cdc-avro-writer",
            RotatingWriterSpec {
                schema,
                codec,
                dataset_dir: data_dir.join("events"),
                market_dir: config.instrument_name.clone(),
                metadata: vec![
                    ("dataset_kind".to_string(), "events".to_string()),
                    ("exchange".to_string(), "cdc".to_string()),
                    (
                        "instrument_name".to_string(),
                        config.instrument_name.clone(),
                    ),
                    ("symbol".to_string(), config.instrument_symbol.clone()),
                    ("instrument".to_string(), config.instrument.clone()),
                    (
                        "market_definition".to_string(),
                        config.definition_json.clone(),
                    ),
                    ("schema_version".to_string(), "v1".to_string()),
                ],
                recording_start_ns,
                segment_duration,
                label: "CDC",
            },
        )?;
        Ok(Self {
            config,
            book: SequencedLocalBook::default(),
            consecutive_gaps: 0,
            next_image_ns: None,
            last_book_received_ns: None,
            live,
            writer,
        })
    }

    fn append_event(
        &mut self,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: CdcPayload,
    ) -> Result<()> {
        self.append_event_with_live_time(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            payload,
        )
    }

    fn append_minute_image(
        &mut self,
        now_ns: i64,
        live_received_ns: i64,
        source_sequence: Option<i64>,
        payload: CdcPayload,
    ) -> Result<()> {
        self.append_event_with_live_time(
            now_ns,
            None,
            now_ns,
            live_received_ns,
            live_received_ns,
            source_sequence,
            payload,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn append_event_with_live_time(
        &mut self,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        live_timestamp_ns: i64,
        live_received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: CdcPayload,
    ) -> Result<()> {
        if payload.starts_trade_batch() {
            self.live.mark_raw_trade_batch(live_received_timestamp_ns);
        }
        let updates = payload.live_batch_updates(timestamp_ns);
        let sequence_number = self.live.add(
            live_timestamp_ns,
            live_received_timestamp_ns,
            source_sequence,
            updates,
        );
        let instrument_name = self.config.instrument_name.clone();
        let symbol = self.config.instrument_symbol.clone();
        self.writer.hold_with(received_timestamp_ns, move || {
            let event_type = payload.event_type();
            let payload_value = payload.to_avro();
            Value::Record(vec![
                ("eventType".to_string(), event_type),
                ("sequenceNumber".to_string(), Value::Long(sequence_number)),
                (
                    "sourceSequence".to_string(),
                    optional_long_value(source_sequence),
                ),
                (
                    "eventTimestampNs".to_string(),
                    optional_long_value(event_timestamp_ns),
                ),
                ("timestampNs".to_string(), Value::Long(timestamp_ns)),
                (
                    "receivedTimestampNs".to_string(),
                    Value::Long(received_timestamp_ns),
                ),
                ("instrumentName".to_string(), Value::String(instrument_name)),
                ("symbol".to_string(), Value::String(symbol)),
                ("payload".to_string(), payload_value),
            ])
        });
        Ok(())
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}
