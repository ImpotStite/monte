//! Spot and linear perpetual books and trades on Kraken WebSocket v2.
//!
//! The book channel sends a snapshot on subscribe, then the levels that
//! changed, each message carrying a CRC32 checksum of the top of the book.
//! Spot snapshots and crossed diffs are applied to the local book ([`book`]) and
//! checksum-verified before publishing. Non-crossed incremental diffs for a
//! synced book are published live to NATS immediately before local `BTreeMap`
//! mutation and CRC32 verification; on the rare checksum mismatch, the
//! recorder immediately emits an empty-snapshot unseed marker and resubscribes
//! the pair for a fresh snapshot. Futures verifies every delta before publishing.
//! The recorder also writes an image of the verified book
//! every minute, which replay seeds from, and a removal for every level the
//! book drops for falling outside the subscribed depth.
//!
//! Trades are subscribed without Kraken's snapshot of recent trades, so a
//! reconnect does not archive trades a second time.

mod book;
mod config;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::events::{BookLoss, LostReason};
use crate::level_events::{ArchivedTradeSide, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorder_common::{
    AvroCodecChoice, IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns,
    optional_long_value, periodic_images_enabled,
};
use crate::recorder_output;
use crate::recorder_websocket::{ReadyFrames, connect_websocket};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema, types::Value};
use book::{Book, ParsedLevel, Precision, ScaledLevel};
use chrono::DateTime;
use config::{Config, MarketConfig};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::Side;
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "Kraken";
/// Kraken sends a heartbeat every second a subscribed connection is
/// otherwise quiet, so this long without any message means the connection
/// is gone even though no Close came.
#[cfg(not(test))]
const SILENCE_LIMIT: Duration = Duration::from_secs(15);
#[cfg(test)]
const SILENCE_LIMIT: Duration = Duration::from_millis(200);
const TRADE_SIDE: ArchivedTradeSide = ArchivedTradeSide::Aggressor;
/// Checksum mismatches with no verified update between them before the
/// recorder gives up and exits. One is a lost message the resubscribe
/// recovers from; three in a row is a bug, which should restart the
/// recorder where it shows, not leave it resubscribing quietly.
const MAX_CONSECUTIVE_MISMATCHES: u32 = 3;

pub async fn run_from_env() -> Result<()> {
    run(false).await
}

pub async fn run_futures_from_env() -> Result<()> {
    run(true).await
}

async fn run(futures: bool) -> Result<()> {
    dotenv().ok();

    // Baseline the file before REST discovery so a concurrent addition
    // is picked up even if discovery takes longer than the refresh interval.
    let config_refresh = spawn_config_watcher(
        &[crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV],
        move || Config::load(futures),
    )?;
    let config = Config::load(futures).await?;
    // One writer per product category; a backfill uses its own staging root. Claimed
    // here rather than in `Config::from_env`, which the config watcher re-runs:
    // a second claim opens a second descriptor and conflicts with our own lock.
    let category = if futures { "perp" } else { "spot" };
    crate::archive_lock::claim_category(&config.data_dir, category)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/kraken_market_event.avsc"))
            .context("failed to parse Kraken Avro schema")?,
    ));
    let mut app = App::new(config, schema)?;
    let mut shutdown = ShutdownSignal::new()?;
    let stop_at = app.run_seconds.map(|duration| Instant::now() + duration);
    let result = tokio::select! {
        result = app.run_loop(config_refresh) => result,
        _ = shutdown.recv() => Ok(()),
        _ = async {
            match stop_at {
                Some(at) => sleep_until(at).await,
                None => std::future::pending().await,
            }
        } => Ok(()),
    };
    let flush_result = app.flush_live();
    let close_result = app.close_writers();
    result.and(flush_result).and(close_result)
}

/// The `venue` of a log event: the name its recorder was started with.
fn log_venue(futures: bool) -> &'static str {
    if futures { "kraken_futures" } else { "kraken" }
}

struct App {
    futures: bool,
    ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    book_depth: usize,
    avro_codec: AvroCodecChoice,
    data_dir: PathBuf,
    segment_duration: Option<Duration>,
    /// By Kraken pair, `USDC/USD`.
    markets: HashMap<String, MarketRuntime>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Pairs whose book failed its checksum, to resubscribe for a snapshot.
    resubscribe: Vec<String>,
}

impl App {
    fn new(config: Config, schema: &'static Schema) -> Result<Self> {
        let mut app = Self {
            futures: config.futures,
            ws_url: config.ws_url.clone(),
            run_seconds: config.run_seconds,
            schema,
            book_depth: config.book_depth,
            avro_codec: config.avro_codec,
            data_dir: config.data_dir.clone(),
            segment_duration: config.segment_duration,
            markets: HashMap::new(),
            publisher: BestEffortNatsPublisher::from_env(if config.futures {
                "kraken-futures-market-data-writer"
            } else {
                "kraken-market-data-writer"
            }),
            publisher_session_id: new_publisher_session_id("kraken"),
            resubscribe: Vec::new(),
        };
        for market in config.markets {
            app.add_market(market)?;
        }
        Ok(app)
    }

    async fn run_loop(
        &mut self,
        mut config_refresh: crate::config_refresh::ConfigRefresh<Config>,
    ) -> Result<()> {
        let (mut ws, receive_clock) =
            tokio::time::timeout(SILENCE_LIMIT, connect_websocket(&self.ws_url))
                .await
                .context("Kraken websocket connection timed out")?
                .with_context(|| format!("failed to connect {}", self.ws_url))?;
        let pairs = self.markets.keys().cloned().collect::<Vec<_>>();
        self.subscribe(&mut ws, &pairs).await?;

        #[cfg(not(test))]
        let mut rotate_tick = interval(Duration::from_secs(1));
        #[cfg(test)]
        let mut rotate_tick = interval(Duration::from_millis(50));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail!(
                            "Kraken websocket sent nothing for {}s, not even a heartbeat",
                            SILENCE_LIMIT.as_secs()
                        );
                    }
                    for (pair, market) in &self.markets {
                        market.check_subscription(pair)?;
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
                message = ws.next() => {
                    // Take every frame that is ready before publishing, so the
                    // frames of one socket read go out as one envelope per market.
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail!("Kraken websocket closed");
                        };
                        last_message = Instant::now();
                        match message.context("Kraken websocket error")? {
                            Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                            Message::Binary(bytes) => {
                                let text = std::str::from_utf8(&bytes)
                                    .context("Kraken websocket binary message is not UTF-8")?;
                                self.handle_text(text, received_timestamp_ns)?;
                            }
                            Message::Ping(payload) => {
                                tokio::time::timeout(SILENCE_LIMIT, ws.send(Message::Pong(payload))).await.context("Kraken pong timed out")?.context("failed to send Kraken pong")?;
                            }
                            Message::Close(frame) => {
                                bail!("Kraken websocket closed by the venue: {frame:?}")
                            }
                            Message::Pong(_) | Message::Frame(_) => {}
                        }
                        self.resubscribe_lost_books(&mut ws).await?;
                        let Some(next) = ready.next(&mut ws, &receive_clock) else {
                            break;
                        };
                        frame = (next.message, next.received_ns);
                    }
                }
            }
            // Publish what the frames, timers and snapshots just handled gathered.
            self.flush_live()?;
        }
    }

    async fn subscribe<S>(&mut self, ws: &mut S, pairs: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.futures {
            for pair in pairs {
                let market = self.markets.get_mut(pair).unwrap();
                market.book_requested = Some(Instant::now());
                market.trade_requested = market.book_requested;
            }
        }
        self.send(ws, book_request("subscribe", pairs, self.book_depth))
            .await?;
        self.send(
            ws,
            json!({
                "method": "subscribe",
                "params": {"channel": "trade", "symbol": pairs, "snapshot": false},
            }),
        )
        .await
    }

    async fn send<S>(&self, ws: &mut S, mut request: serde_json::Value) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.futures {
            request["params"]["asset_class"] = json!("derivatives");
        }
        tokio::time::timeout(
            SILENCE_LIMIT,
            ws.send(Message::Text(request.to_string().into())),
        )
        .await
        .context("Kraken request timed out")?
        .with_context(|| format!("failed to send Kraken request {request}"))
    }

    /// Resubscribe the books that failed their checksum. Kraken answers the
    /// subscribe with a new snapshot, which resets the book.
    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        // Publish invalidations before a recovery write can block.
        self.flush_live()?;
        let pairs = std::mem::take(&mut self.resubscribe);
        self.send(ws, book_request("unsubscribe", &pairs, self.book_depth))
            .await?;
        self.send(ws, book_request("subscribe", &pairs, self.book_depth))
            .await
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.ws_url || new_config.book_depth != self.book_depth {
            crate::events::restart_required(
                log_venue(self.futures),
                crate::events::RestartSetting::Connection,
                "websocket or depth settings",
            );
            return Ok(());
        }
        let new_markets = new_config
            .markets
            .into_iter()
            .filter(|market| !self.markets.contains_key(&market.pair))
            .collect::<Vec<_>>();
        for market in new_markets {
            let pair = market.pair.clone();
            self.add_market(market)?;
            self.subscribe(ws, std::slice::from_ref(&pair)).await?;
            crate::events::market_added(log_venue(self.futures), None, &pair);
        }
        Ok(())
    }

    fn add_market(&mut self, market: MarketConfig) -> Result<()> {
        let writer = new_background(
            self.schema,
            self.avro_codec.codec(),
            self.data_dir.clone(),
            &market,
            now_timestamp_ns()?,
            self.segment_duration,
        )?;
        self.markets.insert(
            market.pair.clone(),
            MarketRuntime {
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        monte_venues::kraken::VENUE,
                        &market.symbol,
                        Some(if market.futures { "perp" } else { "spot" }),
                        &self.publisher_session_id,
                    ),
                ),
                book: Book::new(market.precision, self.book_depth),
                state: BookState::AwaitingSnapshot,
                book_requested: None,
                trade_requested: None,
                consecutive_mismatches: 0,
                next_image_ns: None,
                last_book_received_ns: None,
                config: market,
                writer,
            },
        );
        Ok(())
    }

    /// Write the book of each market whose minute image is due.
    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            if market.state != BookState::Verified
                || market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns)
            {
                continue;
            }
            let Some(last_received_ns) = market.last_book_received_ns else {
                continue;
            };
            market.next_image_ns = Some(next_image_ns(now_ns));
            let (bids, asks) = market.book.image();
            market.append_minute_image(
                now_ns,
                last_received_ns,
                None,
                KrakenPayload::Snapshot { bids, asks },
            )?;
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        recorder_output::close_expired(self.markets.values_mut().map(|m| &mut m.writer), now_ns)
    }

    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_each(
            self.markets
                .values_mut()
                .map(|m| (&mut m.live, &mut m.writer)),
        )
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets.values_mut().map(|m| &mut m.writer))
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let envelope: Envelope =
            serde_json::from_str(text).with_context(|| format!("bad Kraken message {text}"))?;
        if envelope.method.is_some() {
            if envelope.success == Some(false) {
                bail!("Kraken websocket request failed: {text}");
            }
            if envelope.method.as_deref() == Some("subscribe")
                && envelope.success == Some(true)
                && let Some(result) = envelope.result
                && result["channel"] == "trade"
                && let Some(pair) = result["symbol"].as_str()
                && let Some(market) = self.markets.get_mut(pair)
            {
                market.trade_requested = None;
            }
            return Ok(());
        }
        match envelope.channel.as_deref() {
            Some("book") => {
                let message = BookMessage::from_envelope(envelope)?;
                self.handle_book(message, received_timestamp_ns)
            }
            Some("trade") => self.handle_trades(envelope, received_timestamp_ns),
            // heartbeat, status
            _ => Ok(()),
        }
    }

    fn handle_book(&mut self, message: BookMessage, received_timestamp_ns: i64) -> Result<()> {
        for data in message.data {
            let Some(market) = self.markets.get_mut(&data.symbol) else {
                continue;
            };
            if !message.snapshot && !market.state.synced() {
                // Lost its checksum; waiting for the snapshot that resets it.
                continue;
            }
            let parsed = data.parsed_levels(market.book.precision())?;
            if !market.config.futures && !message.snapshot && parsed.is_empty() {
                continue;
            }
            let timestamp_ns = match data.timestamp.as_deref() {
                Some(timestamp) => parse_time_ns(timestamp)?,
                None => received_timestamp_ns,
            };

            // Spot fast path: publish non-crossed incremental diffs for a synced
            // book immediately before BTreeMap mutation, checksum-digit
            // formatting, and CRC32 verification. On the rare checksum
            // mismatch, immediately emit an empty-snapshot unseed marker and
            // resubscribe.
            // Futures batches the entire read, including trades and depth
            // truncations, and never exposes a delta before CRC verification.
            if !market.config.futures
                && !message.snapshot
                && market.book.is_non_crossed_update(&parsed)
            {
                let venue_changes = parsed
                    .iter()
                    .map(|level| market.book.parsed_level_change(*level))
                    .collect::<Vec<_>>();
                let payload = KrakenPayload::L2Update {
                    changes: venue_changes,
                };
                let sequence_number =
                    market.publish_live_now(timestamp_ns, received_timestamp_ns, None, &payload);

                let scaled = data.scaled_levels(&parsed);
                let dropped = market.book.apply(&scaled);
                let checksum = market.book.checksum();
                if checksum != data.checksum {
                    market.emit_unseed_snapshot(timestamp_ns, received_timestamp_ns)?;
                    Self::record_checksum_mismatch(
                        market,
                        &mut self.resubscribe,
                        data.symbol,
                        checksum,
                        data.checksum,
                    )?;
                    continue;
                }
                market.consecutive_mismatches = 0;
                market.last_book_received_ns = Some(received_timestamp_ns);
                market.hold_archive(
                    sequence_number,
                    timestamp_ns,
                    received_timestamp_ns,
                    None,
                    payload,
                );
                if !dropped.is_empty() {
                    let dropped_changes = dropped
                        .iter()
                        .map(|level| market.book.level_change(level))
                        .collect::<Vec<_>>();
                    market.append_event(
                        timestamp_ns,
                        received_timestamp_ns,
                        None,
                        KrakenPayload::L2Update {
                            changes: dropped_changes,
                        },
                    )?;
                }
                continue;
            }

            // Verified path: snapshots and updates that touch/cross the cached
            // opposite top-of-book are applied and CRC32-verified before
            // publishing.
            let scaled = data.scaled_levels(&parsed);
            let dropped = if message.snapshot {
                market.book.reset(&scaled)
            } else {
                market.book.apply(&scaled)
            };
            let checksum = market.book.checksum();
            if checksum != data.checksum {
                if market.state.synced()
                    || (market.config.futures && market.state == BookState::AwaitingSnapshot)
                {
                    market.emit_unseed_snapshot(timestamp_ns, received_timestamp_ns)?;
                }
                Self::record_checksum_mismatch(
                    market,
                    &mut self.resubscribe,
                    data.symbol,
                    checksum,
                    data.checksum,
                )?;
                continue;
            }
            if !message.snapshot {
                market.consecutive_mismatches = 0;
            }
            market.last_book_received_ns = Some(received_timestamp_ns);
            let payload = if message.snapshot
                || market.state == BookState::Empty
                || (market.config.futures && market.book.is_empty())
            {
                market.book_requested = None;
                if market.next_image_ns.is_none() {
                    market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
                }
                let (bids, asks) = market.book.image();
                market.state = if market.config.futures && bids.is_empty() && asks.is_empty() {
                    BookState::Empty
                } else {
                    BookState::Verified
                };
                KrakenPayload::Snapshot { bids, asks }
            } else {
                let changes = scaled
                    .iter()
                    .chain(&dropped)
                    .map(|level| market.book.level_change(level))
                    .collect::<Vec<_>>();
                if changes.is_empty() {
                    continue;
                }
                KrakenPayload::L2Update { changes }
            };
            market.append_event(timestamp_ns, received_timestamp_ns, None, payload)?;
        }
        Ok(())
    }

    fn record_checksum_mismatch(
        market: &mut MarketRuntime,
        resubscribe: &mut Vec<String>,
        symbol: String,
        checksum: u32,
        expected: u32,
    ) -> Result<()> {
        market.consecutive_mismatches += 1;
        market.state = BookState::Invalidated;
        if market.config.futures {
            market.book_requested.get_or_insert_with(Instant::now);
        }
        market.last_book_received_ns = None;
        if market.consecutive_mismatches >= MAX_CONSECUTIVE_MISMATCHES {
            bail!(
                "{VENUE} {symbol} book failed its checksum {} times without a verified \
                 update between",
                market.consecutive_mismatches
            );
        }
        BookLoss::other(
            LostReason::ChecksumMismatch,
            format!("expected {expected}, computed {checksum}"),
        )
        .log(
            log_venue(market.config.futures),
            None,
            &symbol,
            Some(market.consecutive_mismatches),
        );
        resubscribe.push(symbol);
        Ok(())
    }

    fn handle_trades(&mut self, envelope: Envelope, received_timestamp_ns: i64) -> Result<()> {
        if envelope.kind.as_deref() == Some("snapshot") {
            // Subscribed without one; recent trades are archived already.
            return Ok(());
        }
        let Some(data) = envelope.data else {
            return Ok(());
        };
        let trades: Vec<WsTrade> =
            serde_json::from_str(data.get()).context("failed to decode Kraken trades")?;
        for trade in trades {
            let Some(market) = self.markets.get_mut(&trade.symbol) else {
                continue;
            };
            market.trade_requested = None;
            if market.config.futures && market.state == BookState::AwaitingSnapshot {
                market.emit_unseed_snapshot(received_timestamp_ns, received_timestamp_ns)?;
            }
            let precision = market.book.precision();
            let price = precision.price_f64(precision.price(trade.price.get())?);
            let size = precision.qty_f64(precision.qty(trade.qty.get())?);
            let timestamp_ns = parse_time_ns(&trade.timestamp)?;
            market.append_event(
                timestamp_ns,
                received_timestamp_ns,
                Some(trade.trade_id),
                KrakenPayload::Trade {
                    side: side_from_kraken(&trade.side)?,
                    price,
                    size,
                    trade_id: trade.trade_id.to_string(),
                    extra: KrakenTradeExtra {
                        ord_type: trade.ord_type,
                    },
                },
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BookState {
    AwaitingSnapshot,
    // Consumers have been told to discard the previous book.
    Invalidated,
    // A verified empty image can accept deltas locally. Publish the first
    // nonempty result as a full image so downstream books can seed.
    Empty,
    Verified,
}

impl BookState {
    fn synced(self) -> bool {
        matches!(self, Self::Verified | Self::Empty)
    }
}

struct MarketRuntime {
    config: MarketConfig,
    book: Book,
    /// Whether the book matched Kraken's checksum at its last message.
    state: BookState,
    book_requested: Option<Instant>,
    trade_requested: Option<Instant>,
    /// Checksum mismatches since the last verified update. A snapshot does
    /// not reset it: one can verify while every update after it fails.
    consecutive_mismatches: u32,
    /// When the next minute image is due, once the book has a snapshot.
    next_image_ns: Option<i64>,
    /// Receive time of the last verified venue book message applied to `book`.
    last_book_received_ns: Option<i64>,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn check_subscription(&self, pair: &str) -> Result<()> {
        for (name, requested) in [
            ("book snapshot", self.book_requested),
            ("trade subscription", self.trade_requested),
        ] {
            if requested.is_some_and(|start| start.elapsed() > SILENCE_LIMIT) {
                bail!("Kraken Futures {pair} missing {name}");
            }
        }
        Ok(())
    }

    fn append_event(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: KrakenPayload,
    ) -> Result<()> {
        self.append_event_with_live_time(
            timestamp_ns,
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
        payload: KrakenPayload,
    ) -> Result<()> {
        self.append_event_with_live_time(
            now_ns,
            now_ns,
            live_received_ns,
            live_received_ns,
            source_sequence,
            payload,
        )
    }

    fn publish_live_now(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: &KrakenPayload,
    ) -> i64 {
        let updates = payload.live_updates(TRADE_SIDE);
        let sequence_number = self.live.add(
            timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            updates,
        );
        self.live.flush();
        sequence_number
    }

    fn hold_archive(
        &mut self,
        sequence_number: i64,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: KrakenPayload,
    ) {
        let event = KrakenEvent {
            timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            pair: self.config.pair.clone(),
            symbol: self.config.symbol.clone(),
            payload,
        };
        self.writer.hold_with(received_timestamp_ns, move || {
            event.to_avro(sequence_number)
        });
    }

    /// Emit an empty book snapshot so live and replay consumers immediately
    /// unseed the book until the resubscribe snapshot arrives.
    fn emit_unseed_snapshot(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let payload = KrakenPayload::Snapshot {
            bids: Vec::new(),
            asks: Vec::new(),
        };
        if self.config.futures {
            self.state = BookState::Invalidated;
            return self.append_event(received_timestamp_ns, received_timestamp_ns, None, payload);
        }
        let sequence_number =
            self.publish_live_now(timestamp_ns, received_timestamp_ns, None, &payload);
        self.hold_archive(
            sequence_number,
            timestamp_ns,
            received_timestamp_ns,
            None,
            payload,
        );
        Ok(())
    }

    fn append_event_with_live_time(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        live_timestamp_ns: i64,
        live_received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: KrakenPayload,
    ) -> Result<()> {
        // Each Futures row can have a different venue time even within
        // one socket read. Flat updates only carry the envelope's clock.
        let updates = if self.config.futures {
            use crate::replay::level_archive::{LevelEvent, LevelEventKind};
            let kind = match &payload {
                KrakenPayload::Snapshot { bids, asks } => LevelEventKind::Snapshot {
                    snapshot_kind: 0,
                    bids: bids.clone(),
                    asks: asks.clone(),
                },
                KrakenPayload::L2Update { changes } => LevelEventKind::L2Update {
                    changes: changes.clone(),
                },
                KrakenPayload::Trade {
                    side, price, size, ..
                } => LevelEventKind::Trade {
                    side: TRADE_SIDE.aggressor_side(*side),
                    price: *price,
                    size: *size,
                    book_trade: true,
                    extra: Default::default(),
                },
            };
            let event = LevelEvent {
                timestamp_ns: live_received_timestamp_ns,
                venue_timestamp_ns: crate::replay::venue_time(
                    live_timestamp_ns,
                    live_received_timestamp_ns,
                ),
                source_sequence: source_sequence.and_then(|seq| u64::try_from(seq).ok()),
                kind,
            };
            crate::live_publish::live_updates_from_market_data_updates(
                event.into_updates(self.live.instrument_id().clone())?,
            )
        } else {
            payload.live_updates_for(
                TRADE_SIDE,
                self.live.instrument_id(),
                live_received_timestamp_ns,
                crate::replay::venue_time(live_timestamp_ns, live_received_timestamp_ns),
            )
        };
        // Batch for the live stream first: it should not wait on the archive
        // row. Every row of one envelope records its sequence number.
        let sequence_number = self.live.add(
            live_timestamp_ns,
            live_received_timestamp_ns,
            source_sequence,
            updates,
        );
        // Files segment on receive time, the clock a live strategy ran on.
        // The writer thread builds the row: this thread reads the next
        // message once it returns.
        // Held until the envelope is published (`flush_live`): queueing
        // it wakes the writer thread, which the live stream must not wait on.
        self.hold_archive(
            sequence_number,
            timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            payload,
        );
        Ok(())
    }
}

type KrakenPayload = LevelPayload<KrakenTradeExtra>;

#[derive(Clone)]
struct KrakenTradeExtra {
    ord_type: Option<String>,
}

impl TradeExtra for KrakenTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![(
            "ordType".to_string(),
            match self.ord_type {
                Some(kind) => Value::Union(1, Box::new(Value::String(kind))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        )]
    }
}

struct KrakenEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    source_sequence: Option<i64>,
    pair: String,
    symbol: String,
    payload: KrakenPayload,
}

impl KrakenEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        Value::Record(vec![
            ("eventType".to_string(), self.payload.event_type()),
            ("sequenceNumber".to_string(), Value::Long(sequence_number)),
            (
                "sourceSequence".to_string(),
                optional_long_value(self.source_sequence),
            ),
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            ("pair".to_string(), Value::String(self.pair)),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("payload".to_string(), self.payload.to_avro()),
        ])
    }
}

/// The fields every Kraken v2 message is told apart by. `data` stays raw so
/// numbers keep the digits Kraken sent.
#[derive(Deserialize)]
struct Envelope {
    #[serde(default)]
    method: Option<String>,
    result: Option<serde_json::Value>,
    #[serde(default)]
    success: Option<bool>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    data: Option<Box<RawValue>>,
}

struct BookMessage {
    snapshot: bool,
    data: Vec<BookData>,
}

impl BookMessage {
    fn from_envelope(envelope: Envelope) -> Result<Self> {
        let snapshot = match envelope.kind.as_deref() {
            Some("snapshot") => true,
            Some("update") => false,
            other => bail!("unsupported Kraken book message type {other:?}"),
        };
        let data = match envelope.data {
            Some(data) => {
                serde_json::from_str(data.get()).context("failed to decode Kraken book")?
            }
            None => Vec::new(),
        };
        Ok(Self { snapshot, data })
    }
}

/// A book message, if `text` is one.
#[cfg(test)]
fn parse_book_message(text: &str) -> Result<Option<BookMessage>> {
    let envelope: Envelope = serde_json::from_str(text)?;
    if envelope.method.is_some() || envelope.channel.as_deref() != Some("book") {
        return Ok(None);
    }
    BookMessage::from_envelope(envelope).map(Some)
}

#[derive(Deserialize)]
struct BookData {
    symbol: String,
    #[serde(default)]
    bids: Vec<WsLevel>,
    #[serde(default)]
    asks: Vec<WsLevel>,
    checksum: u32,
    #[serde(default)]
    timestamp: Option<String>,
}

impl BookData {
    #[cfg(test)]
    fn levels(&self, precision: Precision) -> Result<Vec<ScaledLevel>> {
        let parsed = self.parsed_levels(precision)?;
        Ok(self.scaled_levels(&parsed))
    }

    fn parsed_levels(&self, precision: Precision) -> Result<Vec<ParsedLevel>> {
        let mut levels = Vec::with_capacity(self.bids.len() + self.asks.len());
        for level in &self.bids {
            levels.push(ParsedLevel::parse(
                Side::Buy,
                level.price.get(),
                level.qty.get(),
                precision,
            )?);
        }
        for level in &self.asks {
            levels.push(ParsedLevel::parse(
                Side::Sell,
                level.price.get(),
                level.qty.get(),
                precision,
            )?);
        }
        Ok(levels)
    }

    fn scaled_levels(&self, parsed: &[ParsedLevel]) -> Vec<ScaledLevel> {
        let raw = self.bids.iter().chain(self.asks.iter());
        parsed
            .iter()
            .zip(raw)
            .map(|(level, raw)| ScaledLevel::from_parsed(*level, raw.price.get(), raw.qty.get()))
            .collect()
    }
}

#[derive(Deserialize)]
struct WsLevel {
    price: Box<RawValue>,
    qty: Box<RawValue>,
}

#[derive(Deserialize)]
struct WsTrade {
    symbol: String,
    side: String,
    price: Box<RawValue>,
    qty: Box<RawValue>,
    #[serde(default)]
    ord_type: Option<String>,
    trade_id: i64,
    timestamp: String,
}

fn book_request(method: &str, pairs: &[String], depth: usize) -> serde_json::Value {
    let mut params = json!({"channel": "book", "symbol": pairs, "depth": depth});
    if method == "subscribe" {
        params["snapshot"] = json!(true);
    }
    json!({"method": method, "params": params})
}

/// One background rotating writer for a Kraken pair.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "kraken-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join("events"),
            market_dir: market.market_dir(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "kraken".to_string()),
                ("pair".to_string(), market.pair.clone()),
                ("symbol".to_string(), market.symbol.clone()),
                ("instrument".to_string(), market.instrument()),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Kraken",
        },
    )
}

fn side_from_kraken(value: &str) -> Result<Side> {
    match value {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => bail!("unsupported Kraken trade side {other}"),
    }
}

fn parse_time_ns(value: &str) -> Result<i64> {
    DateTime::parse_from_rfc3339(value)
        .with_context(|| format!("invalid Kraken timestamp {value}"))?
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("Kraken timestamp {value} is out of range"))
}

#[cfg(test)]
mod tests;
