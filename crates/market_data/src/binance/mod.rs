use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{ConfigRefresh, recv_refresh, spawn_config_watcher};
use crate::level_events::{
    Level, LevelChange, LevelPayload, RPI_TRADE_TYPE, TradeExtra, is_book_trade_type,
    levels_from_string_pairs,
};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    WsStr, normalize_symbol, now_timestamp_ns, optional_long_value, optional_value,
    parse_decimal_f64, periodic_images_enabled, timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    Connection, Handled, ReadyFrames, Session, bail_lost, connect_websocket, record_connections,
};
use crate::replay::binance_book::{BinanceBookState, is_valid_bbo};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use monte_core::Side;
use monte_venues::binance;
use serde::{Deserialize, de};
#[cfg(test)]
use serde_json::Value as JsonValue;
use serde_json::{json, value::RawValue};
use std::{
    collections::{HashMap, HashSet},
    ops::Deref,
    path::PathBuf,
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{
    Error as WsError, Message, client::IntoClientRequest, http::HeaderValue,
};

/// The venue as error messages name it.
const VENUE: &str = "Binance";
/// Every field the spot and USD-M book streams send, archived or dropped.
const DEPTH_FIELDS: &[&str] = &[
    "e",
    "E",
    "T",
    "s",
    "ps",
    "U",
    "u",
    "pu",
    "b",
    "a",
    "bids",
    "asks",
    "lastUpdateId",
    "st",
];
/// Every field the spot and USD-M trade streams send, archived or dropped.
const TRADE_FIELDS: &[&str] = &["e", "E", "T", "s", "t", "p", "q", "m", "M", "X", "st"];
/// Every field the spot and USD-M `@bookTicker` streams send, archived or dropped.
const BOOK_TICKER_FIELDS: &[&str] = &["e", "u", "E", "T", "s", "b", "B", "a", "A", "ps", "st"];
/// Client WebSocket ping cadence. Binance answers client pings with a pong,
/// so a silent connection fails within [`SILENCE_LIMIT`] instead of hanging
/// indefinitely on a black-holed TCP socket.
const HEARTBEAT_PERIOD: Duration = Duration::from_secs(20);
/// Fail if no WebSocket frame arrives within 3x [`HEARTBEAT_PERIOD`] so the
/// recorder reconnects a half-open connection.
const SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 60 });
/// Fail if no data message (text or binary) arrives for this long. A
/// connection can keep answering our pings after its streams stop, and
/// [`SILENCE_LIMIT`] counts those pongs, so it never fires on one.
const DATA_SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 3 } else { 120 });

pub(crate) mod book_sync;
mod config;
pub(crate) mod depth_snapshot;
mod diff_book;
mod sbe;

use crate::binance::depth_snapshot::{SnapshotFetcher, SnapshotResult};
use config::{BinanceCategory, BookStream, Config, MarketConfig, market_streams};
use diff_book::DiffBook;
pub(crate) use diff_book::{FastGapLog, level_changes};
use sbe::SbeStreamEvent;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // One writer per venue tree, or per category of it; a backfill uses its
    // own staging root. Claimed here rather than in `Config::from_env`, which
    // the config watcher re-runs: a second claim opens a second descriptor and
    // conflicts with our own lock.
    match config.category {
        Some(category) => crate::archive_lock::claim_category(&config.data_dir, category.as_str())?,
        None => crate::archive_lock::claim(&config.data_dir)?,
    }
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc"))
            .context("failed to parse Binance Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: BinanceCategory,
    ws_url: String,
    base_ws_url: String,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    book_stream: BookStream,
    depth_levels: u16,
    depth_interval: String,
    book_ticker: bool,
    usdm_fast_depth: bool,
    spot_sbe: bool,
    sbe_api_key: Option<String>,
    markets: HashMap<String, MarketRuntime>,
    /// The book each diff-depth market follows, by symbol; empty on the
    /// partial stream.
    diff_books: HashMap<String, DiffBook>,
    /// Fetches REST snapshots for diff-depth books.
    fetcher: SnapshotFetcher,
    /// Where fetched snapshots arrive; taken by the run loop.
    snapshot_results: Option<UnboundedReceiver<SnapshotResult>>,
    min_event_timestamp_ns: i64,
    subscription_request_id: u64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Stream field names already reported by [`CategoryApp::warn_unknown_fields`].
    reported_unknown_fields: HashSet<String>,
    /// Message counters used to sample `warn_unknown_fields` on high-rate
    /// `@bookTicker` and `@depth@0ms` streams (checked on frame 1 and every
    /// 10,000th frame to avoid a second JSON pass on every tick).
    book_ticker_frames: u64,
    fast_depth_frames: u64,
}

/// What a recorder keeps across connections: depth snapshots and config changes.
type Kept = (UnboundedReceiver<SnapshotResult>, ConfigRefresh<Config>);

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("binance-market-data-writer");
        let publisher_session_id = new_publisher_session_id("binance");
        let mut apps = Vec::new();
        let http = depth_snapshot::http_client()?;
        for category in [BinanceCategory::Spot, BinanceCategory::Usdm] {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.symbol.clone(),
                        MarketRuntime {
                            live: LiveBatcher::new(
                                publisher.clone(),
                                LiveEnvelopeHeader::for_market(
                                    binance::VENUE,
                                    &market.instrument_symbol,
                                    Some(market.category.as_str()),
                                    &publisher_session_id,
                                ),
                            ),
                            book_state: BinanceBookState::default(),
                            writer: new_background(
                                schema,
                                config.avro_codec.codec(),
                                config.data_dir.clone(),
                                market,
                                recording_start_ns,
                                config.segment_duration,
                            )?,
                        },
                    ))
                })
                .collect::<Result<HashMap<_, _>>>()?;
            if markets.is_empty() {
                continue;
            }
            let diff_books = markets
                .keys()
                .filter_map(|symbol| {
                    DiffBook::for_stream(config.book_stream, category)
                        .map(|book| (symbol.clone(), book))
                })
                .collect();
            let ws_url = config.ws_url_for(category, markets.keys())?;
            let spot_sbe = config.uses_sbe(category);
            let usdm_fast_depth = category == BinanceCategory::Usdm
                && config.usdm_fast_depth
                && config.depth_interval != "0ms";
            let (snapshot_sender, snapshot_results) = unbounded_channel();
            apps.push(Self {
                category,
                ws_url,
                base_ws_url: config.base_ws_url(category).to_string(),
                run_seconds: config.run_seconds,
                schema,
                book_stream: config.book_stream,
                depth_levels: config.depth_levels,
                depth_interval: config.depth_interval.clone(),
                book_ticker: config.book_ticker,
                usdm_fast_depth,
                spot_sbe,
                sbe_api_key: spot_sbe.then(|| config.sbe_api_key.clone()).flatten(),
                markets,
                diff_books,
                fetcher: SnapshotFetcher::new(
                    http.clone(),
                    config.rest_url(category).to_string(),
                    VENUE,
                    category == BinanceCategory::Usdm,
                    config.snapshot_limit,
                    snapshot_sender,
                ),
                snapshot_results: Some(snapshot_results),
                min_event_timestamp_ns,
                subscription_request_id: 0,
                reported_unknown_fields: HashSet::new(),
                book_ticker_frames: 0,
                fast_depth_frames: 0,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
            });
        }
        if apps.is_empty() {
            bail!("the recorded instruments list no Binance market");
        }
        Ok(apps)
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let snapshot_results = self
            .snapshot_results
            .take()
            .context("Binance snapshot results already taken")?;
        // Editing the recorded instruments file adds its new markets.
        let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        let steps = (Self::connect, Self::record, Self::forget_books);
        record_connections(
            crate::events::ConnectionLog::for_category("binance", self.category.as_str()),
            self.run_seconds,
            self,
            (snapshot_results, refresh),
            steps,
        )
        .await
    }

    /// Connect to every recorded market's streams, hot-added ones included.
    async fn connect(&mut self) -> Result<Connection> {
        let mut request = self
            .ws_url
            .as_str()
            .into_client_request()
            .with_context(|| format!("invalid Binance websocket URL {}", self.ws_url))?;
        if let Some(api_key) = &self.sbe_api_key {
            request.headers_mut().insert(
                "X-MBX-APIKEY",
                HeaderValue::from_str(api_key)
                    .context("invalid characters in Binance SBE API key header")?,
            );
        }
        connect_websocket(request)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))
    }

    /// Record from a connection until it is lost or the recorder stops.
    async fn record(
        &mut self,
        (mut ws, receive_clock): Connection,
        (snapshot_results, config_refresh): &mut Kept,
        (shutdown, stop_at, health): Session<'_>,
    ) -> Result<()> {
        let mut last_message = Instant::now();
        let mut last_data = last_message;
        let mut heartbeat =
            tokio::time::interval_at(Instant::now() + HEARTBEAT_PERIOD, HEARTBEAT_PERIOD);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut rotate_tick = tokio::time::interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut book_tick = tokio::time::interval(diff_book::TICK);
        book_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail_lost!(
                            "Binance {} websocket silent for {:?}",
                            self.category.as_str(),
                            last_message.elapsed()
                        );
                    }
                    if last_data.elapsed() > DATA_SILENCE_LIMIT {
                        bail_lost!(
                            "Binance {} websocket sent no data for {:?}",
                            self.category.as_str(),
                            last_data.elapsed()
                        );
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = book_tick.tick() => {
                    self.retry_due_snapshots(Instant::now());
                    if periodic_images_enabled() {
                        self.write_due_images(now_timestamp_ns()?)?;
                    }
                }
                Some(result) = snapshot_results.recv() => {
                    self.handle_depth_snapshot(result)?;
                }
                refresh = recv_refresh(config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, new_config).await?;
                    } else {
                        *config_refresh = None;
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
                _ = heartbeat.tick() => {
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .with_context(|| format!("failed to send Binance {} ping", self.category.as_str()))?;
                }
                message = ws.next() => {
                    // Take every frame that is ready before publishing, so the
                    // frames of one socket read go out as one envelope per market.
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail_lost!("Binance websocket closed for {}", self.category.as_str());
                        };
                        last_message = Instant::now();
                        match message.context("Binance websocket error")? {
                            Message::Text(text) => {
                                last_data = last_message;
                                if self.spot_sbe {
                                    self.handle_sbe_text(&text)?;
                                } else {
                                    health.note(self.handle_text(&text, received_timestamp_ns)?);
                                }
                            }
                            Message::Binary(bytes) => {
                                last_data = last_message;
                                if self.spot_sbe {
                                    health.note(self.handle_sbe(&bytes, received_timestamp_ns)?);
                                } else {
                                    let text = std::str::from_utf8(&bytes)
                                        .context("Binance websocket binary message is not UTF-8")?;
                                    health.note(self.handle_text(text, received_timestamp_ns)?);
                                }
                            }
                            Message::Ping(payload) => {
                                ws.send(Message::Pong(payload)).await.context("failed to send Binance pong")?;
                            }
                            Message::Close(frame) => bail_lost!(
                                "Binance {} websocket closed by the venue: {frame:?}",
                                self.category.as_str()
                            ),
                            Message::Pong(_) | Message::Frame(_) => {}
                        }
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

        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let new_fast_depth = self.category == BinanceCategory::Usdm
            && new_config.usdm_fast_depth
            && new_config.depth_interval != "0ms";
        if new_config.base_ws_url(self.category) != self.base_ws_url
            || new_config.book_stream != self.book_stream
            || new_config.depth_levels != self.depth_levels
            || new_config.depth_interval != self.depth_interval
            || new_config.book_ticker != self.book_ticker
            || new_fast_depth != self.usdm_fast_depth
            || new_config.uses_sbe(self.category) != self.spot_sbe
        {
            crate::events::restart_required(
                "binance",
                crate::events::RestartSetting::Connection,
                "websocket or depth settings",
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| {
                market.category == self.category && !self.markets.contains_key(&market.symbol)
            })
            .cloned()
            .collect::<Vec<_>>();
        for market in &new_markets {
            self.add_market(&new_config, market.clone())?;
        }
        // A reconnect subscribes them too, even if subscribing here fails.
        self.ws_url = new_config.ws_url_for(self.category, self.markets.keys())?;
        for market in new_markets {
            self.subscribe_market(ws, &market).await?;
            crate::events::market_added("binance", Some(self.category.as_str()), &market.symbol);
        }
        Ok(())
    }

    async fn subscribe_market<S>(&mut self, ws: &mut S, market: &MarketConfig) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.subscription_request_id += 1;
        ws.send(Message::Text(
            json!({
                "method": "SUBSCRIBE",
                "params": self.market_streams(&market.symbol),
                "id": self.subscription_request_id,
            })
            .to_string()
            .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe Binance {}", market.symbol))?;
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.symbol.clone(),
            MarketRuntime {
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        binance::VENUE,
                        &market.instrument_symbol,
                        Some(market.category.as_str()),
                        &self.publisher_session_id,
                    ),
                ),
                book_state: BinanceBookState::default(),
                writer: new_background(
                    self.schema,
                    config.avro_codec.codec(),
                    config.data_dir.clone(),
                    &market,
                    recording_start_ns,
                    config.segment_duration,
                )?,
            },
        );
        if let Some(book) = DiffBook::for_stream(self.book_stream, self.category) {
            self.diff_books.insert(market.symbol.clone(), book);
        }
        Ok(())
    }

    fn market_streams(&self, symbol: &str) -> Vec<String> {
        market_streams(
            self.book_stream,
            self.depth_levels,
            &self.depth_interval,
            self.book_ticker,
            self.usdm_fast_depth,
            self.spot_sbe,
            symbol,
        )
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        recorder_output::close_expired(self.markets.values_mut().map(|m| &mut m.writer), now_ns)
    }

    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_all(&mut self.markets, |m| (&mut m.live, &mut m.writer))
    }

    fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets.values_mut().map(|m| &mut m.writer))
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        const HIGH_RATE_AUDIT_EVERY: u64 = 10_000;
        let envelope = match serde_json::from_str::<WsCombinedEnvelope>(text) {
            Err(_) if serde_json::from_str::<WsAck>(text).is_ok() => return Ok(Handled::Control),
            envelope => {
                envelope.with_context(|| format!("bad Binance websocket message {text}"))?
            }
        };
        let stream = envelope.stream.to_ascii_lowercase();
        if stream.ends_with("@bookticker") {
            let result = self.handle_book_ticker(envelope.data.get(), received_timestamp_ns);
            self.book_ticker_frames += 1;
            if self.book_ticker_frames == 1
                || self
                    .book_ticker_frames
                    .is_multiple_of(HIGH_RATE_AUDIT_EVERY)
            {
                self.warn_unknown_fields("bookTicker", envelope.data, BOOK_TICKER_FIELDS);
            }
            result.map(|()| Handled::MarketData)
        } else if stream.contains("@depth") {
            let is_fast = self.usdm_fast_depth && stream.ends_with("@depth@0ms");
            let result = self.handle_depth(stream, envelope.data.get(), received_timestamp_ns);
            if is_fast {
                self.fast_depth_frames += 1;
                if self.fast_depth_frames == 1
                    || self.fast_depth_frames.is_multiple_of(HIGH_RATE_AUDIT_EVERY)
                {
                    self.warn_unknown_fields("depth", envelope.data, DEPTH_FIELDS);
                }
            } else {
                self.warn_unknown_fields("depth", envelope.data, DEPTH_FIELDS);
            }
            result.map(|()| Handled::MarketData)
        } else if stream.contains("@trade") {
            let result = self.handle_trade(envelope.data.get(), received_timestamp_ns);
            self.warn_unknown_fields("trade", envelope.data, TRADE_FIELDS);
            result.map(|()| Handled::MarketData)
        } else {
            Ok(Handled::Control)
        }
    }

    /// Handle JSON text control frames on a Spot SBE session (`serverShutdown`,
    /// subscribe/unsubscribe acks, and error responses).
    fn handle_sbe_text(&self, text: &str) -> Result<()> {
        check_sbe_control_text(text)
    }

    /// Decode and dispatch one Binance Spot SBE binary WebSocket frame.
    fn handle_sbe(&mut self, bytes: &[u8], received_timestamp_ns: i64) -> Result<Handled> {
        let event = sbe::decode_frame(bytes)?;
        let handled = match &event {
            SbeStreamEvent::Trades { trades, .. } => Handled::batch_of(trades),
            SbeStreamEvent::BestBidAsk { .. }
            | SbeStreamEvent::DepthSnapshot { .. }
            | SbeStreamEvent::DepthDiff { .. } => Handled::MarketData,
        };
        self.dispatch_sbe(event, received_timestamp_ns)?;
        Ok(handled)
    }

    fn dispatch_sbe(&mut self, event: SbeStreamEvent, received_timestamp_ns: i64) -> Result<()> {
        match event {
            SbeStreamEvent::BestBidAsk {
                symbol,
                event_time_ns,
                book_update_id,
                bid_price,
                bid_qty,
                ask_price,
                ask_qty,
            } => self.handle_bbo_values(
                normalize_symbol(&symbol),
                Some(book_update_id),
                Some(event_time_ns),
                event_time_ns,
                received_timestamp_ns,
                None,
                bid_price,
                bid_qty,
                ask_price,
                ask_qty,
            ),
            SbeStreamEvent::DepthDiff {
                symbol,
                event_time_ns,
                first_book_update_id,
                last_book_update_id,
                bids,
                asks,
            } => {
                let symbol = normalize_symbol(&symbol);
                let changes = level_changes(bids, asks);
                let event = BinanceEvent {
                    timestamp_ns: event_time_ns,
                    event_timestamp_ns: Some(event_time_ns),
                    received_timestamp_ns,
                    category: self.category,
                    symbol: symbol.clone(),
                    source_sequence: Some(last_book_update_id),
                    first_update_id: Some(first_book_update_id),
                    previous_final_update_id: None,
                    st: None,
                    fast_depth: false,
                    payload: BinancePayload::L2Update { changes },
                };
                self.handle_canonical_depth_diff_event(
                    symbol,
                    first_book_update_id,
                    last_book_update_id,
                    None,
                    event,
                )
            }
            SbeStreamEvent::DepthSnapshot {
                symbol,
                event_time_ns,
                book_update_id,
                bids,
                asks,
            } => {
                let symbol = normalize_symbol(&symbol);
                let Some(market) = self.markets.get_mut(&symbol) else {
                    return Ok(());
                };
                market.append_event(BinanceEvent {
                    timestamp_ns: event_time_ns,
                    event_timestamp_ns: Some(event_time_ns),
                    received_timestamp_ns,
                    category: self.category,
                    symbol,
                    source_sequence: Some(book_update_id),
                    first_update_id: None,
                    previous_final_update_id: None,
                    st: None,
                    fast_depth: false,
                    payload: BinancePayload::Snapshot { bids, asks },
                })
            }
            SbeStreamEvent::Trades {
                symbol,
                event_time_ns,
                transact_time_ns,
                trades,
            } => {
                if transact_time_ns < self.min_event_timestamp_ns {
                    return Ok(());
                }
                let symbol = normalize_symbol(&symbol);
                let Some(market) = self.markets.get_mut(&symbol) else {
                    return Ok(());
                };
                for trade in trades {
                    market.append_event(BinanceEvent {
                        timestamp_ns: transact_time_ns,
                        event_timestamp_ns: Some(event_time_ns),
                        received_timestamp_ns,
                        category: self.category,
                        symbol: symbol.clone(),
                        source_sequence: Some(trade.id),
                        first_update_id: None,
                        previous_final_update_id: None,
                        st: None,
                        fast_depth: false,
                        payload: BinancePayload::Trade {
                            side: side_from_buyer_is_maker(trade.is_buyer_maker),
                            price: trade.price,
                            size: trade.qty,
                            trade_id: trade.id.to_string(),
                            extra: BinanceTradeExtra {
                                buyer_is_maker: trade.is_buyer_maker,
                                trade_type: None,
                                ignore: Some(true),
                            },
                        },
                    })?;
                }
                Ok(())
            }
        }
    }

    /// Report a field Binance has started sending that the recorder does not
    /// know, once per stream and name. Every field it does know is archived
    /// (`schemas/binance_market_event.avsc`) or listed as dropped in
    /// `docs/venues/market-data/binance.md`, so a new one is worth a look.
    fn warn_unknown_fields(&mut self, stream: &str, data: &RawValue, known: &[&str]) {
        for name in unknown_fields(data, known) {
            if self
                .reported_unknown_fields
                .insert(format!("{}/{stream}/{name}", self.category.as_str()))
            {
                eprintln!(
                    "Binance {} {stream} stream sent unknown field {name}",
                    self.category.as_str()
                );
            }
        }
    }

    fn handle_book_ticker(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let tick: WsBookTicker<'_> =
            serde_json::from_str(data).context("failed to decode Binance bookTicker message")?;
        let symbol = normalize_symbol(&tick.symbol);
        let event_timestamp_ns = tick
            .event_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?;
        let timestamp_ns = tick
            .transaction_time_ms
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?
            .or(event_timestamp_ns)
            .unwrap_or(received_timestamp_ns);
        let bid_price = parse_decimal_f64(VENUE, &tick.bid_price, "bookTicker bid price")?;
        let bid_size = parse_decimal_f64(VENUE, &tick.bid_qty, "bookTicker bid qty")?;
        let ask_price = parse_decimal_f64(VENUE, &tick.ask_price, "bookTicker ask price")?;
        let ask_size = parse_decimal_f64(VENUE, &tick.ask_qty, "bookTicker ask qty")?;
        self.handle_bbo_values(
            symbol,
            Some(tick.update_id),
            event_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            tick.st,
            bid_price,
            bid_size,
            ask_price,
            ask_size,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_bbo_values(
        &mut self,
        symbol: String,
        source_sequence: Option<i64>,
        event_timestamp_ns: Option<i64>,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        st: Option<i32>,
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    ) -> Result<()> {
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        if !is_valid_bbo(bid_price, bid_size, ask_price, ask_size) {
            return Ok(());
        }
        market.append_event(BinanceEvent {
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence,
            first_update_id: None,
            previous_final_update_id: None,
            st,
            fast_depth: false,
            payload: BinancePayload::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            },
        })
    }

    fn handle_depth(
        &mut self,
        stream: String,
        data: &str,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let symbol = stream_symbol(&stream)?;
        let data: WsDepth =
            serde_json::from_str(data).context("failed to decode Binance depth message")?;
        if self.book_stream == BookStream::Diff {
            if self.usdm_fast_depth && stream.ends_with("@depth@0ms") {
                return self.handle_fast_depth_diff(symbol, data, received_timestamp_ns);
            }
            return self.handle_depth_diff(symbol, data, received_timestamp_ns);
        }
        let timestamp_ns = data
            .transaction_time_ms
            .or(data.event_time_ms)
            .map(|value| timestamp_ms_to_ns(VENUE, value))
            .transpose()?
            .unwrap_or(received_timestamp_ns);
        // Unlike trades, partial-depth book snapshots are not dropped as older
        // than the lookback: a quiet market's initial snapshot may carry an
        // older venue timestamp, and dropping it leaves the book unseeded.
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        market.append_event(BinanceEvent {
            timestamp_ns,
            event_timestamp_ns: data
                .event_time_ms
                .map(|value| timestamp_ms_to_ns(VENUE, value))
                .transpose()?,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence: data
                .last_update_id
                .or(data.final_update_id)
                .or(data.update_id),
            first_update_id: data.update_id,
            previous_final_update_id: data.previous_final_update_id,
            st: data.st,
            fast_depth: false,
            payload: BinancePayload::Snapshot {
                bids: levels_from_ws(data.bids, "depth bid")?,
                asks: levels_from_ws(data.asks, "depth ask")?,
            },
        })
    }

    fn handle_trade(&mut self, data: &str, received_timestamp_ns: i64) -> Result<()> {
        let trade: WsTrade =
            serde_json::from_str(data).context("failed to decode Binance trade message")?;
        let symbol = normalize_symbol(&trade.symbol);
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.trade_time_ms)?;
        if timestamp_ns < self.min_event_timestamp_ns {
            return Ok(());
        }
        // Every trade is archived and numbered, including the ones that did
        // not print on the book: the filter lives where replay can apply it
        // too, so a recording outlives a change to it.
        market.append_event(BinanceEvent {
            timestamp_ns,
            event_timestamp_ns: trade
                .event_time_ms
                .map(|value| timestamp_ms_to_ns(VENUE, value))
                .transpose()?,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence: Some(trade.trade_id),
            first_update_id: None,
            previous_final_update_id: None,
            st: trade.st,
            fast_depth: false,
            payload: BinancePayload::Trade {
                side: side_from_buyer_is_maker(trade.buyer_is_maker),
                price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                size: parse_decimal_f64(VENUE, &trade.quantity, "trade quantity")?,
                trade_id: trade.trade_id.to_string(),
                extra: BinanceTradeExtra {
                    buyer_is_maker: trade.buyer_is_maker,
                    trade_type: trade.trade_type,
                    ignore: trade.ignore,
                },
            },
        })
    }
}

struct MarketRuntime {
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    /// Shared book normalizer for BBO overlay, fast-depth arbitration, and
    /// canonical minute-image snapshots.
    book_state: BinanceBookState,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    fn append_event(&mut self, event: BinanceEvent) -> Result<()> {
        let sequence_number = self.publish(&event);
        self.archive(event, sequence_number)
    }

    /// Publish and archive an arbitrated USD-M `@depth@0ms` fast-path diff.
    fn append_fast_l2_event(&mut self, update_id: i64, event: BinanceEvent) -> Result<()> {
        let updates = match &event.payload {
            BinancePayload::L2Update { changes } => self.book_state.apply_fast_l2_update_live(
                update_id,
                event.previous_final_update_id,
                changes,
            ),
            _ => Vec::new(),
        };
        let sequence_number = self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
        );
        self.archive(event, sequence_number)
    }

    /// Publish a synthetic minute book image stamped with the receive time of
    /// the last venue book message applied to it, while archiving it at `event`'s
    /// wall-clock `received_timestamp_ns` so segment rotation and replay ordering
    /// stay monotonic. Uses [`BinanceBookState::minute_image_live`] so active
    /// `@depth@0ms` / `@bookTicker` overlays are preserved and `raw_book` is not
    /// redundantly rebuilt.
    fn append_minute_image(&mut self, event: BinanceEvent, live_received_ns: i64) -> Result<()> {
        let updates = self.book_state.minute_image_live(
            monte_core::Timestamp::try_from(live_received_ns).unwrap_or(0),
            self.live.instrument_id().clone(),
        );
        let sequence_number = self.live.add(
            live_received_ns,
            live_received_ns,
            event.source_sequence,
            updates,
        );
        self.archive(event, sequence_number)
    }

    /// Normalize `event` through [`BinanceBookState`] and add it to the live
    /// envelope of its socket read. Returns the envelope's sequence number,
    /// which [`Self::archive`] takes.
    fn publish(&mut self, event: &BinanceEvent) -> i64 {
        let updates = match &event.payload {
            BinancePayload::Snapshot { bids, asks } => {
                self.book_state
                    .apply_snapshot_live(event.source_sequence, bids, asks)
            }
            BinancePayload::L2Update { changes } => self
                .book_state
                .apply_l2_update_live(event.source_sequence, changes),
            BinancePayload::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            } => self.book_state.apply_bbo_live(
                event.source_sequence,
                *bid_price,
                *bid_size,
                *ask_price,
                *ask_size,
            ),
            BinancePayload::Trade {
                side,
                price,
                size,
                extra,
                ..
            } => {
                if crate::level_events::is_print(*price, *size)
                    && (extra.is_book_trade() || extra.is_rpi_trade())
                {
                    let ts =
                        monte_core::Timestamp::try_from(event.received_timestamp_ns).unwrap_or(0);
                    let venue_ts =
                        crate::replay::venue_time(event.timestamp_ns, event.received_timestamp_ns);
                    let mut updates = vec![monte_engine::MarketDataUpdate::public_trade_update(
                        self.live.instrument_id().clone(),
                        crate::replay::binance::public_trade(
                            monte_feed::TradeUpdate::new(ts, *side, *price, *size),
                            Some(extra.buyer_is_maker),
                            extra.is_rpi_trade(),
                        ),
                    )];
                    crate::replay::mark_venue_time(&mut updates, venue_ts);
                    updates
                        .into_iter()
                        .map(|u| LiveMarketDataUpdate::Update(Box::new(u)))
                        .collect()
                } else {
                    Vec::new()
                }
            }
        };
        self.live.add(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
        )
    }

    /// Queue `event`'s archive row. The writer thread builds it: a large
    /// diff's row costs more than publishing it, and this thread reads the
    /// next message once it returns.
    fn archive(&mut self, event: BinanceEvent, sequence_number: i64) -> Result<()> {
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
        // Held until the envelope is published (`flush_live`): queueing
        // it wakes the writer thread, which the live stream must not wait on.
        self.writer
            .hold_with(timestamp_ns, move || event.to_avro(sequence_number));
        Ok(())
    }
}

/// Inspect a JSON text control frame on a Spot SBE session: bail on either
/// top-level or nested `serverShutdown` so the recorder reconnects at once, and
/// warn on `SUBSCRIBE` error frames.
fn check_sbe_control_text(text: &str) -> Result<()> {
    #[derive(Deserialize)]
    struct SbeControlFrame<'a> {
        #[serde(rename = "e", default, borrow)]
        kind: Option<WsStr<'a>>,
        #[serde(default, borrow)]
        event: Option<SbeControlEvent<'a>>,
        #[serde(default, borrow)]
        error: Option<&'a RawValue>,
        #[serde(default)]
        code: Option<i64>,
    }
    #[derive(Deserialize)]
    struct SbeControlEvent<'a> {
        #[serde(rename = "e", default, borrow)]
        kind: Option<WsStr<'a>>,
    }
    if let Ok(frame) = serde_json::from_str::<SbeControlFrame>(text) {
        let is_shutdown = frame.kind.as_deref() == Some("serverShutdown")
            || frame.event.and_then(|e| e.kind).as_deref() == Some("serverShutdown");
        if is_shutdown {
            bail_lost!("Binance spot SBE serverShutdown received; reconnecting");
        }
        if frame.error.is_some() || frame.code.is_some() {
            eprintln!("Binance spot SBE control error frame: {text}");
        }
    }
    Ok(())
}

#[derive(Clone)]
struct BinanceEvent {
    timestamp_ns: i64,
    event_timestamp_ns: Option<i64>,
    received_timestamp_ns: i64,
    category: BinanceCategory,
    symbol: String,
    source_sequence: Option<i64>,
    first_update_id: Option<i64>,
    previous_final_update_id: Option<i64>,
    st: Option<i32>,
    fast_depth: bool,
    payload: BinancePayload,
}

impl BinanceEvent {
    fn to_avro(self, sequence_number: i64) -> Value {
        let event_type = self.payload.event_type();
        let payload = self.payload.to_avro();
        Value::Record(vec![
            ("eventType".to_string(), event_type),
            ("sequenceNumber".to_string(), Value::Long(sequence_number)),
            (
                "sourceSequence".to_string(),
                optional_long_value(self.source_sequence),
            ),
            (
                "eventTimestampNs".to_string(),
                optional_long_value(self.event_timestamp_ns),
            ),
            ("timestampNs".to_string(), Value::Long(self.timestamp_ns)),
            (
                "receivedTimestampNs".to_string(),
                Value::Long(self.received_timestamp_ns),
            ),
            (
                "category".to_string(),
                Value::String(self.category.as_str().to_string()),
            ),
            ("symbol".to_string(), Value::String(self.symbol)),
            (
                "firstUpdateId".to_string(),
                optional_long_value(self.first_update_id),
            ),
            (
                "previousFinalUpdateId".to_string(),
                optional_long_value(self.previous_final_update_id),
            ),
            ("st".to_string(), optional_value(self.st.map(Value::Int))),
            (
                "fastDepth".to_string(),
                optional_value(self.fast_depth.then_some(Value::Boolean(true))),
            ),
            ("payload".to_string(), payload),
        ])
    }
}

#[derive(Clone)]
enum BinancePayload {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
        extra: BinanceTradeExtra,
    },
    Bbo {
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    },
}

impl BinancePayload {
    fn event_type(&self) -> Value {
        match self {
            Self::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            Self::L2Update { .. } => Value::Enum(2, "L2Update".to_string()),
            Self::Trade { .. } => Value::Enum(3, "Trade".to_string()),
            Self::Bbo { .. } => Value::Enum(4, "Bbo".to_string()),
        }
    }

    fn to_avro(self) -> Value {
        match self {
            Self::Snapshot { bids, asks } => {
                LevelPayload::<BinanceTradeExtra>::Snapshot { bids, asks }.to_avro()
            }
            Self::L2Update { changes } => {
                LevelPayload::<BinanceTradeExtra>::L2Update { changes }.to_avro()
            }
            Self::Trade {
                side,
                price,
                size,
                trade_id,
                extra,
            } => LevelPayload::Trade {
                side,
                price,
                size,
                trade_id,
                extra,
            }
            .to_avro(),
            Self::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            } => Value::Union(
                3,
                Box::new(Value::Record(vec![
                    ("bidPrice".to_string(), Value::Double(bid_price)),
                    ("bidSize".to_string(), Value::Double(bid_size)),
                    ("askPrice".to_string(), Value::Double(ask_price)),
                    ("askSize".to_string(), Value::Double(ask_size)),
                ])),
            ),
        }
    }
}

#[derive(Deserialize)]
struct WsBookTicker<'a> {
    #[serde(rename = "u")]
    update_id: i64,
    #[serde(rename = "s", borrow)]
    symbol: WsStr<'a>,
    #[serde(rename = "b", borrow)]
    bid_price: WsStr<'a>,
    #[serde(rename = "B", borrow)]
    bid_qty: WsStr<'a>,
    #[serde(rename = "a", borrow)]
    ask_price: WsStr<'a>,
    #[serde(rename = "A", borrow)]
    ask_qty: WsStr<'a>,
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
    #[serde(rename = "T", default)]
    transaction_time_ms: Option<i64>,
    #[serde(rename = "st", default)]
    st: Option<i32>,
}

#[derive(Clone)]
struct BinanceTradeExtra {
    buyer_is_maker: bool,
    /// USD-M `X`; `None` on spot, which sends no trade type.
    trade_type: Option<String>,
    /// Spot `M`; `None` on USD-M, which does not send it.
    ignore: Option<bool>,
}

impl BinanceTradeExtra {
    fn is_rpi_trade(&self) -> bool {
        self.trade_type.as_deref() == Some(RPI_TRADE_TYPE)
    }
}

impl TradeExtra for BinanceTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            (
                "buyerIsMaker".to_string(),
                Value::Boolean(self.buyer_is_maker),
            ),
            (
                "tradeType".to_string(),
                optional_value(self.trade_type.map(Value::String)),
            ),
            (
                "ignore".to_string(),
                optional_value(self.ignore.map(Value::Boolean)),
            ),
        ]
    }

    fn is_book_trade(&self) -> bool {
        is_book_trade_type(self.trade_type.as_deref())
    }
}

#[derive(Deserialize)]
struct WsCombinedEnvelope<'a> {
    stream: String,
    /// Decoded once the stream says what it holds.
    #[serde(borrow)]
    data: &'a RawValue,
}

/// The reply to a hot-added market's SUBSCRIBE, `{"result":null,"id":1}`.
#[derive(Deserialize)]
struct WsAck {
    #[serde(rename = "result")]
    _result: (),
}

#[derive(Deserialize)]
struct WsDepth<'a> {
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
    #[serde(rename = "T", default)]
    transaction_time_ms: Option<i64>,
    #[serde(rename = "lastUpdateId", default)]
    last_update_id: Option<i64>,
    #[serde(rename = "u", default)]
    final_update_id: Option<i64>,
    #[serde(rename = "U", default)]
    update_id: Option<i64>,
    #[serde(rename = "bids", alias = "b", default, borrow)]
    bids: Vec<[WsStr<'a>; 2]>,
    #[serde(rename = "asks", alias = "a", default, borrow)]
    asks: Vec<[WsStr<'a>; 2]>,
    #[serde(rename = "pu", default)]
    previous_final_update_id: Option<i64>,
    #[serde(rename = "st", default)]
    st: Option<i32>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
    #[serde(rename = "t")]
    trade_id: i64,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "T")]
    trade_time_ms: i64,
    #[serde(rename = "m")]
    buyer_is_maker: bool,
    /// USD-M only: `MARKET` for an order-book trade. `NA` trades carry a zero
    /// price and size; insurance fund and ADL trades are not order-book trades
    /// either. See `docs/venues/market-data/binance.md`.
    #[serde(rename = "X", default)]
    trade_type: Option<String>,
    /// Spot only: Binance documents it as "Ignore".
    #[serde(rename = "M", default)]
    ignore: Option<bool>,
    #[serde(rename = "st", default)]
    st: Option<i32>,
}

/// One background rotating writer for a Binance market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "binance-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.category.as_str()).join("events"),
            market_dir: market.symbol.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "binance".to_string()),
                ("category".to_string(), market.category.as_str().to_string()),
                ("symbol".to_string(), market.symbol.clone()),
                (
                    "instrument".to_string(),
                    format!("{}.{}", binance::VENUE, market.instrument_symbol),
                ),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Binance",
        },
    )
}

/// Levels sent as `[price, size]` strings, owned or borrowed.
fn levels_from_ws<S: Deref<Target = str>>(values: Vec<[S; 2]>, field: &str) -> Result<Vec<Level>> {
    levels_from_string_pairs(VENUE, values, field)
}

fn side_from_buyer_is_maker(buyer_is_maker: bool) -> Side {
    if buyer_is_maker {
        Side::Sell
    } else {
        Side::Buy
    }
}

/// The names in `data` that are not in `known`, read from its keys without
/// building it; none if it is not an object.
fn unknown_fields(data: &RawValue, known: &[&str]) -> Vec<String> {
    struct UnknownKeys<'k>(&'k [&'k str]);

    impl<'de> de::Visitor<'de> for UnknownKeys<'_> {
        type Value = Vec<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a JSON value")
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut unknown = Vec::new();
            while let Some(name) = map.next_key::<WsStr<'de>>()? {
                map.next_value::<de::IgnoredAny>()?;
                if !self.0.contains(&&*name) && !unknown.iter().any(|seen| *seen == *name) {
                    unknown.push(name.0.into_owned());
                }
            }
            unknown.sort();
            Ok(unknown)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(Vec::new())
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
    }

    let mut deserializer = serde_json::Deserializer::from_str(data.get());
    de::Deserializer::deserialize_any(&mut deserializer, UnknownKeys(known)).unwrap_or_default()
}

fn stream_symbol(stream: &str) -> Result<String> {
    let symbol = stream
        .split_once('@')
        .map(|(symbol, _)| symbol)
        .ok_or_else(|| anyhow!("Binance stream missing symbol: {stream}"))?;
    Ok(normalize_symbol(symbol))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level_events::LevelChange;
    use std::fs;

    fn sample_events() -> Vec<BinanceEvent> {
        vec![
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                first_update_id: Some(40),
                previous_final_update_id: Some(39),
                st: Some(1),
                fast_depth: false,
                payload: BinancePayload::Snapshot {
                    bids: crate::test_env::sample_levels(),
                    asks: crate::test_env::sample_levels(),
                },
            },
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                first_update_id: None,
                previous_final_update_id: None,
                st: Some(1),
                fast_depth: false,
                payload: BinancePayload::Trade {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t1".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: true,
                        trade_type: Some("MARKET".to_string()),
                        ignore: None,
                    },
                },
            },
            // A trade Binance did not print a price or size for.
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(43),
                first_update_id: None,
                previous_final_update_id: None,
                st: Some(1),
                fast_depth: false,
                payload: BinancePayload::Trade {
                    side: Side::Buy,
                    price: 0.0,
                    size: 0.0,
                    trade_id: "t2".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: false,
                        trade_type: Some("NA".to_string()),
                        ignore: None,
                    },
                },
            },
            // A trade with a price and a size that still did not print on the
            // book, so only its trade type can tell.
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(44),
                first_update_id: None,
                previous_final_update_id: None,
                st: Some(1),
                fast_depth: false,
                payload: BinancePayload::Trade {
                    side: Side::Buy,
                    price: 99.0,
                    size: 2.0,
                    trade_id: "t3".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: false,
                        trade_type: Some("INSURANCE_FUND".to_string()),
                        ignore: None,
                    },
                },
            },
            // An RPI trade: real, but the depth streams never showed the order.
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(45),
                first_update_id: None,
                previous_final_update_id: None,
                st: Some(1),
                fast_depth: false,
                payload: BinancePayload::Trade {
                    side: Side::Sell,
                    price: 100.2,
                    size: 3.0,
                    trade_id: "t5".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: true,
                        trade_type: Some("RPI".to_string()),
                        ignore: None,
                    },
                },
            },
            // Spot: no trade type, no `st`, and `M` in place of `X`.
            BinanceEvent {
                timestamp_ns: 1_000,
                event_timestamp_ns: Some(1_500),
                received_timestamp_ns: 2_000,
                category: BinanceCategory::Spot,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                first_update_id: None,
                previous_final_update_id: None,
                st: None,
                fast_depth: false,
                payload: BinancePayload::Trade {
                    side: Side::Buy,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t4".to_string(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: false,
                        trade_type: None,
                        ignore: Some(true),
                    },
                },
            },
        ]
    }

    fn ws_trade(json: &str) -> WsTrade {
        serde_json::from_str(json).unwrap()
    }

    fn trade_extra(trade: WsTrade) -> BinanceTradeExtra {
        BinanceTradeExtra {
            buyer_is_maker: trade.buyer_is_maker,
            trade_type: trade.trade_type,
            ignore: trade.ignore,
        }
    }

    #[test]
    fn only_market_trades_print_on_the_book() {
        let usdm = |kind: &str| {
            trade_extra(ws_trade(&format!(
                r#"{{"e":"trade","E":1,"T":1,"s":"ETHUSDT","t":7,"p":"0","q":"0","X":"{kind}","m":false,"st":1}}"#
            )))
        };
        assert!(usdm("MARKET").is_book_trade());
        assert!(!usdm("NA").is_book_trade());
        assert!(!usdm("INSURANCE_FUND").is_book_trade());
        assert!(!usdm("ADL").is_book_trade());
        assert!(!usdm("RPI").is_book_trade());
        assert!(usdm("RPI").is_rpi_trade() && !usdm("MARKET").is_rpi_trade());
        // Spot trades carry no trade type, so they all print.
        let spot = trade_extra(ws_trade(
            r#"{"e":"trade","E":1,"s":"BTCUSDT","t":7,"p":"1","q":"1","T":1,"m":false,"M":true}"#,
        ));
        assert!(spot.is_book_trade());
        assert_eq!(spot.ignore, Some(true));
    }

    /// Read from the raw keys, unknown names come out as the `Value` map
    /// listed them: sorted, once each, and none for a non-object.
    #[test]
    fn unknown_fields_match_the_value_map() {
        for json in [
            r#"{"zz":1,"e":"trade","aa":{"x":[1]},"p":"1"}"#,
            r#"{"zz":1,"zz":2}"#,
            r#"{"\u007a":1}"#,
            r#"[1,2]"#,
            r#""text""#,
            r#"null"#,
            r#"{}"#,
        ] {
            let value: JsonValue = serde_json::from_str(json).unwrap();
            let expected: Vec<String> = value
                .as_object()
                .into_iter()
                .flat_map(|fields| fields.keys())
                .filter(|name| !TRADE_FIELDS.contains(&name.as_str()))
                .cloned()
                .collect();
            let raw: &RawValue = serde_json::from_str(json).unwrap();
            assert_eq!(unknown_fields(raw, TRADE_FIELDS), expected, "{json}");
        }
    }

    #[test]
    fn the_known_field_lists_cover_every_field_the_streams_send() {
        fn message(json: &str) -> &RawValue {
            serde_json::from_str(json).unwrap()
        }
        for json in [
            r#"{"e":"trade","E":1,"T":1,"s":"ETHUSDT","t":7,"p":"1","q":"1","X":"MARKET","m":false,"st":1}"#,
            r#"{"e":"trade","E":1,"s":"BTCUSDT","t":7,"p":"1","q":"1","T":1,"m":false,"M":true}"#,
        ] {
            assert!(
                unknown_fields(message(json), TRADE_FIELDS).is_empty(),
                "{json}"
            );
        }
        for json in [
            r#"{"e":"depthUpdate","E":1,"T":1,"s":"ETHUSDT","ps":"ETHUSDT","U":10,"u":12,"pu":9,"b":[],"a":[],"st":1}"#,
            r#"{"lastUpdateId":10,"bids":[],"asks":[]}"#,
        ] {
            assert!(
                unknown_fields(message(json), DEPTH_FIELDS).is_empty(),
                "{json}"
            );
        }
        for json in [
            r#"{"u":123,"s":"BTCUSDT","b":"100.0","B":"1.0","a":"101.0","A":"2.0"}"#,
            r#"{"e":"bookTicker","u":123,"E":1,"T":1,"s":"BTCUSDT","ps":"BTCUSDT","b":"100.0","B":"1.0","a":"101.0","A":"2.0","st":1}"#,
        ] {
            assert!(
                unknown_fields(message(json), BOOK_TICKER_FIELDS).is_empty(),
                "{json}"
            );
        }
        assert_eq!(
            unknown_fields(message(r#"{"e":"trade","zz":1}"#), TRADE_FIELDS),
            vec!["zz"]
        );
    }

    #[test]
    fn sbe_control_text_detects_both_shutdown_shapes_and_allows_acks() {
        assert!(check_sbe_control_text(r#"{"result":null,"id":1}"#).is_ok());
        assert!(check_sbe_control_text(r#"{"error":{"code":-1,"msg":"bad"},"id":1}"#).is_ok());
        assert!(
            check_sbe_control_text(r#"{"e":"serverShutdown","E":1700000000000}"#)
                .unwrap_err()
                .to_string()
                .contains("serverShutdown")
        );
        assert!(
            check_sbe_control_text(r#"{"event":{"e":"serverShutdown","E":1700000000000}}"#)
                .unwrap_err()
                .to_string()
                .contains("serverShutdown")
        );
    }

    #[test]
    fn usdm_streams_archive_the_fields_the_recorder_reads() {
        let trade = ws_trade(
            r#"{"e":"trade","E":2,"T":1,"s":"ETHUSDT","t":7,"p":"1","q":"1","X":"MARKET","m":false,"st":1}"#,
        );
        assert_eq!(trade.event_time_ms, Some(2));
        assert_eq!(trade.st, Some(1));
        let depth: WsDepth = serde_json::from_str(
            r#"{"e":"depthUpdate","E":2,"T":1,"s":"ETHUSDT","U":10,"u":12,"pu":9,"b":[],"a":[],"st":1}"#,
        )
        .unwrap();
        assert_eq!(depth.update_id, Some(10));
        assert_eq!(depth.previous_final_update_id, Some(9));
        assert_eq!(depth.st, Some(1));
    }

    #[test]
    fn an_archived_trade_replays_only_when_it_printed_on_the_book() {
        use monte_core::InstrumentId;

        let schema =
            Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap();
        let dir = std::env::temp_dir().join(format!(
            "binance-archive-{}-{}",
            std::process::id(),
            now_timestamp_ns().unwrap()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("events.avro");
        let mut writer = apache_avro::Writer::with_codec(&schema, Vec::new(), Codec::Null);
        for (sequence_number, event) in sample_events().into_iter().enumerate() {
            writer
                .append(event.to_avro(sequence_number as i64))
                .unwrap();
        }
        fs::write(&path, writer.into_inner().unwrap()).unwrap();

        let updates = crate::replay::replay_binance_archive_file(
            &path,
            &InstrumentId::from("BINANCE.MONUSDTP"),
        )
        .unwrap();
        fs::remove_dir_all(&dir).unwrap();

        // The snapshot, the `MARKET`, `RPI` and spot trades; the `NA` and
        // `INSURANCE_FUND` trades print nothing.
        assert_eq!(updates.len(), 4, "{updates:?}");
        assert!(updates[0].as_book_snapshot().is_some());
        let prices = updates[1..]
            .iter()
            .map(|update| update.as_trade_update().unwrap().price)
            .collect::<Vec<_>>();
        assert_eq!(prices, vec![100.5, 100.2, 100.5]);
        let rpi = updates.iter().map(|update| match &update.payload {
            monte_engine::MarketDataUpdatePayload::PublicTrade(trade) => trade.is_rpi_trade(),
            _ => false,
        });
        assert_eq!(rpi.collect::<Vec<_>>(), [false, false, true, false]);
        // Replayed on receive time, with the venue's time beside it for a
        // simulator on venue time.
        for update in &updates {
            assert_eq!(update.timestamp(), 2_000);
            assert_eq!(update.header.venue_timestamp_ns, Some(1_000));
        }
    }

    /// A USD-M MONUSDT event received at `received_timestamp_ns`.
    fn event_at(received_timestamp_ns: i64, payload: BinancePayload) -> BinanceEvent {
        BinanceEvent {
            timestamp_ns: received_timestamp_ns,
            event_timestamp_ns: None,
            received_timestamp_ns,
            category: BinanceCategory::Usdm,
            symbol: "MONUSDT".to_string(),
            source_sequence: None,
            first_update_id: None,
            previous_final_update_id: None,
            st: None,
            fast_depth: false,
            payload,
        }
    }

    /// Write `events` as the segment `start_ns..end_ns` of MONUSDT under `root`.
    fn write_segment(
        root: &std::path::Path,
        start_ns: i64,
        end_ns: i64,
        events: Vec<BinanceEvent>,
    ) {
        let schema =
            Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap();
        // Written as before definitions: the market directory's sidecar names it.
        crate::replay::recorded_markets::write_legacy_market(
            &root.join("binance/usdm/events/MONUSDT"),
            "binance",
            "BINANCE.MONUSDTP",
            serde_json::json!({"category": "perp", "symbol": "MONUSDT"}),
            serde_json::json!({}),
        );
        let dir = crate::avro_files::dated_partition_dir(
            &root.join("binance/usdm/events/MONUSDT"),
            start_ns,
        )
        .unwrap();
        fs::create_dir_all(&dir).unwrap();
        let mut writer = apache_avro::Writer::with_codec(&schema, Vec::new(), Codec::Null);
        for (sequence_number, event) in events.into_iter().enumerate() {
            writer
                .append(event.to_avro(sequence_number as i64))
                .unwrap();
        }
        fs::write(
            dir.join(format!("{start_ns}_{end_ns}.avro")),
            writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn replay_seeds_from_the_newest_snapshot_before_the_start() {
        use monte_core::InstrumentId;
        use monte_engine::MarketDataPacket;

        const SECOND: i64 = 1_000_000_000;
        // 2026-10-26 00:00 UTC, a segment boundary.
        let segment = 1_792_972_800 * SECOND;
        let next = segment + 900 * SECOND;
        let root = std::env::temp_dir().join(format!(
            "binance-seed-{}-{}",
            std::process::id(),
            now_timestamp_ns().unwrap()
        ));
        let book = |bid: f64| BinancePayload::Snapshot {
            bids: vec![Level {
                price: bid,
                size: 1.0,
            }],
            asks: vec![Level {
                price: bid + 1.0,
                size: 1.0,
            }],
        };
        let change = |price: f64| BinancePayload::L2Update {
            changes: vec![LevelChange {
                side: Side::Buy,
                price,
                size: 2.0,
            }],
        };
        write_segment(
            &root,
            segment,
            next,
            vec![
                event_at(segment + 10 * SECOND, book(100.0)),
                event_at(segment + 20 * SECOND, change(100.5)),
                event_at(segment + 890 * SECOND, book(200.0)),
                event_at(segment + 895 * SECOND, change(200.5)),
            ],
        );
        write_segment(
            &root,
            next,
            next + 900 * SECOND,
            vec![
                event_at(next + 5 * SECOND, change(201.0)),
                event_at(next + 20 * SECOND, change(202.0)),
            ],
        );
        // After an hour with no recording.
        let later = next + 4 * 900 * SECOND;
        write_segment(
            &root,
            later,
            later + 900 * SECOND,
            vec![event_at(later + 5 * SECOND, change(300.0))],
        );
        let instrument = InstrumentId::from("BINANCE.MONUSDTP");
        let load = |start_ns: i64, continuing: bool| {
            crate::replay::load_binance_test_packets(
                &root,
                &instrument,
                start_ns as u64,
                (later + 60 * SECOND) as u64,
                continuing,
            )
            .unwrap()
        };
        let times = |packets: Vec<MarketDataPacket>| {
            packets
                .iter()
                .map(|packet| (packet.timestamp() as i64 - segment) / SECOND)
                .collect::<Vec<_>>()
        };

        // Within a segment: from the snapshot at 10 s, not the start at 15 s.
        let packets = load(segment + 15 * SECOND, false);
        assert!(packets[0].updates()[0].as_book_snapshot().is_some());
        assert_eq!(times(packets)[..3], [10, 20, 890]);
        // Across segments: the start's segment holds no snapshot before it.
        let packets = load(next + 10 * SECOND, false);
        assert!(packets[0].updates()[0].as_book_snapshot().is_some());
        assert_eq!(times(packets)[..4], [890, 895, 905, 920]);
        // A later window of a continuous replay already holds the book.
        assert_eq!(times(load(next + 10 * SECOND, true))[..1], [920]);
        // A snapshot from before a gap in the recording does not seed.
        assert_eq!(
            times(load(later + 1, false)),
            vec![(later - segment) / SECOND + 5]
        );
        // Before any snapshot, replay starts where it was asked to.
        assert_eq!(times(load(segment + 5 * SECOND, false))[..2], [10, 20]);
        fs::remove_dir_all(&root).unwrap();
    }

    /// A minute image holds only the canonical book, so a replay seeded from it
    /// lacks the fast diffs the recorder had already applied. It must wait for
    /// the canonical stream rather than apply the fast diffs that follow.
    #[test]
    fn a_replay_seeded_behind_the_fast_stream_waits_for_canonical_depth() {
        const SECOND: i64 = 1_000_000_000;
        let segment = 1_792_972_800 * SECOND;
        let root = std::env::temp_dir().join(format!(
            "binance-seed-fast-{}-{}",
            std::process::id(),
            now_timestamp_ns().unwrap()
        ));
        let book = |second: i64| {
            let level = |price, size| Level { price, size };
            let mut event = event_at(
                segment + second * SECOND,
                BinancePayload::Snapshot {
                    bids: vec![level(100.0, 5.0), level(99.0, 1.0)],
                    asks: vec![level(101.0, 6.0)],
                },
            );
            event.source_sequence = Some(105);
            event
        };
        let diff = |second: i64, fast: bool, pu: i64, u: i64, bids: &[(f64, f64)]| {
            let changes = bids
                .iter()
                .map(|&(price, size)| LevelChange {
                    side: Side::Buy,
                    price,
                    size,
                })
                .collect();
            let mut event = event_at(
                segment + second * SECOND,
                BinancePayload::L2Update { changes },
            );
            event.source_sequence = Some(u);
            event.previous_final_update_id = Some(pu);
            event.fast_depth = fast;
            event
        };
        write_segment(
            &root,
            segment,
            segment + 900 * SECOND,
            vec![
                book(10),
                // The fast stream removes 100 before the image at 20 s is written.
                diff(15, true, 105, 110, &[(100.0, 0.0)]),
                book(20),
                diff(31, true, 110, 112, &[(99.0, 2.0)]),
                // Ends on the same id as the last fast diff.
                diff(32, false, 105, 112, &[(100.0, 0.0), (99.0, 2.0)]),
                // The fast stream continues from there.
                diff(33, true, 112, 114, &[(99.0, 3.0)]),
            ],
        );
        let instrument = monte_core::InstrumentId::from("BINANCE.MONUSDTP");
        let best_bid = |start: i64, end: i64| {
            let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
                &[],
                vec![instrument.clone()],
                &monte_signals::SignalRegistry::new(),
            )
            .unwrap();
            let packets = crate::replay::load_binance_test_packets(
                &root,
                &instrument,
                (segment + start * SECOND) as u64,
                (segment + end * SECOND) as u64,
                false,
            )
            .unwrap();
            for update in packets.into_iter().flat_map(|packet| packet.into_updates()) {
                engine.on_update(update);
            }
            let bid = engine.feeds[&instrument].best_bid().unwrap();
            (bid.price, bid.quantity)
        };

        // Seeded at 20 s: the image until canonical depth catches up at 32 s,
        // then fast diffs apply again.
        assert_eq!(best_bid(25, 32), (100.0, 5.0));
        assert_eq!(best_bid(25, 33), (99.0, 2.0));
        assert_eq!(best_bid(25, 34), (99.0, 3.0));
        // Seeded at 10 s, a replay sees every fast diff and never waits.
        assert_eq!(best_bid(12, 31), (99.0, 1.0));
        assert_eq!(best_bid(12, 32), (99.0, 2.0));
        assert_eq!(best_bid(12, 34), (99.0, 3.0));
        fs::remove_dir_all(&root).unwrap();
    }
}

#[cfg(test)]
mod recorder_tests;

#[cfg(test)]
mod latency_bench;

#[cfg(test)]
mod large_diff_bench;
