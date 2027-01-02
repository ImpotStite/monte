//! The Bybit recorder: spot and linear books and trades.
//!
//! Each market's book is merged from several of Bybit's depths
//! ([`merged_book`]), and what reaches the archive and the live stream is
//! the merged book: written whole when it starts, after a depth deeper than
//! one restarts, and every minute, and as the level changes each message makes
//! to it in between. A message that changes nothing is not recorded.

mod config;
mod merged_book;
mod sbe;

use crate::background_avro_writer::{BackgroundAvroWriter, WriterQueue};
use crate::config_refresh::{ConfigRefresh, recv_refresh, spawn_config_watcher};
use crate::level_events::{
    ArchivedTradeSide, Level, LevelPayload, TradeExtra, levels_from_string_pairs,
};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    IMAGE_TICK, WsStr, json_scalar_to_string, next_image_ns, normalize_symbol, now_timestamp_ns,
    optional_bool_value, optional_long_value, optional_string_value, optional_value,
    parse_decimal_f64, periodic_images_enabled, raw_bool, raw_field, raw_str, timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    ConnectionHealth, Handled, ReadyFrames, ReceiveClock, RecorderWebSocket, Session, bail_lost,
    connect_websocket, record_connections, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use config::{BybitCategory, Config, MarketConfig, is_fast_depth};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use merged_book::{DepthMessage, MergedBook, MergedUpdate};
use monte_core::Side;
use monte_venues::bybit;
use sbe::SbeMessage;
use serde::Deserialize;
use serde_json::{Value as JsonValue, json, value::RawValue};
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "Bybit";
const MAX_SUBSCRIBE_ARGS_PER_REQUEST: usize = 10;
/// Maximum consecutive fast-lane reads before giving the deep lane a turn
/// when both sockets are continuously ready.
const MAX_FAST_STREAK: u8 = 4;
/// Lose the connection if no WebSocket frame arrives within 3x the 20 s ping
/// cadence: it is silently half-open.
const SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 60 });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FastProtocol {
    Json,
    Sbe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WsLane {
    Fast(FastProtocol),
    Deep,
}

impl WsLane {
    fn label(self) -> &'static str {
        match self {
            Self::Fast(FastProtocol::Json) => "fast",
            Self::Fast(FastProtocol::Sbe) => "fast-sbe",
            Self::Deep => "deep",
        }
    }
}

struct WsConn {
    ws: RecorderWebSocket,
    receive_clock: ReceiveClock,
    last_message: Instant,
    lane: WsLane,
    /// It still carried a book or trades `HEALTHY_AFTER` after it opened.
    healthy: bool,
}

/// The fast socket and, if any channel needs it, the deep one. They feed one
/// merged book, so losing either loses both.
type Lanes = (WsConn, Option<WsConn>);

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
        Schema::parse_str(include_str!("../../schemas/bybit_market_event.avsc"))
            .context("failed to parse Bybit Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: BybitCategory,
    ws_url: String,
    sbe_ws_url: Option<String>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    orderbook_depths: Vec<u16>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Monotonic floor across dual `ReceiveClock`s so interleaving fast and
    /// deep socket reads cannot regress `received_timestamp_ns`.
    last_received_ns: i64,
    /// Fast-lane topics whose book lost a delta, to resubscribe for a venue snapshot.
    fast_resubscribe: Vec<String>,
    /// Deep-lane topics whose book lost a delta, to resubscribe for a venue snapshot.
    deep_resubscribe: Vec<String>,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("bybit-market-data-writer");
        let publisher_session_id = new_publisher_session_id("bybit");
        let mut apps = Vec::new();
        for category in [BybitCategory::Spot, BybitCategory::Linear] {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.symbol.clone(),
                        MarketRuntime::new(
                            &config,
                            schema,
                            market.clone(),
                            publisher.clone(),
                            publisher_session_id.clone(),
                            recording_start_ns,
                        )?,
                    ))
                })
                .collect::<Result<HashMap<_, _>>>()?;
            if markets.is_empty() {
                continue;
            }
            apps.push(Self {
                category,
                ws_url: config.ws_url_for(category),
                sbe_ws_url: config.sbe_ws_url_for(category),
                run_seconds: config.run_seconds,
                schema,
                markets,
                min_event_timestamp_ns,
                orderbook_depths: config.orderbook_depths.clone(),
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
                last_received_ns: 0,
                fast_resubscribe: Vec::new(),
                deep_resubscribe: Vec::new(),
            });
        }
        if apps.is_empty() {
            bail!("the recorded instruments list no Bybit market");
        }
        Ok(apps)
    }

    fn fast_protocol(&self) -> FastProtocol {
        if self.sbe_ws_url.is_some() {
            FastProtocol::Sbe
        } else {
            FastProtocol::Json
        }
    }

    fn fast_ws_url(&self) -> &str {
        self.sbe_ws_url.as_deref().unwrap_or(&self.ws_url)
    }

    fn has_deep_depths(&self) -> bool {
        self.orderbook_depths
            .iter()
            .any(|&depth| !is_fast_depth(depth))
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn connect_lane(&self, url: &str, lane: WsLane, args: &[String]) -> Result<WsConn> {
        let (mut ws, receive_clock) = connect_websocket(url)
            .await
            .with_context(|| format!("failed to connect {url}"))?;
        self.send_op(
            &mut ws,
            "subscribe",
            args,
            &format!("Bybit {} ({})", self.category.as_str(), lane.label()),
        )
        .await?;
        Ok(WsConn {
            ws,
            receive_clock,
            last_message: Instant::now(),
            lane,
            healthy: false,
        })
    }

    async fn run_loop(&mut self) -> Result<()> {
        // Editing the recorded instruments file adds its new markets.
        let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        let steps = (Self::connect, Self::record, Self::forget_books);
        record_connections(
            crate::events::ConnectionLog::for_category("bybit", self.category.as_str()),
            self.run_seconds,
            self,
            refresh,
            steps,
        )
        .await
    }

    /// Connect every lane, and subscribe every market recorded, hot-added
    /// ones included.
    async fn connect(&mut self) -> Result<Lanes> {
        let fast_lane = WsLane::Fast(self.fast_protocol());
        let mut fast_args = Vec::new();
        for market in self.markets.values() {
            fast_args.extend(self.fast_topics(&market.config.symbol)?);
        }
        let (mut fast_conn, mut deep_conn) = if self.has_deep_depths() {
            let deep_args = self
                .markets
                .values()
                .flat_map(|market| self.deep_topics(&market.config.symbol))
                .collect::<Vec<_>>();
            let (fast, deep) = tokio::try_join!(
                self.connect_lane(self.fast_ws_url(), fast_lane, &fast_args),
                self.connect_lane(&self.ws_url, WsLane::Deep, &deep_args),
            )?;
            (fast, Some(deep))
        } else {
            let fast = self
                .connect_lane(self.fast_ws_url(), fast_lane, &fast_args)
                .await?;
            (fast, None)
        };
        let connected_at = Instant::now();
        fast_conn.last_message = connected_at;
        if let Some(conn) = deep_conn.as_mut() {
            conn.last_message = connected_at;
        }

        Ok((fast_conn, deep_conn))
    }

    /// Record from the lanes until either is lost or the recorder stops.
    async fn record(
        &mut self,
        (mut fast_conn, mut deep_conn): Lanes,
        config_refresh: &mut ConfigRefresh<Config>,
        (shutdown, stop_at, health): Session<'_>,
    ) -> Result<()> {
        let mut heartbeat = skip_interval(Duration::from_secs(20));
        let mut rotate_tick = skip_interval(Duration::from_secs(1));
        let mut image_tick = skip_interval(IMAGE_TICK);
        let mut fast_streak: u8 = 0;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.recv() => break,
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                _ = heartbeat.tick() => {
                    self.send_ping(&mut fast_conn).await?;
                    if let Some(conn) = deep_conn.as_mut() {
                        self.send_ping(conn).await?;
                    }
                }
                _ = rotate_tick.tick() => {
                    self.check_silence(&fast_conn)?;
                    if let Some(conn) = deep_conn.as_ref() {
                        self.check_silence(conn)?;
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    self.write_due_images(now_timestamp_ns()?)?;
                }
                refresh = recv_refresh(config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(
                            &mut fast_conn.ws,
                            deep_conn.as_mut().map(|conn| &mut conn.ws),
                            new_config,
                        )
                        .await?;
                    } else {
                        *config_refresh = None;
                    }
                }
                (is_fast, message) = next_socket_frame(
                    &mut fast_conn,
                    deep_conn.as_mut(),
                    fast_streak < MAX_FAST_STREAK,
                ) => {
                    if is_fast {
                        fast_streak = if fast_streak < MAX_FAST_STREAK {
                            fast_streak + 1
                        } else {
                            0
                        };
                        let deep_healthy = deep_conn.as_ref().is_none_or(|conn| conn.healthy);
                        self.drain_socket(&mut fast_conn, message, health, deep_healthy)
                            .await?;
                    } else {
                        fast_streak = 0;
                        let conn = deep_conn.as_mut().expect("deep connection active");
                        self.drain_socket(conn, message, health, fast_conn.healthy)
                            .await?;
                    }
                }
            }
            // Publish what the frames, timers and snapshots just handled gathered,
            // then send any delta-loss resubscribes off the live-publish critical path.
            self.flush_live()?;
            self.resubscribe_lost_books(&mut fast_conn).await?;
            if let Some(conn) = deep_conn.as_mut() {
                self.resubscribe_lost_books(conn).await?;
            }
        }

        Ok(())
    }

    /// Forget the books both lanes built: an empty `Snapshot`, published at
    /// once, for each market that had one, until new connections seed it.
    fn forget_books(&mut self) -> Result<Vec<WriterQueue>> {
        self.fast_resubscribe.clear();
        self.deep_resubscribe.clear();
        let now_ns = now_timestamp_ns()?.max(self.last_received_ns);
        self.last_received_ns = now_ns;
        for market in self.markets.values_mut() {
            market.next_image_ns = None;
            market.last_book_received_ns = None;
            let MergedUpdate::Snapshot { bids, asks } = market.book.invalidate_all() else {
                continue;
            };
            market.append_event(BybitEvent {
                timestamp_ns: now_ns,
                received_timestamp_ns: now_ns,
                category: self.category,
                symbol: market.config.symbol.clone(),
                source_sequence: None,
                update_id: None,
                book_depth: None,
                payload: BybitPayload::Snapshot { bids, asks },
            })?;
        }
        self.flush_live()?;
        Ok(self
            .markets
            .values()
            .map(|market| market.writer.rotation_queue())
            .collect())
    }

    /// Take every frame ready on `conn` before publishing, so the frames of
    /// one socket read go out as one envelope per market. The lanes are
    /// healthy only once each is: one that keeps dying must not reconnect
    /// forever behind a busy one.
    async fn drain_socket(
        &mut self,
        conn: &mut WsConn,
        first_message: Option<Result<Message, WsError>>,
        health: &mut ConnectionHealth,
        other_healthy: bool,
    ) -> Result<()> {
        let mut ready = ReadyFrames::new();
        let mut frame = (first_message, conn.receive_clock.last_read_ns());
        loop {
            let (message, raw_received_ns) = frame;
            let Some(message) = message else {
                bail_lost!(
                    "Bybit websocket closed for {} ({})",
                    self.category.as_str(),
                    conn.lane.label()
                );
            };
            let received_timestamp_ns = raw_received_ns.max(self.last_received_ns);
            self.last_received_ns = received_timestamp_ns;
            conn.last_message = Instant::now();
            let handled = match message.with_context(|| {
                format!(
                    "Bybit {} websocket error ({})",
                    self.category.as_str(),
                    conn.lane.label()
                )
            })? {
                Message::Text(text) => self.handle_text(&text, conn.lane, received_timestamp_ns)?,
                Message::Binary(bytes) => match conn.lane {
                    WsLane::Fast(FastProtocol::Sbe) => {
                        self.handle_sbe(&bytes, received_timestamp_ns)?
                    }
                    WsLane::Fast(FastProtocol::Json) | WsLane::Deep => {
                        let text = std::str::from_utf8(&bytes).with_context(|| {
                            format!(
                                "Bybit {} websocket binary message is not UTF-8 ({})",
                                self.category.as_str(),
                                conn.lane.label()
                            )
                        })?;
                        self.handle_text(text, conn.lane, received_timestamp_ns)?
                    }
                },
                Message::Ping(payload) => {
                    conn.ws
                        .send(Message::Pong(payload))
                        .await
                        .with_context(|| {
                            format!(
                                "failed to send Bybit {} pong ({})",
                                self.category.as_str(),
                                conn.lane.label()
                            )
                        })?;
                    Handled::Control
                }
                Message::Close(frame) => bail_lost!(
                    "Bybit {} websocket closed by the venue ({}): {frame:?}",
                    self.category.as_str(),
                    conn.lane.label()
                ),
                Message::Pong(_) | Message::Frame(_) => Handled::Control,
            };
            health.note_lane(handled, &mut conn.healthy, other_healthy);
            let Some(next) = ready.next(&mut conn.ws, &conn.receive_clock) else {
                break;
            };
            frame = (next.message, next.received_ns);
        }
        Ok(())
    }

    async fn send_ping(&self, conn: &mut WsConn) -> Result<()> {
        conn.ws
            .send(Message::Text(json!({"op": "ping"}).to_string().into()))
            .await
            .with_context(|| {
                format!(
                    "failed to send Bybit {} ping ({})",
                    self.category.as_str(),
                    conn.lane.label()
                )
            })
    }

    fn check_silence(&self, conn: &WsConn) -> Result<()> {
        if conn.last_message.elapsed() > SILENCE_LIMIT {
            bail_lost!(
                "Bybit {} websocket silent for {:?} ({})",
                self.category.as_str(),
                conn.last_message.elapsed(),
                conn.lane.label()
            );
        }
        Ok(())
    }

    async fn refresh_config<S>(
        &mut self,
        fast_ws: &mut S,
        mut deep_ws: Option<&mut S>,
        new_config: Config,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url_for(self.category) != self.ws_url
            || new_config.sbe_ws_url_for(self.category) != self.sbe_ws_url
            || new_config.orderbook_depths != self.orderbook_depths
        {
            crate::events::restart_required(
                "bybit",
                crate::events::RestartSetting::Connection,
                "websocket or orderbook settings",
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
        // Added first, so a reconnect subscribes them even if this fails to.
        for market in &new_markets {
            self.add_market(&new_config, market.clone())?;
        }
        for market in new_markets {
            self.subscribe_market(fast_ws, deep_ws.as_deref_mut(), &market)
                .await?;
            crate::events::market_added("bybit", Some(self.category.as_str()), &market.symbol);
        }
        Ok(())
    }

    async fn subscribe_market<S>(
        &self,
        fast_ws: &mut S,
        deep_ws: Option<&mut S>,
        market: &MarketConfig,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let fast_args = self.fast_topics(&market.symbol)?;
        self.send_op(
            fast_ws,
            "subscribe",
            &fast_args,
            &format!(
                "Bybit {} ({})",
                market.symbol,
                WsLane::Fast(self.fast_protocol()).label()
            ),
        )
        .await?;
        if let Some(deep_ws) = deep_ws {
            let deep_args = self.deep_topics(&market.symbol);
            if !deep_args.is_empty() {
                self.send_op(
                    deep_ws,
                    "subscribe",
                    &deep_args,
                    &format!("Bybit {} ({})", market.symbol, WsLane::Deep.label()),
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Fast-lane topics for one market: depths <= 50 plus trades (SBE or JSON).
    fn fast_topics(&self, symbol: &str) -> Result<Vec<String>> {
        let fast_depths = self
            .orderbook_depths
            .iter()
            .copied()
            .filter(|&depth| is_fast_depth(depth));
        match self.fast_protocol() {
            FastProtocol::Json => Ok(fast_depths
                .map(|depth| format!("orderbook.{depth}.{symbol}"))
                .chain([format!("publicTrade.{symbol}")])
                .collect()),
            FastProtocol::Sbe => {
                let mut topics = fast_depths
                    .map(|depth| sbe_orderbook_topic(depth, symbol))
                    .collect::<Result<Vec<_>>>()?;
                topics.push(format!("publicTrade.sbe.{symbol}"));
                Ok(topics)
            }
        }
    }

    /// Deep-lane topics for one market: depths > 50 (always JSON).
    fn deep_topics(&self, symbol: &str) -> Vec<String> {
        self.orderbook_depths
            .iter()
            .copied()
            .filter(|&depth| !is_fast_depth(depth))
            .map(|depth| format!("orderbook.{depth}.{symbol}"))
            .collect()
    }

    /// Resubscribe each book that lost a delta on `conn`'s lane, which brings a
    /// new venue snapshot of it.
    async fn resubscribe_lost_books(&mut self, conn: &mut WsConn) -> Result<()> {
        let queue = match conn.lane {
            WsLane::Fast(_) => &mut self.fast_resubscribe,
            WsLane::Deep => &mut self.deep_resubscribe,
        };
        if queue.is_empty() {
            return Ok(());
        }
        let topics = std::mem::take(queue);
        let description = format!(
            "Bybit {} lost books ({})",
            self.category.as_str(),
            conn.lane.label()
        );
        self.send_op(&mut conn.ws, "unsubscribe", &topics, &description)
            .await?;
        self.send_op(&mut conn.ws, "subscribe", &topics, &description)
            .await
    }

    async fn send_op<S>(
        &self,
        ws: &mut S,
        op: &str,
        args: &[String],
        description: &str,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for chunk in subscription_arg_batches(args) {
            ws.send(Message::Text(
                json!({
                    "op": op,
                    "args": chunk,
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to {op} {description}"))?;
        }
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        self.markets.insert(
            market.symbol.clone(),
            MarketRuntime::new(
                config,
                self.schema,
                market,
                self.publisher.clone(),
                self.publisher_session_id.clone(),
                recording_start_ns,
            )?,
        );
        Ok(())
    }

    /// Write the merged book of each market whose minute image is due.
    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        let category = self.category;
        for market in self.markets.values_mut() {
            if market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns) {
                continue;
            }
            let Some(last_received_ns) = market.last_book_received_ns else {
                continue;
            };
            market.next_image_ns = Some(next_image_ns(now_ns));
            let Some((bids, asks)) = market.book.image() else {
                continue;
            };
            let event = BybitEvent {
                timestamp_ns: now_ns,
                received_timestamp_ns: now_ns,
                category,
                symbol: market.config.symbol.clone(),
                source_sequence: market.book.seq(),
                update_id: None,
                book_depth: None,
                payload: BybitPayload::Snapshot { bids, asks },
            };
            market.append_minute_image(event, last_received_ns)?;
        }
        Ok(())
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

    /// Route on a few fields read without building the message, then
    /// decode the message straight from its text.
    fn handle_text(
        &mut self,
        text: &str,
        lane: WsLane,
        received_timestamp_ns: i64,
    ) -> Result<Handled> {
        // Fast path: Bybit data frames lead with `{"topic":"orderbook.` or
        // `{"topic":"publicTrade.`. Going straight to the typed decoder avoids
        // scanning the entire JSON payload twice.
        if let Some(rest) = text.strip_prefix(r#"{"topic":""#) {
            if rest.starts_with("orderbook.") {
                return self.handle_orderbook_json(text, lane, received_timestamp_ns);
            }
            if rest.starts_with("publicTrade.") {
                return self.handle_trades_json(text, received_timestamp_ns);
            }
        }
        let route: WsRoute =
            serde_json::from_str(text).with_context(|| format!("bad Bybit message {text}"))?;
        if route.success.and_then(raw_bool) == Some(false) {
            bail!("Bybit websocket command failed: {text}");
        }
        if route.op.is_some() {
            return Ok(Handled::Control);
        }
        let Some(topic) = route.topic.and_then(raw_str) else {
            return Ok(Handled::Control);
        };
        if topic.starts_with("orderbook.") {
            self.handle_orderbook_json(text, lane, received_timestamp_ns)
        } else if topic.starts_with("publicTrade.") {
            self.handle_trades_json(text, received_timestamp_ns)
        } else {
            Ok(Handled::Control)
        }
    }

    fn handle_sbe(&mut self, bytes: &[u8], received_timestamp_ns: i64) -> Result<Handled> {
        match sbe::decode_market_message(bytes)? {
            SbeMessage::Orderbook(ob) => {
                let symbol = normalize_symbol(&ob.symbol);
                let topic = sbe_orderbook_topic(ob.depth, &symbol)?;
                self.apply_orderbook(
                    symbol,
                    ob.depth,
                    ob.snapshot,
                    ob.timestamp_ns,
                    Some(ob.seq),
                    Some(ob.update_id),
                    ob.bids,
                    ob.asks,
                    topic,
                    WsLane::Fast(FastProtocol::Sbe),
                    received_timestamp_ns,
                )?;
                Ok(Handled::MarketData)
            }
            SbeMessage::Trades(batch) => {
                let handled = Handled::batch_of(&batch.trades);
                let symbol = normalize_symbol(&batch.symbol);
                let Some(market) = self.markets.get_mut(&symbol) else {
                    return Ok(Handled::Control);
                };
                for trade in batch.trades {
                    if trade.timestamp_ns < self.min_event_timestamp_ns {
                        continue;
                    }
                    market.append_event(BybitEvent {
                        timestamp_ns: trade.timestamp_ns,
                        received_timestamp_ns,
                        category: self.category,
                        symbol: symbol.clone(),
                        source_sequence: Some(trade.seq),
                        update_id: None,
                        book_depth: None,
                        payload: BybitPayload::Trade {
                            side: trade.side,
                            price: trade.price,
                            size: trade.size,
                            trade_id: trade.trade_id,
                            extra: trade.extra,
                        },
                    })?;
                }
                Ok(handled)
            }
        }
    }

    fn handle_orderbook_json(
        &mut self,
        text: &str,
        lane: WsLane,
        received_timestamp_ns: i64,
    ) -> Result<Handled> {
        let message: WsOrderbookMessage =
            serde_json::from_str(text).context("failed to decode Bybit orderbook message")?;
        let symbol = normalize_symbol(&message.data.symbol);
        if !self.markets.contains_key(&symbol) {
            return Ok(Handled::Control);
        }
        let timestamp_ns = timestamp_ms_to_ns(VENUE, message.cts.unwrap_or(message.ts))?;
        let depth = topic_depth(&message.topic)?;
        let snapshot = match message.message_type.as_str() {
            "snapshot" => true,
            "delta" => false,
            other => {
                bail!("unsupported Bybit orderbook type {other}");
            }
        };
        let bids = levels_from_ws(message.data.bids, "orderbook bid")?;
        let asks = levels_from_ws(message.data.asks, "orderbook ask")?;
        self.apply_orderbook(
            symbol,
            depth,
            snapshot,
            timestamp_ns,
            message.data.seq,
            message.data.update_id,
            bids,
            asks,
            message.topic,
            lane,
            received_timestamp_ns,
        )?;
        Ok(Handled::MarketData)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_orderbook(
        &mut self,
        symbol: String,
        depth: u16,
        snapshot: bool,
        timestamp_ns: i64,
        source_sequence: Option<i64>,
        update_id: Option<i64>,
        bids: Vec<Level>,
        asks: Vec<Level>,
        resubscribe_topic: String,
        lane: WsLane,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let Some(market) = self.markets.get_mut(&symbol) else {
            return Ok(());
        };
        // Unlike trades, nothing here is dropped as older than the lookback:
        // a consumer applies each change to the book the records before it
        // built.
        let applied = market.book.apply(DepthMessage {
            depth,
            snapshot,
            seq: source_sequence,
            update_id,
            bids,
            asks,
        })?;
        if applied.lost_delta {
            crate::events::BookGap {
                venue: "bybit",
                category: Some(self.category.as_str()),
                symbol: Some(&symbol),
                channel: Some(&format!("orderbook.{depth}")),
                got: update_id,
                ..Default::default()
            }
            .log();
            match lane {
                WsLane::Fast(_) => self.fast_resubscribe.push(resubscribe_topic),
                WsLane::Deep => self.deep_resubscribe.push(resubscribe_topic),
            }
        }
        let started = market.book.is_started();
        let bump_book_received = |slot: &mut Option<i64>| {
            *slot = Some(slot.map_or(received_timestamp_ns, |prev| {
                prev.max(received_timestamp_ns)
            }));
        };
        let payload = match applied.update {
            MergedUpdate::Snapshot { bids, asks } => {
                if started {
                    bump_book_received(&mut market.last_book_received_ns);
                    if market.next_image_ns.is_none() {
                        market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
                    }
                } else {
                    market.last_book_received_ns = None;
                    market.next_image_ns = None;
                }
                BybitPayload::Snapshot { bids, asks }
            }
            MergedUpdate::Changes(changes) if changes.is_empty() => {
                if !started {
                    market.last_book_received_ns = None;
                } else if applied.accepted {
                    bump_book_received(&mut market.last_book_received_ns);
                }
                return Ok(());
            }
            MergedUpdate::Changes(changes) => {
                if applied.accepted {
                    bump_book_received(&mut market.last_book_received_ns);
                }
                BybitPayload::L2Update { changes }
            }
        };
        market.append_event(BybitEvent {
            timestamp_ns,
            received_timestamp_ns,
            category: self.category,
            symbol,
            source_sequence,
            update_id,
            book_depth: Some(depth),
            payload,
        })
    }

    fn handle_trades_json(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        let message: WsTradeMessage =
            serde_json::from_str(text).context("failed to decode Bybit trade message")?;
        let handled = Handled::batch_of(&message.data);
        for trade in message.data {
            let symbol = normalize_symbol(&trade.symbol);
            let Some(market) = self.markets.get_mut(&symbol) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.timestamp_ms)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            market.append_event(BybitEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                symbol,
                source_sequence: trade.seq,
                update_id: None,
                book_depth: None,
                payload: BybitPayload::Trade {
                    side: side_from_bybit_code(&trade.side)?,
                    price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                    size: parse_decimal_f64(VENUE, &trade.size, "trade size")?,
                    trade_id: json_scalar_to_string(&trade.trade_id),
                    extra: BybitTradeExtra {
                        tick_direction: trade.tick_direction,
                        block_trade: trade.block_trade,
                        rpi: trade.rpi,
                    },
                },
            })?;
        }
        Ok(handled)
    }
}

async fn next_socket_frame(
    fast: &mut WsConn,
    mut deep: Option<&mut WsConn>,
    prefer_fast: bool,
) -> (bool, Option<Result<Message, WsError>>) {
    std::future::poll_fn(|cx| {
        if prefer_fast {
            if let std::task::Poll::Ready(msg) = fast.ws.poll_next_unpin(cx) {
                return std::task::Poll::Ready((true, msg));
            }
            if let Some(conn) = deep.as_deref_mut()
                && let std::task::Poll::Ready(msg) = conn.ws.poll_next_unpin(cx)
            {
                return std::task::Poll::Ready((false, msg));
            }
            std::task::Poll::Pending
        } else {
            if let Some(conn) = deep.as_deref_mut()
                && let std::task::Poll::Ready(msg) = conn.ws.poll_next_unpin(cx)
            {
                return std::task::Poll::Ready((false, msg));
            }
            if let std::task::Poll::Ready(msg) = fast.ws.poll_next_unpin(cx) {
                return std::task::Poll::Ready((true, msg));
            }
            std::task::Poll::Pending
        }
    })
    .await
}

fn sbe_orderbook_topic(depth: u16, symbol: &str) -> Result<String> {
    match depth {
        1 => Ok(format!("ob.rpi.1.sbe.{symbol}")),
        50 => Ok(format!("ob.50.sbe.{symbol}")),
        other => bail!("unsupported Bybit SBE orderbook depth {other}"),
    }
}

struct MarketRuntime {
    config: MarketConfig,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    book: MergedBook,
    /// When the next minute image is due, once the merged book has started.
    next_image_ns: Option<i64>,
    /// Receive time of the last venue book message applied to `book`.
    last_book_received_ns: Option<i64>,
}

impl MarketRuntime {
    fn new(
        config: &Config,
        schema: &'static Schema,
        market: MarketConfig,
        publisher: BestEffortNatsPublisher,
        publisher_session_id: String,
        recording_start_ns: i64,
    ) -> Result<Self> {
        Ok(Self {
            writer: new_background(
                schema,
                config.avro_codec.codec(),
                config.data_dir.clone(),
                &market,
                recording_start_ns,
                config.segment_duration,
            )?,
            live: LiveBatcher::new(
                publisher,
                LiveEnvelopeHeader::for_market(
                    bybit::VENUE,
                    &market.instrument_symbol,
                    Some(market.category.as_str()),
                    &publisher_session_id,
                ),
            ),
            config: market,
            book: MergedBook::new(&config.orderbook_depths),
            next_image_ns: None,
            last_book_received_ns: None,
        })
    }

    fn append_event(&mut self, event: BybitEvent) -> Result<()> {
        let sequence_number =
            self.publish_live_event(&event, event.timestamp_ns, event.received_timestamp_ns);
        self.archive_event(event, sequence_number)
    }

    fn append_minute_image(&mut self, event: BybitEvent, live_received_ns: i64) -> Result<()> {
        let sequence_number = self.publish_live_event(&event, live_received_ns, live_received_ns);
        self.archive_event(event, sequence_number)
    }

    fn archive_event(&mut self, event: BybitEvent, sequence_number: i64) -> Result<()> {
        // Files segment on receive time, the clock a live strategy ran on.
        let timestamp_ns = event.received_timestamp_ns;
        // The writer thread builds the row: this thread reads the next
        // message once it returns.
        // Held until the envelope is published (`flush_live`): queueing
        // it wakes the writer thread, which the live stream must not wait on.
        self.writer
            .hold_with(timestamp_ns, move || event.to_avro(sequence_number));
        Ok(())
    }

    /// Adds `event` to the live envelope of its socket read and returns the
    /// envelope's sequence number, which its archive row records.
    fn publish_live_event(
        &mut self,
        event: &BybitEvent,
        live_timestamp_ns: i64,
        live_received_timestamp_ns: i64,
    ) -> i64 {
        let venue_ts = crate::replay::venue_time(live_timestamp_ns, live_received_timestamp_ns);
        let updates = event.payload.live_updates_for(
            ArchivedTradeSide::Aggressor,
            self.live.instrument_id(),
            live_received_timestamp_ns,
            venue_ts,
        );
        self.live.add(
            live_timestamp_ns,
            live_received_timestamp_ns,
            event.source_sequence,
            updates,
        )
    }
}

#[derive(Clone)]
struct BybitEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    category: BybitCategory,
    symbol: String,
    source_sequence: Option<i64>,
    update_id: Option<i64>,
    /// The depth whose message made this record; `None` for a trade or a
    /// minute image.
    book_depth: Option<u16>,
    payload: BybitPayload,
}

impl BybitEvent {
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
            ("updateId".to_string(), optional_long_value(self.update_id)),
            (
                "bookDepth".to_string(),
                optional_int_value(self.book_depth.map(i32::from)),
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
            ("payload".to_string(), payload),
        ])
    }
}

type BybitPayload = LevelPayload<BybitTradeExtra>;

#[derive(Clone)]
struct BybitTradeExtra {
    tick_direction: Option<String>,
    block_trade: Option<bool>,
    rpi: Option<bool>,
}

impl TradeExtra for BybitTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            (
                "tickDirection".to_string(),
                optional_string_value(self.tick_direction),
            ),
            (
                "blockTrade".to_string(),
                optional_bool_value(self.block_trade),
            ),
            ("rpi".to_string(), optional_bool_value(self.rpi)),
        ]
    }

    fn live_public_trade(
        &self,
        trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        Some(monte_feed::PublicTradeUpdate::Bybit(
            monte_feed::BybitTradeUpdate {
                trade_update: trade,
                block_trade: self.block_trade,
                rpi: self.rpi,
            },
        ))
    }
}

/// The fields a message is routed on, each `Some` when present.
#[derive(Deserialize)]
struct WsRoute<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    success: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    op: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    topic: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsOrderbookMessage<'a> {
    topic: String,
    #[serde(rename = "type")]
    message_type: String,
    ts: i64,
    #[serde(default)]
    cts: Option<i64>,
    #[serde(borrow)]
    data: WsOrderbookData<'a>,
}

#[derive(Deserialize)]
struct WsOrderbookData<'a> {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "b", default, borrow)]
    bids: Vec<[WsStr<'a>; 2]>,
    #[serde(rename = "a", default, borrow)]
    asks: Vec<[WsStr<'a>; 2]>,
    #[serde(rename = "u", default)]
    update_id: Option<i64>,
    #[serde(default)]
    seq: Option<i64>,
}

#[derive(Deserialize)]
struct WsTradeMessage {
    #[serde(default)]
    data: Vec<WsTrade>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "T")]
    timestamp_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "v")]
    size: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "L", default)]
    tick_direction: Option<String>,
    #[serde(rename = "i")]
    trade_id: JsonValue,
    #[serde(rename = "BT", default)]
    block_trade: Option<bool>,
    #[serde(rename = "RPI", default)]
    rpi: Option<bool>,
    #[serde(default)]
    seq: Option<i64>,
}

/// One background rotating writer for a Bybit market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "bybit-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.category.as_str()).join("events"),
            market_dir: market.symbol.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "bybit".to_string()),
                ("category".to_string(), market.category.as_str().to_string()),
                ("symbol".to_string(), market.symbol.clone()),
                (
                    "instrument".to_string(),
                    format!("{}.{}", bybit::VENUE, market.instrument_symbol),
                ),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "Bybit",
        },
    )
}

fn levels_from_ws(values: Vec<[WsStr<'_>; 2]>, field: &str) -> Result<Vec<Level>> {
    levels_from_string_pairs(VENUE, values, field)
}

fn optional_int_value(value: Option<i32>) -> Value {
    optional_value(value.map(Value::Int))
}

fn side_from_bybit_code(value: &str) -> Result<Side> {
    match value.trim().to_ascii_lowercase().as_str() {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => bail!("unsupported Bybit side {other}"),
    }
}

/// The depth an `orderbook.<depth>.<symbol>` topic names.
fn topic_depth(topic: &str) -> Result<u16> {
    topic
        .split('.')
        .nth(1)
        .and_then(|depth| depth.parse().ok())
        .with_context(|| format!("Bybit orderbook topic {topic} names no depth"))
}

fn subscription_arg_batches(args: &[String]) -> impl Iterator<Item = &[String]> {
    args.chunks(MAX_SUBSCRIBE_ARGS_PER_REQUEST)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn subscription_args_are_batched_at_bybit_limit() {
        let args = (0..25)
            .map(|index| format!("topic.{index}"))
            .collect::<Vec<_>>();
        let batch_lengths = subscription_arg_batches(&args)
            .map(|batch| batch.len())
            .collect::<Vec<_>>();

        assert_eq!(batch_lengths, vec![10, 10, 5]);
    }

    #[test]
    fn an_orderbook_topic_names_its_depth() {
        assert_eq!(topic_depth("orderbook.1000.BTCUSDT").unwrap(), 1000);
        assert!(topic_depth("orderbook.rpi.BTCUSDT").is_err());
    }

    fn sample_events() -> Vec<BybitEvent> {
        vec![
            BybitEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                update_id: Some(7),
                book_depth: Some(50),
                payload: BybitPayload::Snapshot {
                    bids: crate::test_env::sample_levels(),
                    asks: crate::test_env::sample_levels(),
                },
            },
            BybitEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                update_id: Some(7),
                book_depth: Some(1000),
                payload: BybitPayload::L2Update {
                    changes: crate::test_env::sample_level_changes(),
                },
            },
            BybitEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                update_id: Some(7),
                book_depth: None,
                payload: BybitPayload::Trade {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t1".to_string(),
                    extra: BybitTradeExtra {
                        tick_direction: Some("PlusTick".to_string()),
                        block_trade: Some(false),
                        rpi: None,
                    },
                },
            },
        ]
    }

    /// Feed `messages` through a merged book as the recorder does, and write
    /// what it records, at one second apart from `start_ns`, as a MONUSDT
    /// perp segment under `root`.
    fn record_segment(root: &std::path::Path, start_ns: i64, messages: Vec<DepthMessage>) {
        const SECOND: i64 = 1_000_000_000;
        let schema =
            Schema::parse_str(include_str!("../../schemas/bybit_market_event.avsc")).unwrap();
        let dir = crate::avro_files::dated_partition_dir(
            &root.join("bybit/linear/events/MONUSDT"),
            start_ns,
        )
        .unwrap();
        fs::create_dir_all(&dir).unwrap();
        // Written as before definitions: the market directory's sidecar names it.
        crate::replay::recorded_markets::write_legacy_market(
            &root.join("bybit/linear/events/MONUSDT"),
            "bybit",
            "BYBIT.MONUSDTP",
            serde_json::json!({"category": "linear", "symbol": "MONUSDT"}),
            serde_json::json!({}),
        );
        let mut book = MergedBook::new(&[1, 50]);
        let mut writer = apache_avro::Writer::with_codec(&schema, Vec::new(), Codec::Null);
        let mut sequence_number = 0;
        let mut append = |received_timestamp_ns: i64, book_depth, payload| {
            let event = BybitEvent {
                timestamp_ns: received_timestamp_ns,
                received_timestamp_ns,
                category: BybitCategory::Linear,
                symbol: "MONUSDT".to_string(),
                source_sequence: None,
                update_id: None,
                book_depth,
                payload,
            };
            writer.append(event.to_avro(sequence_number)).unwrap();
            sequence_number += 1;
        };
        for (index, message) in messages.into_iter().enumerate() {
            let received_timestamp_ns = start_ns + index as i64 * SECOND;
            let depth = message.depth;
            match book.apply(message).unwrap().update {
                MergedUpdate::Snapshot { bids, asks } => append(
                    received_timestamp_ns,
                    Some(depth),
                    BybitPayload::Snapshot { bids, asks },
                ),
                MergedUpdate::Changes(changes) if changes.is_empty() => {}
                MergedUpdate::Changes(changes) => append(
                    received_timestamp_ns,
                    Some(depth),
                    BybitPayload::L2Update { changes },
                ),
            }
        }
        // A minute image, as `write_due_images` writes it.
        let (bids, asks) = book.image().unwrap();
        append(
            start_ns + 60 * SECOND,
            None,
            BybitPayload::Snapshot { bids, asks },
        );
        let end_ns = start_ns + 900 * SECOND;
        fs::write(
            dir.join(format!("{start_ns}_{end_ns}.avro")),
            writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn replay_seeds_from_the_newest_minute_image() {
        use monte_core::InstrumentId;

        const SECOND: i64 = 1_000_000_000;
        // 2026-10-29 00:00 UTC, a segment boundary.
        let segment = 1_793_232_000 * SECOND;
        let root = std::env::temp_dir().join(format!(
            "bybit-seed-{}-{}",
            std::process::id(),
            now_timestamp_ns().unwrap()
        ));
        let level = |price: f64, size: f64| Level { price, size };
        let message =
            |depth, snapshot, update_id, bids: Vec<Level>, asks: Vec<Level>| DepthMessage {
                depth,
                snapshot,
                seq: Some(update_id),
                update_id: Some(update_id),
                bids,
                asks,
            };
        record_segment(
            &root,
            segment,
            vec![
                message(1, true, 1, vec![level(100.0, 1.0)], vec![level(101.0, 1.0)]),
                message(
                    50,
                    true,
                    2,
                    vec![level(100.0, 1.0), level(99.0, 2.0)],
                    vec![level(101.0, 1.0)],
                ),
                message(50, false, 3, vec![level(98.0, 3.0)], vec![]),
                // Depth 1 restating the touch changes nothing, and is not recorded.
                message(1, true, 4, vec![level(100.0, 1.0)], vec![level(101.0, 1.0)]),
            ],
        );
        let packets = crate::replay::load_bybit_test_packets(
            &root,
            &InstrumentId::from("BYBIT.MONUSDTP"),
            (segment + 61 * SECOND) as u64,
            (segment + 120 * SECOND) as u64,
        )
        .unwrap();
        fs::remove_dir_all(&root).unwrap();

        // From the image at 60 s, not the start at 61 s, and holding every
        // level the depths merged.
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].timestamp() as i64, segment + 60 * SECOND);
        let snapshot = packets[0].updates()[0].as_book_snapshot().unwrap();
        let prices = |levels: &[monte_feed::FeedBookLevel]| {
            levels.iter().map(|level| level.price).collect::<Vec<_>>()
        };
        assert_eq!(prices(&snapshot.bids), vec![100.0, 99.0, 98.0]);
        assert_eq!(prices(&snapshot.asks), vec![101.0]);
    }

    #[test]
    fn recorded_events_match_the_schema() {
        crate::test_env::assert_event_schema(
            include_str!("../../schemas/bybit_market_event.avsc"),
            sample_events(),
            BybitEvent::to_avro,
        );
    }
}

#[cfg(test)]
mod recorder_tests;

#[cfg(test)]
mod latency_bench;
