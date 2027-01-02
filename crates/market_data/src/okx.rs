use crate::background_avro_writer::{BackgroundAvroWriter, WriterQueue};
use crate::config_refresh::{ConfigRefresh, recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, BookSource, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::okx_book_merger::{IncrementalBookSeq, MergeOutcome, OkxBookMerger, SeqCheck};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, WsLevel, env_var_any, initial_lookback_env, market_data_root_env,
    now_timestamp_ns, optional_bool_value, optional_long_value, parse_decimal_f64,
    parse_segment_duration_env, raw_field, raw_str, rest_client, run_seconds_env,
    timestamp_ms_to_ns,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    ConnectionHealth, DEFAULT_SILENCE_LIMIT, Handled, ReadyFrames, ReceiveClock, RecorderWebSocket,
    Session, bail_lost, connect_websocket, record_connections, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, Stream, StreamExt, future::try_join_all};
use monte_core::Side;
use monte_venues::okx;
use serde::Deserialize;
use serde_json::{Value as JsonValue, json, value::RawValue};
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, sleep_until, timeout};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "OKX";
const OKX_DATA_DIR_NAME: &str = "okx";
const DEFAULT_WS_URL: &str = "wss://ws.okx.com/ws/v5/public";
const DEFAULT_BOOK_CHANNEL: &str = "books";
const BBO_CHANNEL: &str = "bbo-tbt";
const LOGIN_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum consecutive fast-lane reads before giving the deep lane a turn
/// when both sockets are continuously ready.
const MAX_FAST_STREAK: u8 = 4;
/// Exit after this many consecutive book sequence gaps on a single market
/// without an intervening contiguous update, so systemd restarts the recorder.
const MAX_CONSECUTIVE_GAPS: u32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WsLane {
    Fast,
    Deep,
}

impl WsLane {
    fn label(self) -> &'static str {
        match self {
            Self::Fast => "fast",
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
        Schema::parse_str(include_str!("../schemas/okx_market_event.avsc"))
            .context("failed to parse OKX Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: OkxCategory,
    ws_url: String,
    book_channel: String,
    credentials: Option<okx::OkxCredentials>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// Monotonic floor across dual `ReceiveClock`s so interleaving fast and
    /// deep socket reads cannot regress `received_timestamp_ns`.
    last_received_ns: i64,
    /// `instId`s whose `books` channel saw a `prevSeqId` gap and must be
    /// unsubscribed + resubscribed for a fresh snapshot.
    resubscribe_books: Vec<String>,
}

impl CategoryApp {
    /// True when recording the default 400-level `books` channel alongside
    /// 10 ms `bbo-tbt`: `bbo-tbt` + `trades` run on a dedicated fast socket so
    /// 400-level `books` snapshots and gap-resubscribe bursts cannot cause TCP
    /// head-of-line blocking on touch/trade updates.
    fn has_deep_lane(&self) -> bool {
        self.book_channel == DEFAULT_BOOK_CHANNEL
    }

    fn fast_subscription_args(&self, inst_id: &str) -> Vec<JsonValue> {
        if self.has_deep_lane() {
            vec![
                json!({"channel": BBO_CHANNEL, "instId": inst_id}),
                json!({"channel": "trades", "instId": inst_id}),
            ]
        } else {
            vec![
                json!({"channel": self.book_channel, "instId": inst_id}),
                json!({"channel": "trades", "instId": inst_id}),
            ]
        }
    }

    fn deep_subscription_args(&self, inst_id: &str) -> Vec<JsonValue> {
        if self.has_deep_lane() {
            vec![json!({"channel": self.book_channel, "instId": inst_id})]
        } else {
            Vec::new()
        }
    }

    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("okx-market-data-writer");
        let publisher_session_id = new_publisher_session_id("okx");
        let mut apps = Vec::new();
        for category in [OkxCategory::Spot, OkxCategory::Swap] {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.inst_id.clone(),
                        MarketRuntime {
                            config: market.clone(),
                            live: LiveBatcher::new(
                                publisher.clone(),
                                LiveEnvelopeHeader::for_market(
                                    okx::VENUE,
                                    &market.instrument_symbol,
                                    Some(market.category.as_str()),
                                    &publisher_session_id,
                                ),
                            ),
                            writer: new_background(
                                schema,
                                config.avro_codec.codec(),
                                config.data_dir.clone(),
                                market,
                                recording_start_ns,
                                config.segment_duration,
                            )?,
                            book_state: BookState::for_channel(&config.book_channel),
                            consecutive_gaps: 0,
                        },
                    ))
                })
                .collect::<Result<HashMap<_, _>>>()?;
            if markets.is_empty() {
                continue;
            }
            apps.push(Self {
                category,
                ws_url: config.ws_url.clone(),
                book_channel: config.book_channel.clone(),
                credentials: config.credentials.clone(),
                run_seconds: config.run_seconds,
                schema,
                markets,
                min_event_timestamp_ns,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
                last_received_ns: 0,
                resubscribe_books: Vec::new(),
            });
        }
        if apps.is_empty() {
            bail!("the recorded instruments list no OKX market");
        }
        Ok(apps)
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn connect_lane(&self, lane: WsLane, args: &[JsonValue]) -> Result<WsConn> {
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;
        let lane_label = format!("OKX {} ({})", self.category.as_str(), lane.label());

        if lane == WsLane::Fast
            && let Some(ref credentials) = self.credentials
        {
            authenticate_websocket(&mut ws, credentials, &lane_label).await?;
        }

        ws.send(Message::Text(
            json!({
                "op": "subscribe",
                "args": args,
            })
            .to_string()
            .into(),
        ))
        .await
        .with_context(|| format!("failed to subscribe {lane_label}"))?;

        Ok(WsConn {
            ws,
            receive_clock,
            last_message: Instant::now(),
            lane,
            healthy: false,
        })
    }

    async fn run_loop(&mut self) -> Result<()> {
        // Editing the recorded instruments file adds its new instruments.
        let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        let steps = (Self::connect, Self::record, Self::forget_books);
        record_connections(
            crate::events::ConnectionLog::for_category("okx", self.category.as_str()),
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
        let fast_args = self
            .markets
            .values()
            .flat_map(|market| self.fast_subscription_args(&market.config.inst_id))
            .collect::<Vec<_>>();
        let (mut fast_conn, mut deep_conn) = if self.has_deep_lane() {
            let deep_args = self
                .markets
                .values()
                .flat_map(|market| self.deep_subscription_args(&market.config.inst_id))
                .collect::<Vec<_>>();
            let (fast, deep) = tokio::try_join!(
                self.connect_lane(WsLane::Fast, &fast_args),
                self.connect_lane(WsLane::Deep, &deep_args),
            )?;
            (fast, Some(deep))
        } else {
            let fast = self.connect_lane(WsLane::Fast, &fast_args).await?;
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
            // Publish what the frames, timers and snapshots just handled gathered
            // before sending any outbound gap-recovery resubscribes.
            self.flush_live()?;
            let book_conn = deep_conn.as_mut().unwrap_or(&mut fast_conn);
            self.resubscribe_lost_books(&mut book_conn.ws, book_conn.lane)
                .await?;
        }

        Ok(())
    }

    /// Forget the books both lanes built: an empty `Snapshot`, published at
    /// once, for each market that had one, until new connections seed it.
    fn forget_books(&mut self) -> Result<Vec<WriterQueue>> {
        self.resubscribe_books.clear();
        let now_ns = now_timestamp_ns()?.max(self.last_received_ns);
        self.last_received_ns = now_ns;
        for market in self.markets.values_mut() {
            market.consecutive_gaps = 0;
            let had_book = market.book_state.is_seeded();
            market.book_state = BookState::for_channel(&self.book_channel);
            if !had_book {
                continue;
            }
            market.append_event(OkxEvent {
                timestamp_ns: now_ns,
                received_timestamp_ns: now_ns,
                category: self.category,
                inst_id: market.config.inst_id.clone(),
                symbol: market.config.symbol.clone(),
                source_sequence: None,
                source: None,
                payload: OkxPayload::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                },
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
                    "OKX {} websocket closed ({})",
                    self.category.as_str(),
                    conn.lane.label()
                );
            };
            let received_timestamp_ns = raw_received_ns.max(self.last_received_ns);
            self.last_received_ns = received_timestamp_ns;
            conn.last_message = Instant::now();
            let handled = match message.with_context(|| {
                format!(
                    "OKX {} websocket error ({})",
                    self.category.as_str(),
                    conn.lane.label()
                )
            })? {
                Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                Message::Binary(bytes) => {
                    let text = std::str::from_utf8(&bytes).with_context(|| {
                        format!(
                            "OKX {} websocket binary message is not UTF-8 ({})",
                            self.category.as_str(),
                            conn.lane.label()
                        )
                    })?;
                    self.handle_text(text, received_timestamp_ns)?
                }
                Message::Ping(payload) => {
                    conn.ws
                        .send(Message::Pong(payload))
                        .await
                        .with_context(|| {
                            format!(
                                "failed to send OKX {} pong ({})",
                                self.category.as_str(),
                                conn.lane.label()
                            )
                        })?;
                    Handled::Control
                }
                Message::Close(frame) => bail_lost!(
                    "OKX {} websocket closed by the venue ({}): {frame:?}",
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
            .send(Message::Text("ping".to_string().into()))
            .await
            .with_context(|| {
                format!(
                    "failed to send OKX {} ping ({})",
                    self.category.as_str(),
                    conn.lane.label()
                )
            })
    }

    fn check_silence(&self, conn: &WsConn) -> Result<()> {
        if conn.last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
            bail_lost!(
                "OKX {} websocket silent for {}s ({})",
                self.category.as_str(),
                DEFAULT_SILENCE_LIMIT.as_secs(),
                conn.lane.label()
            );
        }
        Ok(())
    }

    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S, lane: WsLane) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe_books.is_empty() {
            return Ok(());
        }
        let inst_ids = std::mem::take(&mut self.resubscribe_books);
        let args: Vec<JsonValue> = inst_ids
            .iter()
            .map(|inst_id| json!({"channel": self.book_channel, "instId": inst_id}))
            .collect();
        for op in ["unsubscribe", "subscribe"] {
            ws.send(Message::Text(
                json!({
                    "op": op,
                    "args": args,
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| {
                format!(
                    "failed to {op} OKX {} ({}) after book gap",
                    self.category.as_str(),
                    lane.label()
                )
            })?;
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
        if new_config.ws_url != self.ws_url {
            crate::events::restart_required(
                "okx",
                crate::events::RestartSetting::Connection,
                "websocket URL",
            );
            return Ok(());
        }
        if new_config.book_channel != self.book_channel {
            crate::events::restart_required(
                "okx",
                crate::events::RestartSetting::Connection,
                "book channel",
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| {
                market.category == self.category && !self.markets.contains_key(&market.inst_id)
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
            crate::events::market_added("okx", Some(self.category.as_str()), &market.inst_id);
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
        fast_ws
            .send(Message::Text(
                json!({
                    "op": "subscribe",
                    "args": self.fast_subscription_args(&market.inst_id),
                })
                .to_string()
                .into(),
            ))
            .await
            .with_context(|| format!("failed to subscribe OKX {} (fast)", market.inst_id))?;
        if let Some(deep_ws) = deep_ws {
            deep_ws
                .send(Message::Text(
                    json!({
                        "op": "subscribe",
                        "args": self.deep_subscription_args(&market.inst_id),
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .with_context(|| format!("failed to subscribe OKX {} (deep)", market.inst_id))?;
        }
        Ok(())
    }

    fn add_market(&mut self, config: &Config, market: MarketConfig) -> Result<()> {
        let recording_start_ns = now_timestamp_ns()?;
        let book_state = BookState::for_channel(&self.book_channel);
        self.markets.insert(
            market.inst_id.clone(),
            MarketRuntime {
                config: market.clone(),
                live: LiveBatcher::new(
                    self.publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        okx::VENUE,
                        &market.instrument_symbol,
                        Some(market.category.as_str()),
                        &self.publisher_session_id,
                    ),
                ),
                writer: new_background(
                    self.schema,
                    config.avro_codec.codec(),
                    config.data_dir.clone(),
                    &market,
                    recording_start_ns,
                    config.segment_duration,
                )?,
                book_state,
                consecutive_gaps: 0,
            },
        );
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

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        if text == "pong" {
            return Ok(Handled::Control);
        }
        // Fast path: OKX data frames lead with `{"arg":{"channel":...`. Going
        // straight to the typed decoder avoids scanning the entire JSON payload
        // twice (once for WsRoute, once for WsBooksMessage/WsTradesMessage).
        if let Some(rest) = text.strip_prefix(r#"{"arg":{"channel":""#) {
            if rest.starts_with(r#"books""#)
                || rest.starts_with(r#"books5""#)
                || rest.starts_with(r#"bbo-tbt""#)
                || rest.starts_with(r#"books50-l2-tbt""#)
                || rest.starts_with(r#"books-l2-tbt""#)
            {
                return self.handle_books(text, received_timestamp_ns);
            }
            if rest.starts_with(r#"trades""#) {
                return self.handle_trades(text, received_timestamp_ns);
            }
        }
        // Fallback: route on a few fields read without building the message,
        // then decode the message straight from its text.
        let route: WsRoute =
            serde_json::from_str(text).with_context(|| format!("bad OKX message {text}"))?;
        if let Some(event) = route.event.and_then(raw_str) {
            if event == "error" {
                bail!("OKX websocket command failed: {text}");
            }
            return Ok(Handled::Control);
        }
        let Some(channel) = route
            .arg
            .and_then(|arg| serde_json::from_str::<WsRouteArg>(arg.get()).ok())
            .and_then(|arg| arg.channel)
            .and_then(raw_str)
        else {
            return Ok(Handled::Control);
        };
        if is_book_channel(&channel) {
            self.handle_books(text, received_timestamp_ns)
        } else {
            match &*channel {
                "trades" => self.handle_trades(text, received_timestamp_ns),
                _ => Ok(Handled::Control),
            }
        }
    }

    fn handle_books(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        let message: WsBooksMessage =
            serde_json::from_str(text).context("failed to decode OKX books message")?;
        let channel = message.arg.channel.as_str();
        let handled = Handled::batch_of(&message.data);
        for book in message.data {
            let inst_id = normalize_inst_id(&message.arg.inst_id);
            let Some(market) = self.markets.get_mut(&inst_id) else {
                continue;
            };
            let ts_ms = parse_i64_str(&book.timestamp_ms)?;
            let timestamp_ns = timestamp_ms_to_ns(VENUE, ts_ms)?;
            let source_sequence = json_i64(book.sequence_id.as_ref());
            let prev_sequence = json_i64(book.prev_sequence_id.as_ref());
            // Unlike trades, book snapshots and updates are not dropped as
            // older than the lookback: a consumer applies each update to the
            // book the records before it built.
            let mut source = Some(BookSource {
                source_channel: book_channel_name(channel),
                previous_final_update_id: prev_sequence,
                ..Default::default()
            });
            let (payload, event_source_sequence) = match market.book_state {
                BookState::Merged(ref mut merger) => {
                    let outcome = if channel == BBO_CHANNEL {
                        let best_bid = first_level_from_ws(book.bids, "book bid")?;
                        let best_ask = first_level_from_ws(book.asks, "book ask")?;
                        merger.apply_bbo_tbt(source_sequence, ts_ms, best_bid, best_ask)
                    } else {
                        let bids = levels_from_ws(book.bids, "book bid")?;
                        let asks = levels_from_ws(book.asks, "book ask")?;
                        match message.action.as_deref().unwrap_or("snapshot") {
                            "snapshot" => {
                                self.resubscribe_books.retain(|id| id != &inst_id);
                                merger.apply_books_snapshot(source_sequence, ts_ms, &bids, &asks)
                            }
                            "update" => {
                                let res = merger.apply_books_update(
                                    source_sequence,
                                    prev_sequence,
                                    ts_ms,
                                    &bids,
                                    &asks,
                                );
                                if merger.is_seeded() {
                                    market.consecutive_gaps = 0;
                                }
                                res
                            }
                            other => bail!("unsupported OKX book action {other}"),
                        }
                    };
                    match outcome {
                        MergeOutcome::None => continue,
                        MergeOutcome::Snapshot { bids, asks } => {
                            (OkxPayload::Snapshot { bids, asks }, source_sequence)
                        }
                        MergeOutcome::L2Update { changes } => {
                            (OkxPayload::L2Update { changes }, source_sequence)
                        }
                        MergeOutcome::SequenceGap { expected, got } => {
                            source = None;
                            market.consecutive_gaps += 1;
                            if market.consecutive_gaps >= MAX_CONSECUTIVE_GAPS {
                                bail!(
                                    "OKX {} {inst_id} {channel} hit {MAX_CONSECUTIVE_GAPS} consecutive sequence gaps (expected prevSeqId={expected}, got {got})",
                                    self.category.as_str()
                                );
                            }
                            crate::events::BookGap {
                                venue: "okx",
                                category: Some(self.category.as_str()),
                                symbol: Some(&inst_id),
                                channel: Some(channel),
                                expected: Some(expected),
                                got: Some(got),
                                gaps_in_a_row: Some(market.consecutive_gaps),
                                ..Default::default()
                            }
                            .log();
                            if !self.resubscribe_books.contains(&inst_id) {
                                self.resubscribe_books.push(inst_id.clone());
                            }
                            (
                                OkxPayload::Snapshot {
                                    bids: Vec::new(),
                                    asks: Vec::new(),
                                },
                                None,
                            )
                        }
                    }
                }
                BookState::Incremental(ref mut seq) => {
                    match message.action.as_deref().unwrap_or("snapshot") {
                        "snapshot" => {
                            self.resubscribe_books.retain(|id| id != &inst_id);
                            seq.on_snapshot(source_sequence);
                            (
                                payload_from_ws_book(book, Some("snapshot"))?,
                                source_sequence,
                            )
                        }
                        "update" => match seq.on_update(source_sequence, prev_sequence) {
                            SeqCheck::Ok => {
                                market.consecutive_gaps = 0;
                                if book.bids.is_empty() && book.asks.is_empty() {
                                    continue;
                                }
                                (payload_from_ws_book(book, Some("update"))?, source_sequence)
                            }
                            SeqCheck::DropUnseeded => continue,
                            SeqCheck::Gap { expected, got } => {
                                source = None;
                                market.consecutive_gaps += 1;
                                if market.consecutive_gaps >= MAX_CONSECUTIVE_GAPS {
                                    bail!(
                                        "OKX {} {inst_id} {channel} hit {MAX_CONSECUTIVE_GAPS} consecutive sequence gaps (expected prevSeqId={expected}, got {got})",
                                        self.category.as_str()
                                    );
                                }
                                crate::events::BookGap {
                                    venue: "okx",
                                    category: Some(self.category.as_str()),
                                    symbol: Some(&inst_id),
                                    channel: Some(channel),
                                    expected: Some(expected),
                                    got: Some(got),
                                    gaps_in_a_row: Some(market.consecutive_gaps),
                                    ..Default::default()
                                }
                                .log();
                                if !self.resubscribe_books.contains(&inst_id) {
                                    self.resubscribe_books.push(inst_id.clone());
                                }
                                (
                                    OkxPayload::Snapshot {
                                        bids: Vec::new(),
                                        asks: Vec::new(),
                                    },
                                    None,
                                )
                            }
                        },
                        other => bail!("unsupported OKX book action {other}"),
                    }
                }
                BookState::PassThrough { ref mut seeded } => {
                    *seeded = true;
                    (
                        payload_from_ws_book(book, message.action.as_deref())?,
                        source_sequence,
                    )
                }
            };
            market.append_event(OkxEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                inst_id,
                symbol: market.config.symbol.clone(),
                source_sequence: event_source_sequence,
                source,
                payload,
            })?;
        }
        Ok(handled)
    }

    fn handle_trades(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        let message: WsTradesMessage =
            serde_json::from_str(text).context("failed to decode OKX trades message")?;
        let handled = Handled::batch_of(&message.data);
        for trade in message.data {
            let inst_id = normalize_inst_id(&trade.inst_id);
            let Some(market) = self.markets.get_mut(&inst_id) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_str_to_ns(&trade.timestamp_ms)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            market.append_event(OkxEvent {
                timestamp_ns,
                received_timestamp_ns,
                category: self.category,
                inst_id,
                symbol: market.config.symbol.clone(),
                source_sequence: None,
                source: None,
                payload: OkxPayload::Trade {
                    side: side_from_okx_code(&trade.side)?,
                    price: parse_decimal_f64(VENUE, &trade.price, "trade price")?,
                    size: parse_decimal_f64(VENUE, &trade.size, "trade size")?,
                    trade_id: trade.trade_id,
                    extra: OkxTradeExtra {
                        count: trade.count.as_deref().map(parse_i64_str).transpose()?,
                        rpi: trade.source.map(|source| source == "1"),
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

/// Authenticate an OKX WebSocket connection before subscribing to VIP book
/// channels (`books50-l2-tbt`, `books-l2-tbt`).
async fn authenticate_websocket<S>(
    ws: &mut S,
    credentials: &okx::OkxCredentials,
    venue_label: &str,
) -> Result<()>
where
    S: Sink<Message, Error = WsError> + Stream<Item = Result<Message, WsError>> + Unpin,
{
    let login = credentials.ws_login_message(&okx::ws_timestamp_now());
    timeout(LOGIN_TIMEOUT, async {
        ws.send(Message::Text(login.to_string().into()))
            .await
            .with_context(|| format!("failed to send {venue_label} login"))?;
        while let Some(frame) = ws.next().await {
            match frame.with_context(|| format!("{venue_label} websocket error during login"))? {
                Message::Text(text) => {
                    if let Some(result) = parse_login_reply(&text, venue_label)? {
                        return result;
                    }
                }
                Message::Binary(bytes) => {
                    let text = std::str::from_utf8(&bytes)
                        .with_context(|| format!("{venue_label} login reply is not UTF-8"))?;
                    if let Some(result) = parse_login_reply(text, venue_label)? {
                        return result;
                    }
                }
                Message::Ping(payload) => {
                    ws.send(Message::Pong(payload)).await.with_context(|| {
                        format!("failed to send {venue_label} pong during login")
                    })?;
                }
                Message::Close(frame) => {
                    bail_lost!("{venue_label} websocket closed before login completed: {frame:?}");
                }
                Message::Pong(_) | Message::Frame(_) => {}
            }
        }
        bail_lost!("{venue_label} websocket closed before login completed");
    })
    .await
    .unwrap_or_else(|_| {
        bail_lost!(
            "{venue_label} websocket login timed out after {}s",
            LOGIN_TIMEOUT.as_secs()
        )
    })
}

/// Parse one text frame received while awaiting OKX's `login` reply.
/// Returns `Ok(None)` for benign frames (`"pong"`, `event: "notice"`) to keep waiting.
fn parse_login_reply(text: &str, venue_label: &str) -> Result<Option<Result<()>>> {
    if text == "pong" {
        return Ok(None);
    }
    let reply: JsonValue = serde_json::from_str(text)
        .with_context(|| format!("bad {venue_label} login reply: {text}"))?;
    match reply["event"].as_str() {
        Some("notice") => Ok(None),
        Some("login") => {
            if reply["code"].as_str() == Some("0") {
                Ok(Some(Ok(())))
            } else {
                Ok(Some(Err(anyhow!(
                    "{venue_label} websocket login failed: {text}"
                ))))
            }
        }
        Some("error") => Ok(Some(Err(anyhow!(
            "{venue_label} websocket login failed: {text}"
        )))),
        _ => Ok(Some(Err(anyhow!(
            "unexpected {venue_label} message during login: {text}"
        )))),
    }
}

enum BookState {
    /// `books`: arbitrates 10 ms `bbo-tbt` over 100 ms `books` and checks `prevSeqId`.
    Merged(OkxBookMerger),
    /// `books50-l2-tbt` / `books-l2-tbt`: 10 ms incremental depth with `prevSeqId` gap detection.
    Incremental(IncrementalBookSeq),
    /// `books5` / standalone `bbo-tbt`: snapshot-only channels, pass-through.
    PassThrough { seeded: bool },
}

impl BookState {
    fn for_channel(book_channel: &str) -> Self {
        match book_channel {
            DEFAULT_BOOK_CHANNEL => Self::Merged(OkxBookMerger::new()),
            "books50-l2-tbt" | "books-l2-tbt" => Self::Incremental(IncrementalBookSeq::default()),
            _ => Self::PassThrough { seeded: false },
        }
    }

    /// Whether consumers hold a book from this channel.
    fn is_seeded(&self) -> bool {
        match self {
            Self::Merged(merger) => merger.is_seeded(),
            Self::Incremental(seq) => seq.is_seeded(),
            Self::PassThrough { seeded } => *seeded,
        }
    }
}

struct MarketRuntime {
    config: MarketConfig,
    /// The live envelope the events of the current socket read gather in.
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    book_state: BookState,
    /// Consecutive `prevSeqId` gaps without an intervening contiguous update.
    consecutive_gaps: u32,
}

impl MarketRuntime {
    fn append_event(&mut self, event: OkxEvent) -> Result<()> {
        // Batch for the live stream first: it should not wait on the archive.
        let sequence_number = self.publish_live_event(&event);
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
    fn publish_live_event(&mut self, event: &OkxEvent) -> i64 {
        let venue_ts = crate::replay::venue_time(event.timestamp_ns, event.received_timestamp_ns);
        let updates = event.payload.live_updates_for(
            ArchivedTradeSide::Aggressor,
            self.live.instrument_id(),
            event.received_timestamp_ns,
            venue_ts,
        );
        self.live.add_with_book_source(
            event.timestamp_ns,
            event.received_timestamp_ns,
            event.source_sequence,
            updates,
            event.source,
        )
    }
}

#[derive(Clone)]
struct Config {
    ws_url: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    book_channel: String,
    /// Credentials for WebSocket `login` when `book_channel` requires VIP auth
    /// (`books50-l2-tbt` or `books-l2-tbt`).
    credentials: Option<okx::OkxCredentials>,
    /// The one category this process records (`OKX_CATEGORY`), or every
    /// category when unset. Production runs one process per category, so a
    /// connection lost in one cannot hide behind the other keeping the process
    /// alive.
    category: Option<OkxCategory>,
    markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every instrument its
    /// recorded instruments file lists, looked up on the instruments API. The
    /// config watcher re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let category = env_var_any(&["OKX_CATEGORY"])
            .map(|value| OkxCategory::parse(&value))
            .transpose()?;
        let recorded = recorded_markets(category)?;
        let ws_url =
            env_var_any(&["OKX_WS_URL", "WS_URL"]).unwrap_or_else(|| DEFAULT_WS_URL.to_string());
        let rest_url =
            env_var_any(&["OKX_REST_URL"]).unwrap_or_else(|| okx::DEFAULT_REST_URL.to_string());
        let market_data_root = market_data_root_env();
        let data_dir = market_data_root.join(OKX_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let initial_lookback = initial_lookback_env()?;
        let book_channel = env_var_any(&["OKX_BOOK_CHANNEL", "BOOK_CHANNEL"])
            .map(|value| parse_book_channel(&value))
            .transpose()?
            .unwrap_or_else(|| DEFAULT_BOOK_CHANNEL.to_string());
        let credentials = if channel_requires_login(&book_channel) {
            Some(load_ws_credentials(&book_channel)?)
        } else {
            None
        };
        let http = rest_client("the OKX REST client")?;
        let definitions = okx::fetch_definitions(&http, &rest_url, &recorded)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded OKX instruments")?;
        check_contract_values(
            crate::instrument_metadata::InstrumentMetadataCatalog::configured()?,
            &definitions,
        )?;
        let markets = definitions
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            book_channel,
            credentials,
            category,
            markets,
        })
    }
}

fn channel_requires_login(channel: &str) -> bool {
    matches!(channel, "books50-l2-tbt" | "books-l2-tbt")
}

fn load_ws_credentials(book_channel: &str) -> Result<okx::OkxCredentials> {
    let required = |var: &str| {
        env_var_any(&[var])
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "OKX_BOOK_CHANNEL={book_channel} requires OKX_API_KEY, OKX_API_SECRET, and OKX_API_PASSPHRASE (missing {var})"
                )
            })
    };
    Ok(okx::OkxCredentials {
        api_key: required("OKX_API_KEY")?,
        secret_key: required("OKX_API_SECRET")?,
        passphrase: required("OKX_API_PASSPHRASE")?,
        simulated: false,
    })
}

/// Refuse a swap whose contract value `instrument-metadata.json` lacks or
/// contradicts. Replay and live consumers scale a swap's sizes by that entry
/// alone, so recording one without it would publish sizes no consumer can
/// read, or reads wrongly.
fn check_contract_values(
    catalog: &crate::instrument_metadata::InstrumentMetadataCatalog,
    definitions: &[okx::MarketDefinition],
) -> Result<()> {
    for definition in definitions {
        if definition.contract_value.is_some() {
            let contract_value = definition
                .quantity_multiplier()
                .map_err(|error| anyhow!(error))?;
            catalog.check_contract_multiplier(&definition.instrument, contract_value)?;
        }
    }
    Ok(())
}

/// The entries of the recorded instruments file: OKX instrument IDs, each
/// once, all of `category` when this process records only one.
fn recorded_markets(category: Option<OkxCategory>) -> Result<Vec<okx::MarketId>> {
    let mut markets: Vec<okx::MarketId> = Vec::new();
    for market in load_recorded::<okx::MarketId>()? {
        let inst_id = &market.inst_id;
        ensure!(
            !inst_id.is_empty() && inst_id.trim() == inst_id,
            "invalid OKX instrument ID {inst_id:?}"
        );
        ensure!(
            !markets.contains(&market),
            "OKX instrument {inst_id} is listed twice"
        );
        let kind = OkxCategory::of(okx::MarketKind::of(inst_id));
        if let Some(category) = category {
            ensure!(
                kind == category,
                "OKX_CATEGORY={} records no {} instrument {inst_id}; list it in the {} unit's \
                 recorded instruments",
                category.as_str(),
                kind.as_str(),
                kind.as_str()
            );
        }
        markets.push(market);
    }
    Ok(markets)
}

#[derive(Clone)]
struct MarketConfig {
    category: OkxCategory,
    inst_id: String,
    /// Base and quote, as the archived `symbol` field holds them: `MONUSDT`
    /// for `MON-USDT-SWAP`.
    symbol: String,
    /// The part of the instrument ID after the dot: `MONUSDTP`.
    instrument_symbol: String,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: okx::MarketDefinition) -> Result<Self> {
        Ok(Self {
            category: OkxCategory::of(definition.kind),
            inst_id: definition.inst_id.clone(),
            symbol: format!("{}{}", definition.base, definition.quote),
            instrument_symbol: definition.instrument_symbol().to_owned(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode an OKX market definition")?,
        })
    }
}

fn parse_book_channel(value: &str) -> Result<String> {
    let channel = value.trim();
    if is_book_channel(channel) {
        Ok(channel.to_string())
    } else {
        bail!("unsupported OKX book channel {value}");
    }
}

fn book_channel_name(channel: &str) -> Option<&'static str> {
    [
        "books",
        "books5",
        "bbo-tbt",
        "books50-l2-tbt",
        "books-l2-tbt",
    ]
    .into_iter()
    .find(|name| *name == channel)
}

fn is_book_channel(channel: &str) -> bool {
    book_channel_name(channel).is_some()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum OkxCategory {
    Spot,
    Swap,
}

impl OkxCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "swap" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => Ok(Self::Swap),
            other => bail!("unsupported OKX category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Swap => "swap",
        }
    }

    fn of(kind: okx::MarketKind) -> Self {
        match kind {
            okx::MarketKind::Spot => Self::Spot,
            okx::MarketKind::Perp => Self::Swap,
        }
    }
}

#[derive(Clone)]
struct OkxEvent {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    category: OkxCategory,
    inst_id: String,
    symbol: String,
    source_sequence: Option<i64>,
    source: Option<BookSource>,
    payload: OkxPayload,
}

impl OkxEvent {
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
                "previousFinalUpdateId".to_string(),
                optional_long_value(self.source.and_then(|s| s.previous_final_update_id)),
            ),
            (
                "sourceChannel".to_string(),
                crate::recorder_common::optional_string_value(
                    self.source
                        .and_then(|s| s.source_channel)
                        .map(str::to_owned),
                ),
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
            ("instId".to_string(), Value::String(self.inst_id)),
            ("symbol".to_string(), Value::String(self.symbol)),
            ("payload".to_string(), payload),
        ])
    }
}

type OkxPayload = LevelPayload<OkxTradeExtra>;

#[derive(Clone)]
struct OkxTradeExtra {
    count: Option<i64>,
    rpi: Option<bool>,
}

impl TradeExtra for OkxTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            ("count".to_string(), optional_long_value(self.count)),
            ("rpi".to_string(), optional_bool_value(self.rpi)),
        ]
    }

    fn live_public_trade(
        &self,
        trade: monte_feed::TradeUpdate,
    ) -> Option<monte_feed::PublicTradeUpdate> {
        Some(monte_feed::PublicTradeUpdate::Okx(
            monte_feed::OkxTradeUpdate {
                trade_update: trade,
                count: self.count.and_then(|c| u32::try_from(c).ok()),
                rpi: self.rpi,
            },
        ))
    }
}

#[derive(Deserialize)]
struct WsArg {
    #[allow(dead_code)]
    channel: String,
    #[serde(rename = "instId")]
    inst_id: String,
}

/// The fields a message is routed on, each `Some` when present.
#[derive(Deserialize)]
struct WsRoute<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    event: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    arg: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsRouteArg<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    channel: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsBooksMessage<'a> {
    arg: WsArg,
    #[serde(default)]
    action: Option<String>,
    #[serde(default, borrow)]
    data: Vec<WsBook<'a>>,
}

#[derive(Deserialize)]
struct WsBook<'a> {
    #[serde(rename = "ts")]
    timestamp_ms: String,
    #[serde(rename = "seqId", default)]
    sequence_id: Option<JsonValue>,
    #[serde(rename = "prevSeqId", default)]
    prev_sequence_id: Option<JsonValue>,
    #[serde(default, borrow)]
    bids: Vec<WsLevel<'a>>,
    #[serde(default, borrow)]
    asks: Vec<WsLevel<'a>>,
}

#[derive(Deserialize)]
struct WsTradesMessage {
    #[allow(dead_code)]
    arg: WsArg,
    #[serde(default)]
    data: Vec<WsTrade>,
}

#[derive(Deserialize)]
struct WsTrade {
    #[serde(rename = "instId")]
    inst_id: String,
    #[serde(rename = "tradeId")]
    trade_id: String,
    #[serde(rename = "px")]
    price: String,
    #[serde(rename = "sz")]
    size: String,
    side: String,
    #[serde(rename = "ts")]
    timestamp_ms: String,
    #[serde(default)]
    count: Option<String>,
    #[serde(default)]
    source: Option<String>,
}

/// One background rotating writer for a OKX market.
fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    RotatingAvroWriter::spawn(
        "okx-avro-writer",
        RotatingWriterSpec {
            schema,
            codec,
            dataset_dir: data_dir.join(market.category.as_str()).join("events"),
            market_dir: market.inst_id.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "okx".to_string()),
                ("category".to_string(), market.category.as_str().to_string()),
                ("inst_id".to_string(), market.inst_id.clone()),
                ("symbol".to_string(), market.symbol.clone()),
                (
                    "instrument".to_string(),
                    format!("{}.{}", okx::VENUE, market.instrument_symbol),
                ),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration,
            label: "OKX",
        },
    )
}

fn parse_ws_level(level: WsLevel<'_>, field: &str) -> Result<Level> {
    let price = level
        .price
        .ok_or_else(|| anyhow!("OKX {field} missing price"))?;
    let size = level
        .size
        .ok_or_else(|| anyhow!("OKX {field} missing size"))?;
    Ok(Level {
        price: parse_decimal_f64(VENUE, &price, field)?,
        size: parse_decimal_f64(VENUE, &size, field)?,
    })
}

fn first_level_from_ws(values: Vec<WsLevel<'_>>, field: &str) -> Result<Option<Level>> {
    values
        .into_iter()
        .next()
        .map(|level| parse_ws_level(level, field))
        .transpose()
}

fn levels_from_ws(values: Vec<WsLevel<'_>>, field: &str) -> Result<Vec<Level>> {
    values
        .into_iter()
        .map(|level| parse_ws_level(level, field))
        .collect()
}

fn payload_from_ws_book(book: WsBook<'_>, action: Option<&str>) -> Result<OkxPayload> {
    match action.unwrap_or("snapshot") {
        "snapshot" => Ok(OkxPayload::Snapshot {
            bids: levels_from_ws(book.bids, "book bid")?,
            asks: levels_from_ws(book.asks, "book ask")?,
        }),
        "update" => Ok(OkxPayload::L2Update {
            changes: level_changes_from_ws(book.bids, book.asks)?,
        }),
        other => bail!("unsupported OKX book action {other}"),
    }
}

fn level_changes_from_ws(
    bids: Vec<WsLevel<'_>>,
    asks: Vec<WsLevel<'_>>,
) -> Result<Vec<LevelChange>> {
    let mut changes = Vec::with_capacity(bids.len() + asks.len());
    for level in levels_from_ws(bids, "book bid")? {
        changes.push(LevelChange {
            side: Side::Buy,
            price: level.price,
            size: level.size,
        });
    }
    for level in levels_from_ws(asks, "book ask")? {
        changes.push(LevelChange {
            side: Side::Sell,
            price: level.price,
            size: level.size,
        });
    }
    Ok(changes)
}

fn side_from_okx_code(value: &str) -> Result<Side> {
    match value {
        "buy" | "Buy" => Ok(Side::Buy),
        "sell" | "Sell" => Ok(Side::Sell),
        other => bail!("unsupported OKX side {other}"),
    }
}

fn parse_i64_str(value: &str) -> Result<i64> {
    value
        .parse::<i64>()
        .with_context(|| format!("invalid OKX integer: {value}"))
}

fn json_i64(value: Option<&JsonValue>) -> Option<i64> {
    match value {
        Some(JsonValue::Number(number)) => number.as_i64(),
        Some(JsonValue::String(value)) => value.parse::<i64>().ok(),
        _ => None,
    }
}

fn timestamp_ms_str_to_ns(value: &str) -> Result<i64> {
    timestamp_ms_to_ns(VENUE, parse_i64_str(value)?)
}

fn normalize_inst_id(value: &str) -> String {
    value.trim().replace('_', "-").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recorder_common::WsStr;

    fn ws_book<'a>(bids: Vec<Vec<&'a str>>, asks: Vec<Vec<&'a str>>) -> WsBook<'a> {
        let level = |level: Vec<&'a str>| {
            let mut entries = level.into_iter().map(|entry| WsStr(entry.into()));
            WsLevel {
                price: entries.next(),
                size: entries.next(),
            }
        };
        WsBook {
            timestamp_ms: "1782694863000".to_string(),
            sequence_id: Some(json!(12345)),
            prev_sequence_id: None,
            bids: bids.into_iter().map(level).collect(),
            asks: asks.into_iter().map(level).collect(),
        }
    }

    #[test]
    fn default_ws_url_uses_port_443_without_deprecated_8443() {
        assert_eq!(DEFAULT_WS_URL, "wss://ws.okx.com/ws/v5/public");
        assert!(!DEFAULT_WS_URL.contains(":8443"));
    }

    #[test]
    fn okx_book_channel_validation_accepts_supported_depth_channels() {
        for channel in [
            "books",
            "books5",
            "bbo-tbt",
            "books50-l2-tbt",
            "books-l2-tbt",
        ] {
            assert_eq!(parse_book_channel(channel).unwrap(), channel);
            assert!(is_book_channel(channel));
        }
        assert!(parse_book_channel("trades").is_err());
        assert!(channel_requires_login("books50-l2-tbt"));
        assert!(channel_requires_login("books-l2-tbt"));
        assert!(!channel_requires_login("books"));
        assert!(!channel_requires_login("books5"));
        assert!(!channel_requires_login("bbo-tbt"));
    }

    #[test]
    fn okx_snapshot_book_action_parses_full_book_snapshot() {
        let payload = payload_from_ws_book(
            ws_book(vec![vec!["100.0", "2.5"]], vec![vec!["101.0", "3.5"]]),
            Some("snapshot"),
        )
        .unwrap();

        match payload {
            OkxPayload::Snapshot { bids, asks } => {
                assert_eq!(bids.len(), 1);
                assert_eq!(asks.len(), 1);
                assert_eq!(bids[0].price, 100.0);
                assert_eq!(bids[0].size, 2.5);
                assert_eq!(asks[0].price, 101.0);
                assert_eq!(asks[0].size, 3.5);
            }
            _ => panic!("expected snapshot payload"),
        }
    }

    #[test]
    fn okx_update_book_action_parses_absolute_level_changes() {
        let payload = payload_from_ws_book(
            ws_book(
                vec![vec!["100.0", "2.5"]],
                vec![vec!["101.0", "0"], vec!["102.0", "4.0"]],
            ),
            Some("update"),
        )
        .unwrap();

        match payload {
            OkxPayload::L2Update { changes } => {
                assert_eq!(changes.len(), 3);
                assert_eq!(changes[0].side, Side::Buy);
                assert_eq!(changes[0].price, 100.0);
                assert_eq!(changes[0].size, 2.5);
                assert_eq!(changes[1].side, Side::Sell);
                assert_eq!(changes[1].price, 101.0);
                assert_eq!(changes[1].size, 0.0);
                assert_eq!(changes[2].side, Side::Sell);
                assert_eq!(changes[2].price, 102.0);
                assert_eq!(changes[2].size, 4.0);
            }
            _ => panic!("expected l2 update payload"),
        }
    }

    #[test]
    fn okx_l2_update_serializes_to_l2_avro_branch() {
        let event = OkxEvent {
            timestamp_ns: 1782694863000000000,
            received_timestamp_ns: 1782694863001000000,
            category: OkxCategory::Swap,
            inst_id: "MON-USDT-SWAP".to_string(),
            symbol: "MONUSDT".to_string(),
            source_sequence: Some(12345),
            source: None,
            payload: OkxPayload::L2Update {
                changes: vec![LevelChange {
                    side: Side::Sell,
                    price: 101.0,
                    size: 0.0,
                }],
            },
        };

        let value = event.to_avro(7);
        let Value::Record(fields) = value else {
            panic!("expected event record");
        };
        assert_eq!(
            fields
                .iter()
                .find(|(name, _)| name == "eventType")
                .unwrap()
                .1,
            Value::Enum(2, "L2Update".to_string())
        );
        let payload = fields.iter().find(|(name, _)| name == "payload").unwrap();
        match &payload.1 {
            Value::Union(index, inner) => {
                assert_eq!(*index, 1);
                let Value::Record(payload_fields) = inner.as_ref() else {
                    panic!("expected l2 payload record");
                };
                let changes = payload_fields
                    .iter()
                    .find(|(name, _)| name == "changes")
                    .unwrap();
                let Value::Array(changes) = &changes.1 else {
                    panic!("expected changes array");
                };
                assert_eq!(changes.len(), 1);
            }
            _ => panic!("expected l2 payload union"),
        }
    }

    fn sample_events() -> Vec<OkxEvent> {
        vec![
            OkxEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: OkxCategory::Swap,
                inst_id: "MON-USDT-SWAP".to_string(),
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                source: None,
                payload: OkxPayload::Snapshot {
                    bids: crate::test_env::sample_levels(),
                    asks: crate::test_env::sample_levels(),
                },
            },
            OkxEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: OkxCategory::Swap,
                inst_id: "MON-USDT-SWAP".to_string(),
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                source: None,
                payload: OkxPayload::L2Update {
                    changes: crate::test_env::sample_level_changes(),
                },
            },
            OkxEvent {
                timestamp_ns: 1_000,
                received_timestamp_ns: 2_000,
                category: OkxCategory::Swap,
                inst_id: "MON-USDT-SWAP".to_string(),
                symbol: "MONUSDT".to_string(),
                source_sequence: Some(42),
                source: None,
                payload: OkxPayload::Trade {
                    side: Side::Sell,
                    price: 100.5,
                    size: 1.5,
                    trade_id: "t1".to_string(),
                    extra: OkxTradeExtra {
                        count: Some(3),
                        rpi: None,
                    },
                },
            },
        ]
    }

    #[test]
    fn recorded_events_match_the_schema() {
        crate::test_env::assert_event_schema(
            include_str!("../schemas/okx_market_event.avsc"),
            sample_events(),
            OkxEvent::to_avro,
        );
    }

    #[test]
    fn parse_login_reply_handles_all_frame_types() {
        assert!(parse_login_reply("pong", "OKX spot").unwrap().is_none());
        assert!(
            parse_login_reply(
                r#"{"event":"notice","code":"64008","msg":"upgrade"}"#,
                "OKX spot"
            )
            .unwrap()
            .is_none()
        );
        assert!(
            parse_login_reply(r#"{"event":"login","code":"0","msg":""}"#, "OKX spot")
                .unwrap()
                .unwrap()
                .is_ok()
        );
        assert!(
            parse_login_reply(
                r#"{"event":"login","code":"60009","msg":"Login failed"}"#,
                "OKX spot"
            )
            .unwrap()
            .unwrap()
            .is_err()
        );
        assert!(
            parse_login_reply(
                r#"{"event":"error","code":"60009","msg":"Login failed"}"#,
                "OKX spot"
            )
            .unwrap()
            .unwrap()
            .is_err()
        );
        assert!(
            parse_login_reply(r#"{"event":"subscribe","arg":{}}"#, "OKX spot")
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(parse_login_reply("{not json", "OKX spot").is_err());
    }
}

#[cfg(test)]
#[path = "okx_recorder_tests.rs"]
mod recorder_tests;

#[cfg(test)]
#[path = "okx_latency_bench.rs"]
mod latency_bench;
