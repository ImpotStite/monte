//! Shared sequenced-OBU category recorder for venues whose public venue
//! streams pair a sequenced order-book channel (full images or incremental diffs
//! with first/last sequence bounds) with a public trades channel on one
//! WebSocket per market category (EdgeX, Gate, KuCoin and Ondo). Gum, whose full
//! images carry no sequence, shares it too.
//!
//! Each venue implements [`SequencedObuVenue`] to supply its config loader,
//! wire parser, subscribe/resubscribe frames, and heartbeat ping frame. This
//! module owns the category connection loop, `MergedBook` multi-depth
//! arbitration and gap detection, empty-snapshot unseed markers, minute book
//! images, hot-add config refresh, NATS live batching, and rotating Avro
//! archival.

use crate::background_avro_writer::{BackgroundAvroWriter, WriterQueue};
use crate::config_refresh::{ConfigRefresh, recv_refresh, spawn_config_watcher};
use crate::events::{BookLoss, RestartSetting};
use crate::instrument_metadata::InstrumentMetadataCatalog;
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, BookSource, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::local_book::{PrevSequenceCheck, SequenceCheck};
use crate::merged_book::{DepthSpec, MergedBook, MergedUpdate};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    AvroCodecChoice, IMAGE_TICK, env_var_any, initial_lookback_env, market_data_root_env,
    next_image_ns, now_timestamp_ns, optional_long_value, parse_segment_duration_env,
    periodic_images_enabled, run_seconds_env,
};
use crate::recorder_output;
use crate::recorder_websocket::{
    Connection, Handled, RateLimited, ReadyFrames, Session, bail_lost, connect_websocket,
    record_connections,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use crate::windowed_book::{WindowedBook, WindowedKind, WindowedStep, WindowedUpdate};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use monte_core::Side;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::pin::Pin;
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// Lose the connection if no WebSocket frame arrives within ~3x the ping
/// cadence: it is silently half-open.
const SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 60 });
/// Consecutive OBU sequence gaps on one market before exiting with an error
/// rather than resubscribing forever.
const MAX_CONSECUTIVE_GAPS: u32 = 3;

/// The span [`SequencedObuVenue::MESSAGES_PER_MINUTE`] counts over.
const MESSAGE_WINDOW: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 60 });

pub(crate) type ObuPayload = LevelPayload<()>;

#[derive(Clone, Debug)]
pub(crate) struct MarketConfig {
    pub(crate) category: &'static str,
    /// Native venue symbol/pair, e.g. `BTC_USDT` or `XBTUSDTM`.
    pub(crate) pair: String,
    /// Normalized instrument symbol after `<VENUE>.`, e.g. `BTCUSDT` or `BTCUSDTP`.
    pub(crate) instrument_symbol: String,
    /// Full instrument ID, e.g. `GATE.BTCUSDT` or `KUCOIN.BTCUSDTP`.
    pub(crate) instrument: String,
    /// Serialized venue `MarketDefinition` written into each segment's Avro header.
    pub(crate) definition_json: String,
}

#[derive(Clone, Debug)]
pub(crate) struct ObuConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) spot_ws_url: String,
    pub(crate) perp_ws_url: String,
    pub(crate) obu_depth: String,
    /// Optional fast snapshot-only OBU depth (e.g. KuCoin `"1"` for BBO)
    /// arbitrated over `obu_depth` by sequence number.
    pub(crate) fast_obu_depth: Option<String>,
    pub(crate) run_seconds: Option<Duration>,
    pub(crate) segment_duration: Option<Duration>,
    pub(crate) initial_lookback: Duration,
    pub(crate) avro_codec: AvroCodecChoice,
    pub(crate) category: Option<&'static str>,
    pub(crate) markets: Vec<MarketConfig>,
}

impl ObuConfig {
    pub(crate) fn ws_url_for(&self, category: &str) -> &str {
        match category {
            "spot" => &self.spot_ws_url,
            _ => &self.perp_ws_url,
        }
    }
}

/// Shared environment settings parsed identically by every sequenced-OBU
/// recorder before venue-specific REST market resolution.
pub(crate) struct CommonObuEnv {
    pub(crate) data_dir: PathBuf,
    pub(crate) spot_ws_url: String,
    pub(crate) perp_ws_url: String,
    pub(crate) rest_url: String,
    pub(crate) run_seconds: Option<Duration>,
    pub(crate) segment_duration: Option<Duration>,
    pub(crate) initial_lookback: Duration,
    pub(crate) avro_codec: AvroCodecChoice,
}

impl CommonObuEnv {
    pub(crate) fn from_env(
        data_dir_name: &str,
        spot_ws_envs: &[&str],
        default_spot_ws_url: &str,
        perp_ws_envs: &[&str],
        default_perp_ws_url: &str,
        rest_url_env: &str,
        default_rest_url: &str,
    ) -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(data_dir_name);
        let spot_ws_url =
            env_var_any(spot_ws_envs).unwrap_or_else(|| default_spot_ws_url.to_string());
        let perp_ws_url =
            env_var_any(perp_ws_envs).unwrap_or_else(|| default_perp_ws_url.to_string());
        let rest_url = env_var_any(&[rest_url_env]).unwrap_or_else(|| default_rest_url.to_string());
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let initial_lookback = initial_lookback_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        Ok(Self {
            data_dir,
            spot_ws_url,
            perp_ws_url,
            rest_url,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
        })
    }

    pub(crate) fn into_config(
        self,
        obu_depth: String,
        fast_obu_depth: Option<String>,
        category: Option<&'static str>,
        markets: Vec<MarketConfig>,
    ) -> ObuConfig {
        ObuConfig {
            data_dir: self.data_dir,
            spot_ws_url: self.spot_ws_url,
            perp_ws_url: self.perp_ws_url,
            obu_depth,
            fast_obu_depth,
            run_seconds: self.run_seconds,
            segment_duration: self.segment_duration,
            initial_lookback: self.initial_lookback,
            avro_codec: self.avro_codec,
            category,
            markets,
        }
    }
}

/// Verify that every contract-sized perpetual has a matching entry in
/// `instrument-metadata.json` before starting the recorder.
pub(crate) fn check_contract_multipliers(
    venue_label: &str,
    field_name: &str,
    perps: &[(&str, f64)],
) -> Result<()> {
    if perps.is_empty() {
        return Ok(());
    }
    let metadata = InstrumentMetadataCatalog::configured().with_context(|| {
        format!("failed to load instrument metadata for {venue_label} perpetuals")
    })?;
    for &(instrument, multiplier) in perps {
        metadata
            .check_contract_multiplier(instrument, multiplier)
            .with_context(|| {
                format!(
                    "{venue_label} perpetual {instrument} ({field_name}={multiplier}) is missing \
                     or mismatched in instrument-metadata.json"
                )
            })?;
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
pub(crate) enum ParsedMessage<E = ()> {
    /// Optional welcome handshake carrying a venue-recommended ping interval in ms.
    Welcome { ping_interval_ms: Option<u64> },
    /// Subscription acknowledgement, pong, or other control frame with no market data.
    Control,
    /// Application heartbeat with the encoded reply the venue expects.
    Ping(String),
    /// Venue reported an error on a request (e.g. invalid symbol or channel).
    Error(String),
    /// An OBU book snapshot (`full == true`) or incremental diff (`full == false`).
    Obu(ObuUpdate),
    /// Full image with the venue's cache age at send time, when supplied.
    CachedImage(ObuUpdate, Option<i64>),
    /// One or more public trades.
    Trades(Vec<ParsedTrade<E>>),
    /// A message of a [`SequencedObuVenue::WINDOWED`] venue's book.
    Windowed(WindowedUpdate),
}

#[derive(Debug, PartialEq)]
pub(crate) struct ObuUpdate {
    pub(crate) pair: String,
    /// Logical depth of this OBU channel (`1`, `50`, `400`, `500`, etc.).
    pub(crate) depth: u16,
    /// `true` for the sequenced incremental channel, `false` for snapshot-only
    /// fast channels (e.g. KuCoin `dp="1"`).
    pub(crate) incremental: bool,
    pub(crate) full: bool,
    /// The original field, before any fallback used for continuity checks.
    pub(crate) first_update_id: Option<i64>,
    pub(crate) first_seq: i64,
    pub(crate) last_seq: i64,
    pub(crate) timestamp_ns: i64,
    pub(crate) event_timestamp_ns: Option<i64>,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
}

impl ObuUpdate {
    pub(crate) fn into_changes(self) -> Vec<LevelChange> {
        let mut changes = Vec::with_capacity(self.bids.len() + self.asks.len());
        for level in self.bids {
            changes.push(LevelChange {
                side: Side::Buy,
                price: level.price,
                size: level.size,
            });
        }
        for level in self.asks {
            changes.push(LevelChange {
                side: Side::Sell,
                price: level.price,
                size: level.size,
            });
        }
        changes
    }
}

#[derive(Debug, PartialEq)]
pub(crate) struct ParsedTrade<E = ()> {
    pub(crate) pair: String,
    pub(crate) side: Side,
    pub(crate) price: f64,
    pub(crate) size: f64,
    pub(crate) trade_id: String,
    pub(crate) source_sequence: Option<i64>,
    pub(crate) timestamp_ns: i64,
    pub(crate) event_timestamp_ns: Option<i64>,
    /// The venue's own trade fields, archived after `tradeId`.
    pub(crate) extra: E,
}

pub(crate) trait SequencedObuVenue: Send + Sync + 'static {
    /// Full images on every update need neither a merged book nor synthetic images.
    const IMAGES_ONLY: bool = false;
    /// Check exact predecessor linkage (`prev_seq == last_seq`, e.g. Bullet `pu`/`u`)
    /// instead of range overlap (`first_seq <= last_seq + 1`). When `true`,
    /// `ObuUpdate::first_seq` carries the predecessor update ID.
    const CHECK_PREV_SEQUENCE: bool = false;
    const RECORD_FIRST_UPDATE_ID: bool = false;
    /// The delta channel shows only a top-N window and its snapshot can lag it,
    /// so [`WindowedBook`] seeds and refills the book from a second channel of
    /// periodic images, turned on and off with [`Self::image_message`]. Archives
    /// its exchange-wide sequence as `globalSequence`.
    const WINDOWED: bool = false;
    /// Write an empty snapshot ahead of a market's first row when that row is
    /// a trade, so the trade never applies to a previous process's book.
    const CLEAR_BOOK_BEFORE_FIRST_TRADE: bool = false;
    /// One sequence number per message, per market, on the trade channel.
    const SEQUENCED_TRADE_BATCHES: bool = false;
    const LABEL: &'static str;
    const VENUE_ID: &'static str;
    const EXCHANGE_KEY: &'static str;
    const WRITER_THREAD_NAME: &'static str;
    const PUBLISHER_NAME: &'static str;
    const AVRO_SCHEMA: &'static str;
    const DEFAULT_HEARTBEAT_PERIOD: Duration;
    /// Some feeds timestamp only trades. Use receive time on untimed books.
    const BOOK_HAS_TIMESTAMP: bool = true;
    /// Whether book messages carry a sequence number to archive. Only a venue
    /// with [`Self::IMAGES_ONLY`] can do without one: diffs need it to chain.
    const BOOK_HAS_SEQUENCE: bool = true;
    /// The venue numbers book messages only by time, which could repeat or step
    /// back. Apply such a delta in arrival order, as `last sequence + 1`,
    /// instead of dropping it as stale.
    const BOOK_SEQUENCE_IS_TIME: bool = false;
    /// Change-only streams may legitimately go quiet. Alert once per quiet spell.
    const BOOK_SILENCE_WARNING: Option<Duration> = None;
    /// Only apply the initial lookback to venues that can send historical prints.
    const FILTER_SUBSCRIPTION_HISTORY: bool = true;
    /// The most markets one connection's subscription limit has room for.
    /// Checked here when a refresh adds markets, and by [`Self::load_config`]
    /// for the config alone.
    const MAX_MARKETS: usize = usize::MAX;
    /// The most messages to send in any minute, across connections. Image
    /// requests wait for room, and so does a reconnect. Pings and hot-added
    /// markets count but never wait, so leave them room below the venue's limit.
    const MESSAGES_PER_MINUTE: usize = usize::MAX;
    const FIRST_SEQ_LABEL: &'static str;
    const LAST_SEQ_LABEL: &'static str;
    /// The venue's own trade fields; its schema's `TradePayload` must list
    /// exactly the fields this writes.
    type TradeExtra: TradeExtra + Send + Sync + 'static;

    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>>;
    fn parse_message(text: &str) -> Result<ParsedMessage<Self::TradeExtra>>;
    fn parse_binary(_category: &str, bytes: &[u8]) -> Result<ParsedMessage<Self::TradeExtra>> {
        let text = std::str::from_utf8(bytes)
            .with_context(|| format!("{} websocket binary message is not UTF-8", Self::LABEL))?;
        Self::parse_message(text)
    }
    /// Logical depth (levels per side) for a configured OBU depth string.
    fn depth_levels(obu_depth: &str) -> u16;
    fn subscribe_messages(
        category: &str,
        obu_depth: &str,
        fast_obu_depth: Option<&str>,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<serde_json::Value>;
    fn resubscribe_obu_messages(
        category: &str,
        obu_depth: &str,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<serde_json::Value>;
    fn ping_message(category: &str, next_req_id: &mut u64) -> serde_json::Value;
    /// Whether an error message says the venue's message rate limit is used up.
    fn is_rate_limit(_error: &str) -> bool {
        false
    }
    /// Start or stop a [`Self::WINDOWED`] venue's periodic images of `pair`.
    fn image_message(_pair: &str, _obu_depth: &str, _on: bool) -> serde_json::Value {
        unreachable!("{} has no image channel to toggle", Self::LABEL)
    }
}

pub(crate) async fn run_from_env<V: SequencedObuVenue>() -> Result<()> {
    dotenv().ok();

    let config = V::load_config().await?;
    match config.category {
        Some(category) => crate::archive_lock::claim_category(&config.data_dir, category)?,
        None => crate::archive_lock::claim(&config.data_dir)?,
    }
    let schema = Box::leak(Box::new(
        Schema::parse_str(V::AVRO_SCHEMA)
            .with_context(|| format!("failed to parse {} Avro schema", V::LABEL))?,
    ));
    let apps = CategoryApp::<V>::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

pub(crate) struct CategoryApp<V: SequencedObuVenue> {
    category: &'static str,
    ws_url: String,
    obu_depth: String,
    fast_obu_depth: Option<String>,
    depth_specs: Vec<DepthSpec>,
    data_dir: PathBuf,
    avro_codec: Codec,
    segment_duration: Option<Duration>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    resubscribe: Vec<String>,
    /// Image channels to start (`true`) or stop, oldest request first.
    image_requests: VecDeque<(String, bool)>,
    /// When each message of the last [`MESSAGE_WINDOW`] was sent, if the venue
    /// limits them.
    sent: VecDeque<Instant>,
    next_request_id: u64,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    _venue: PhantomData<V>,
}

impl<V: SequencedObuVenue> CategoryApp<V> {
    fn build_depth_specs(obu_depth: &str, fast_obu_depth: Option<&str>) -> Vec<DepthSpec> {
        let mut specs = Vec::with_capacity(2);
        if let Some(fast) = fast_obu_depth {
            specs.push(DepthSpec {
                depth: V::depth_levels(fast),
                incremental: false,
            });
        }
        specs.push(DepthSpec {
            depth: V::depth_levels(obu_depth),
            incremental: true,
        });
        specs
    }

    pub(crate) fn from_config(config: ObuConfig, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env(V::PUBLISHER_NAME);
        let publisher_session_id = new_publisher_session_id(V::EXCHANGE_KEY);
        let depth_specs =
            Self::build_depth_specs(&config.obu_depth, config.fast_obu_depth.as_deref());
        let mut apps = Vec::new();
        for category in ["spot", "perp"] {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.pair.clone(),
                        MarketRuntime::new::<V>(
                            market.clone(),
                            &depth_specs,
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
            if markets.is_empty() {
                continue;
            }
            apps.push(Self {
                category,
                ws_url: config.ws_url_for(category).to_string(),
                obu_depth: config.obu_depth.clone(),
                fast_obu_depth: config.fast_obu_depth.clone(),
                depth_specs: depth_specs.clone(),
                data_dir: config.data_dir.clone(),
                avro_codec: config.avro_codec.codec(),
                segment_duration: config.segment_duration,
                run_seconds: config.run_seconds,
                schema,
                markets,
                resubscribe: Vec::new(),
                image_requests: VecDeque::new(),
                sent: VecDeque::new(),
                next_request_id: 1,
                min_event_timestamp_ns,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
                _venue: PhantomData,
            });
        }
        if apps.is_empty() {
            bail!("the recorded instruments list no {} market", V::LABEL);
        }
        Ok(apps)
    }

    pub(crate) async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], V::load_config)?;
        let steps = (Self::connect, Self::record, Self::forget_books);
        record_connections(
            crate::events::ConnectionLog::for_category(
                &V::VENUE_ID.to_ascii_lowercase(),
                self.category,
            ),
            self.run_seconds,
            self,
            refresh,
            steps,
        )
        .await
    }

    /// Connect, and subscribe every market recorded, hot-added ones included.
    pub(crate) async fn connect(&mut self) -> Result<Connection> {
        let mut pairs: Vec<String> = self.markets.keys().cloned().collect();
        pairs.sort();
        let messages = self.subscribe_messages(&pairs);
        // A first connection has sent nothing yet, so it never waits.
        if !self.sent.is_empty() && self.message_room(Instant::now()) < messages.len() {
            return Err(anyhow::Error::new(RateLimited(format!(
                "{} {} subscriptions would pass {} messages a minute",
                V::LABEL,
                self.category,
                V::MESSAGES_PER_MINUTE
            ))));
        }
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;
        for body in messages {
            self.send_ws(&mut ws, body).await?;
        }
        Ok((ws, receive_clock))
    }

    /// Record from a connection until it is lost or the recorder stops.
    async fn record(
        &mut self,
        (mut ws, receive_clock): Connection,
        config_refresh: &mut ConfigRefresh<ObuConfig>,
        (shutdown, stop_at, health): Session<'_>,
    ) -> Result<()> {
        let mut last_message = Instant::now();
        let mut heartbeat = tokio::time::interval_at(
            Instant::now() + V::DEFAULT_HEARTBEAT_PERIOD,
            V::DEFAULT_HEARTBEAT_PERIOD,
        );
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail_lost!(
                            "{} {} websocket silent for {:?}",
                            V::LABEL,
                            self.category,
                            last_message.elapsed()
                        );
                    }
                    if let Some(limit) = V::BOOK_SILENCE_WARNING {
                        for instrument in self.newly_quiet_markets(Instant::now(), limit) {
                            eprintln!("{instrument} no book update for {limit:?}");
                        }
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    self.write_due_images(now_timestamp_ns()?)?;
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
                    let ping = V::ping_message(self.category, &mut self.next_request_id);
                    self.note_sent(Instant::now());
                    ws.send(Message::Text(ping.to_string().into()))
                        .await
                        .with_context(|| format!("failed to send {} {} ping", V::LABEL, self.category))?;
                }
                message = ws.next() => {
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail_lost!("{} websocket closed for {}", V::LABEL, self.category);
                        };
                        last_message = Instant::now();
                        match message.with_context(|| format!("{} websocket error", V::LABEL))? {
                            Message::Text(text) => {
                                let parsed = V::parse_message(&text)?;
                                let parsed = if let ParsedMessage::Ping(reply) = parsed {
                                    ws.send(Message::Text(reply.into())).await?;
                                    ParsedMessage::Control
                                } else { parsed };
                                health.note(self.handle_parsed(parsed, received_timestamp_ns, &mut heartbeat)?)
                            }
                            Message::Binary(bytes) => {
                                let parsed = V::parse_binary(self.category, &bytes)?;
                                health.note(self.handle_parsed(parsed, received_timestamp_ns, &mut heartbeat)?)
                            }
                            Message::Ping(payload) => {
                                ws.send(Message::Pong(payload))
                                    .await
                                    .with_context(|| format!("failed to send {} pong", V::LABEL))?;
                            }
                            Message::Close(frame) => bail_lost!(
                                "{} {} websocket closed by the venue: {frame:?}",
                                V::LABEL,
                                self.category
                            ),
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
            self.flush_live()?;
        }

        Ok(())
    }

    /// Forget the lost connection's books: an empty `Snapshot`, published at
    /// once, for each market that had one, until the new connection seeds it.
    fn forget_books(&mut self) -> Result<Vec<WriterQueue>> {
        self.resubscribe.clear();
        self.image_requests.clear();
        let now_ns = now_timestamp_ns()?;
        for market in self.markets.values_mut() {
            market.consecutive_gaps = 0;
            if let Some(window) = &mut market.window {
                window.reset();
            }
            let cleared = if market.images_only {
                invalidate_images(&mut market.last_trade_batch)
            } else {
                market.book.invalidate_all()
            };
            market.emit_merged_update(cleared, false, now_ns, None, now_ns, None, None)?;
        }
        self.flush_live()?;
        Ok(self
            .markets
            .values()
            .map(|market| market.writer.rotation_queue())
            .collect())
    }

    fn subscribe_messages(&mut self, pairs: &[String]) -> Vec<serde_json::Value> {
        V::subscribe_messages(
            self.category,
            &self.obu_depth,
            self.fast_obu_depth.as_deref(),
            pairs,
            &mut self.next_request_id,
        )
    }

    /// Forgets messages older than [`MESSAGE_WINDOW`], and returns how many more
    /// [`SequencedObuVenue::MESSAGES_PER_MINUTE`] allows.
    fn message_room(&mut self, now: Instant) -> usize {
        while self
            .sent
            .front()
            .is_some_and(|sent| now.duration_since(*sent) >= MESSAGE_WINDOW)
        {
            self.sent.pop_front();
        }
        V::MESSAGES_PER_MINUTE.saturating_sub(self.sent.len())
    }

    fn note_sent(&mut self, now: Instant) {
        if V::MESSAGES_PER_MINUTE != usize::MAX {
            self.message_room(now);
            self.sent.push_back(now);
        }
    }

    #[cfg(test)]
    pub(crate) fn request_images(&mut self, requests: impl Iterator<Item = (String, bool)>) {
        self.image_requests.extend(requests);
    }

    pub(crate) async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        // Those left wait for a later message, which a busy feed soon brings.
        while !self.image_requests.is_empty() && self.message_room(Instant::now()) > 0 {
            let (pair, on) = self.image_requests.pop_front().expect("not empty");
            let body = V::image_message(&pair, &self.obu_depth, on);
            self.send_ws(ws, body).await?;
        }
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let pairs = std::mem::take(&mut self.resubscribe);
        let messages = V::resubscribe_obu_messages(
            self.category,
            &self.obu_depth,
            &pairs,
            &mut self.next_request_id,
        );
        for body in messages {
            self.send_ws(ws, body).await?;
        }
        Ok(())
    }

    async fn send_ws<S>(&mut self, ws: &mut S, body: serde_json::Value) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.note_sent(Instant::now());
        ws.send(Message::Text(body.to_string().into()))
            .await
            .with_context(|| format!("failed to send {} {} request", V::LABEL, self.category))
    }

    pub(crate) async fn refresh_config<S>(
        &mut self,
        ws: &mut S,
        new_config: ObuConfig,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url_for(self.category) != self.ws_url
            || new_config.obu_depth != self.obu_depth
            || new_config.fast_obu_depth != self.fast_obu_depth
        {
            crate::events::restart_required(
                &V::VENUE_ID.to_ascii_lowercase(),
                RestartSetting::Connection,
                "websocket URL or book depth",
            );
            return Ok(());
        }
        let new_markets: Vec<MarketConfig> = new_config
            .markets
            .into_iter()
            .filter(|m| m.category == self.category && !self.markets.contains_key(&m.pair))
            .collect();
        if new_markets.is_empty() {
            return Ok(());
        }
        // Removed markets stay subscribed, so they still count.
        let total = self.markets.len() + new_markets.len();
        if total > V::MAX_MARKETS {
            crate::events::restart_required(
                &V::VENUE_ID.to_ascii_lowercase(),
                RestartSetting::MarketLimit,
                &format!(
                    "{total} markets with those removed since the start, over the {} one \
                     connection allows",
                    V::MAX_MARKETS
                ),
            );
            return Ok(());
        }
        let recording_start_ns = now_timestamp_ns()?;
        let mut added_pairs = Vec::with_capacity(new_markets.len());
        for market in new_markets {
            let pair = market.pair.clone();
            let runtime = MarketRuntime::new::<V>(
                market,
                &self.depth_specs,
                self.schema,
                self.avro_codec,
                self.data_dir.clone(),
                recording_start_ns,
                self.segment_duration,
                self.publisher.clone(),
                &self.publisher_session_id,
            )?;
            self.markets.insert(pair.clone(), runtime);
            added_pairs.push(pair);
        }
        for body in self.subscribe_messages(&added_pairs) {
            self.send_ws(ws, body).await?;
        }
        let venue = V::VENUE_ID.to_ascii_lowercase();
        for pair in &added_pairs {
            crate::events::market_added(&venue, Some(self.category), pair);
        }
        Ok(())
    }

    fn handle_parsed(
        &mut self,
        parsed: ParsedMessage<V::TradeExtra>,
        received_timestamp_ns: i64,
        heartbeat: &mut tokio::time::Interval,
    ) -> Result<Handled> {
        match parsed {
            ParsedMessage::Welcome { ping_interval_ms } => {
                if let Some(ms) = ping_interval_ms {
                    let period = Duration::from_millis(ms)
                        .clamp(Duration::from_secs(5), Duration::from_secs(30));
                    *heartbeat = tokio::time::interval_at(Instant::now() + period, period);
                    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                }
                Ok(Handled::Control)
            }
            ParsedMessage::Control | ParsedMessage::Ping(_) => Ok(Handled::Control),
            ParsedMessage::Error(err) if V::is_rate_limit(&err) => {
                Err(anyhow::Error::new(RateLimited(format!(
                    "{} {} websocket error: {err}",
                    V::LABEL,
                    self.category
                ))))
            }
            ParsedMessage::Error(err) => {
                bail!("{} {} websocket error: {err}", V::LABEL, self.category)
            }
            ParsedMessage::Obu(mut obu) => {
                if !V::BOOK_HAS_TIMESTAMP {
                    obu.timestamp_ns = received_timestamp_ns;
                }
                self.handle_obu(obu, received_timestamp_ns, None)?;
                Ok(Handled::MarketData)
            }
            ParsedMessage::CachedImage(obu, age_ms) => {
                self.handle_obu(obu, received_timestamp_ns, age_ms)?;
                Ok(Handled::MarketData)
            }
            ParsedMessage::Windowed(update) => {
                // An image proves the connection, but only deltas are its health.
                let handled = match update.kind {
                    WindowedKind::Delta => Handled::MarketData,
                    _ => Handled::Control,
                };
                self.handle_windowed(update, received_timestamp_ns)?;
                Ok(handled)
            }
            ParsedMessage::Trades(trades) => {
                let handled = Handled::batch_of(&trades);
                self.handle_trades(trades, received_timestamp_ns)
                    .map(|()| handled)
            }
        }
    }

    pub(crate) fn handle_obu(
        &mut self,
        mut obu: ObuUpdate,
        received_timestamp_ns: i64,
        age_ms: Option<i64>,
    ) -> Result<()> {
        if !self.depth_specs.iter().any(|spec| spec.depth == obu.depth) {
            return Ok(());
        }
        let Some(market) = self.markets.get_mut(&obu.pair) else {
            return Ok(());
        };
        if V::IMAGES_ONLY {
            market.silence = BookSilence::new(Instant::now());
            return market.append_event_with_live_time(
                obu.timestamp_ns,
                obu.event_timestamp_ns,
                received_timestamp_ns,
                obu.timestamp_ns,
                received_timestamp_ns,
                age_ms,
                V::BOOK_HAS_SEQUENCE.then_some(obu.last_seq),
                None,
                ObuPayload::Snapshot {
                    bids: obu.bids,
                    asks: obu.asks,
                },
            );
        }
        let source = obu.first_update_id.map(|first_update_id| BookSource {
            first_update_id: Some(first_update_id),
            ..Default::default()
        });
        if !obu.incremental {
            let applied =
                market
                    .book
                    .apply_fast_snapshot(obu.depth, obu.last_seq, &obu.bids, &obu.asks)?;
            return market.emit_merged_update(
                applied.update,
                applied.accepted,
                obu.timestamp_ns,
                obu.event_timestamp_ns,
                received_timestamp_ns,
                Some(obu.last_seq),
                source,
            );
        }
        if obu.full {
            market.sequence_adjusted = false;
            let merged = market.book.apply_incremental_snapshot(
                obu.depth,
                obu.last_seq,
                &obu.bids,
                &obu.asks,
            )?;
            market.image_clock.depth(Some(received_timestamp_ns));
            market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
            return market.emit_merged_update(
                merged,
                true,
                obu.timestamp_ns,
                obu.event_timestamp_ns,
                received_timestamp_ns,
                Some(obu.last_seq),
                source,
            );
        }
        if !market.book.is_depth_synced(obu.depth) {
            return Ok(());
        }
        if V::BOOK_SEQUENCE_IS_TIME
            && let Some(prev) = market.book.depth_seq(obu.depth)
        {
            let repeated = obu.last_seq <= prev;
            // Once per run: a clock that steps back affects every delta until
            // it catches up.
            if repeated && !market.sequence_adjusted {
                eprintln!(
                    "{} {} {} book timestamp {} is not after sequence {prev}; applying in arrival order",
                    V::LABEL,
                    self.category,
                    obu.pair,
                    obu.last_seq
                );
            }
            market.sequence_adjusted = repeated;
            obu.last_seq = obu.last_seq.max(prev.saturating_add(1));
        }
        let seq_check = if V::CHECK_PREV_SEQUENCE {
            match market
                .book
                .check_prev_sequence(obu.depth, Some(obu.first_seq), obu.last_seq)
            {
                None => None,
                Some(PrevSequenceCheck::Stale) => Some(SequenceCheck::Stale),
                Some(PrevSequenceCheck::Apply) => Some(SequenceCheck::Apply),
                Some(PrevSequenceCheck::Gap {
                    expected_prev,
                    got_prev,
                }) => Some(SequenceCheck::Gap {
                    expected_next: expected_prev,
                    got_first: got_prev.unwrap_or(-1),
                }),
            }
        } else {
            market
                .book
                .check_sequence(obu.depth, obu.first_seq, obu.last_seq)
        };
        match seq_check {
            None | Some(SequenceCheck::Stale) => return Ok(()),
            Some(SequenceCheck::Gap {
                expected_next,
                got_first,
            }) => {
                let reason = format!(
                    "expected {} <= {expected_next}, got {}={got_first} ({}={})",
                    V::FIRST_SEQ_LABEL,
                    V::FIRST_SEQ_LABEL,
                    V::LAST_SEQ_LABEL,
                    obu.last_seq
                );
                if !self.resubscribe.contains(&obu.pair) {
                    self.resubscribe.push(obu.pair.clone());
                }
                // -1 stands for an update that named no previous one.
                let got = (got_first != -1).then_some(got_first);
                return self.lose_book(
                    &obu.pair,
                    &BookLoss::gap(expected_next, got, reason),
                    obu.timestamp_ns,
                    obu.event_timestamp_ns,
                    received_timestamp_ns,
                );
            }
            Some(SequenceCheck::Apply) => {
                market.consecutive_gaps = 0;
            }
        }
        let depth = obu.depth;
        let timestamp_ns = obu.timestamp_ns;
        let event_timestamp_ns = obu.event_timestamp_ns;
        let last_seq = obu.last_seq;
        let changes = obu.into_changes();
        let mut merged = market
            .book
            .apply_incremental_delta(depth, last_seq, &changes)?;
        // On a single depth the venue's absolute refresh is authoritative.
        // A size unchanged at the recorder can replenish a trade-cleaned Feed.
        if market.image_clock.awaiting_depth
            && self.depth_specs.len() == 1
            && matches!(merged, MergedUpdate::Changes(_))
        {
            merged = MergedUpdate::Changes(changes);
        }
        market.emit_merged_update(
            merged,
            true,
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            Some(last_seq),
            source,
        )
    }

    /// Clear a book whose deltas no longer chain: an empty `Snapshot`, until a
    /// new image seeds it. Too many in a row stop the recorder.
    fn lose_book(
        &mut self,
        pair: &str,
        loss: &BookLoss,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let depth = self.depth_specs.last().context("no OBU depth")?.depth;
        let market = self.markets.get_mut(pair).context("unknown OBU market")?;
        market.consecutive_gaps += 1;
        let gaps = market.consecutive_gaps;
        if gaps >= MAX_CONSECUTIVE_GAPS {
            bail!(
                "{} {} {pair} OBU hit {gaps} consecutive sequence gaps ({})",
                V::LABEL,
                self.category,
                loss.detail,
            );
        }
        loss.log(
            &V::VENUE_ID.to_ascii_lowercase(),
            Some(self.category),
            pair,
            Some(gaps),
        );
        let merged = market.book.invalidate_depth(depth)?;
        if !market.book.is_started() {
            market.next_image_ns = None;
            market.image_clock.depth(None);
        }
        market.emit_merged_update(
            merged,
            false,
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            None,
            None,
        )
    }

    /// Pass a [`SequencedObuVenue::WINDOWED`] venue's message through its
    /// [`WindowedBook`], which owns the sequence checks.
    pub(crate) fn handle_windowed(
        &mut self,
        update: WindowedUpdate,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let Some(market) = self.markets.get_mut(&update.pair) else {
            return Ok(());
        };
        let window = market.window.as_mut().context("not a windowed venue")?;
        let (pair, timestamp_ns) = (update.pair.clone(), update.timestamp_ns);
        let step = window.apply(update);
        if let Some(on) = window.take_image_request(Instant::now()) {
            self.image_requests.push_back((pair.clone(), on));
        }
        let (full, update) = match step {
            WindowedStep::Hold => return Ok(()),
            WindowedStep::Image(update) => (true, update),
            WindowedStep::Delta(update) => (false, update),
            WindowedStep::Lost(loss) => {
                return self.lose_book(&pair, &loss, timestamp_ns, None, received_timestamp_ns);
            }
            WindowedStep::Stuck(reason) => {
                bail_lost!(
                    "{} {} {pair} cannot seed: {reason}",
                    V::LABEL,
                    self.category
                )
            }
        };
        let obu = ObuUpdate {
            pair,
            depth: V::depth_levels(&self.obu_depth),
            incremental: true,
            full,
            first_update_id: None,
            first_seq: update.market_seq,
            last_seq: update.market_seq,
            timestamp_ns: update.timestamp_ns,
            event_timestamp_ns: None,
            bids: update.bids,
            asks: update.asks,
        };
        self.handle_obu(obu, received_timestamp_ns, None)
    }

    pub(crate) fn handle_trades(
        &mut self,
        trades: Vec<ParsedTrade<V::TradeExtra>>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        if V::SEQUENCED_TRADE_BATCHES
            && let Some(first) = trades.first()
            && let Some(market) = self.markets.get_mut(&first.pair)
        {
            let seq = first.source_sequence.context("missing trade sequence")?;
            if trades
                .iter()
                .any(|t| t.pair != first.pair || t.source_sequence != Some(seq))
            {
                bail!("{} mixed trade batch", V::LABEL);
            }
            if let Some(prev) = market.last_trade_batch.replace(seq) {
                if prev == seq {
                    return Ok(());
                }
                if prev.checked_add(1) != Some(seq) {
                    bail!(
                        "{} {} trade sequence gap: {prev} to {seq}",
                        V::LABEL,
                        first.pair
                    );
                }
            }
        }
        for trade in trades {
            if V::FILTER_SUBSCRIPTION_HISTORY && trade.timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let Some(market) = self.markets.get_mut(&trade.pair) else {
                continue;
            };
            if V::CLEAR_BOOK_BEFORE_FIRST_TRADE && !market.wrote_row {
                // Same receive time, so replay and live apply both as one packet.
                market.append_event::<V::TradeExtra>(
                    received_timestamp_ns,
                    None,
                    received_timestamp_ns,
                    None,
                    None,
                    LevelPayload::Snapshot {
                        bids: Vec::new(),
                        asks: Vec::new(),
                    },
                )?;
            }
            market.image_clock.trade();
            market.append_event(
                trade.timestamp_ns,
                trade.event_timestamp_ns,
                received_timestamp_ns,
                trade.source_sequence,
                None,
                LevelPayload::Trade {
                    side: trade.side,
                    price: trade.price,
                    size: trade.size,
                    trade_id: trade.trade_id,
                    extra: trade.extra,
                },
            )?;
        }
        Ok(())
    }

    /// Markets that have applied no depth for `limit`, once per quiet spell.
    pub(crate) fn newly_quiet_markets(&mut self, now: Instant, limit: Duration) -> Vec<String> {
        self.markets
            .values_mut()
            .filter_map(|market| {
                market
                    .silence
                    .check(now, limit)
                    .then(|| market.config.instrument.clone())
            })
            .collect()
    }

    pub(crate) fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            if market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns) {
                continue;
            }
            let Some(last_received_ns) = market.image_clock.image_time() else {
                continue;
            };
            let Some((bids, asks)) = market.book.image() else {
                continue;
            };
            market.next_image_ns = Some(next_image_ns(now_ns));
            // Synthetic minute image: timestamp_ns == received_timestamp_ns so
            // replay::venue_time returns None, and event_timestamp_ns is None.
            market.append_minute_image(
                now_ns,
                last_received_ns,
                market.book.seq(),
                ObuPayload::Snapshot { bids, asks },
            )?;
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        recorder_output::close_expired(self.markets.values_mut().map(|m| &mut m.writer), now_ns)
    }

    pub(crate) fn flush_live(&mut self) -> Result<()> {
        recorder_output::flush_all(&mut self.markets, |m| (&mut m.live, &mut m.writer))
    }

    pub(crate) fn close_writers(&mut self) -> Result<()> {
        recorder_output::close(self.markets.values_mut().map(|m| &mut m.writer))
    }
}

// The recorder keeps venue depth. A Feed can already have subtracted a
// leading print, so wait for the next depth before publishing an image.
// Otherwise the image both restores stale liquidity and predates the print.
struct ImageClock {
    trades_lead: bool,
    awaiting_depth: bool,
    last_depth: Option<i64>,
}

impl ImageClock {
    fn new(instrument: &monte_core::InstrumentId) -> Self {
        Self {
            trades_lead: monte_engine::SourceExchange::from_instrument(instrument)
                .trades_lead_the_book(),
            awaiting_depth: false,
            last_depth: None,
        }
    }

    fn trade(&mut self) {
        self.awaiting_depth = self.trades_lead;
    }

    fn depth(&mut self, time: Option<i64>) {
        self.last_depth = time;
        self.awaiting_depth = false;
    }

    fn image_time(&self) -> Option<i64> {
        self.last_depth.filter(|_| !self.awaiting_depth)
    }
}

#[test]
fn minute_image_waits_for_depth_after_a_leading_print() {
    let mut clock = ImageClock::new(&"EDGEX.BTCUSDCP".into());
    clock.depth(Some(59_900));
    clock.trade();
    assert_eq!(clock.image_time(), None);
    clock.depth(Some(60_050));
    assert_eq!(clock.image_time(), Some(60_050));
    let mut gate = ImageClock::new(&"GATE.BTCUSDT".into());
    gate.depth(Some(59_900));
    gate.trade();
    assert_eq!(gate.image_time(), Some(59_900));
}

struct BookSilence {
    since: Instant,
    warned: bool,
}

impl BookSilence {
    fn new(since: Instant) -> Self {
        Self {
            since,
            warned: false,
        }
    }

    fn check(&mut self, now: Instant, limit: Duration) -> bool {
        if self.warned || now.duration_since(self.since) < limit {
            return false;
        }
        self.warned = true;
        true
    }
}

struct MarketRuntime {
    silence: BookSilence,
    record_cache_age: bool,
    record_first_update_id: bool,
    images_only: bool,
    window: Option<WindowedBook>,
    /// Whether this process has written a row for the market yet.
    wrote_row: bool,
    config: MarketConfig,
    book: MergedBook,
    consecutive_gaps: u32,
    /// Whether the last delta's sequence was raised to follow its predecessor.
    sequence_adjusted: bool,
    next_image_ns: Option<i64>,
    image_clock: ImageClock,
    last_trade_batch: Option<i64>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    #[allow(clippy::too_many_arguments)]
    fn new<V: SequencedObuVenue>(
        config: MarketConfig,
        depth_specs: &[DepthSpec],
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
                V::VENUE_ID,
                &config.instrument_symbol,
                Some(config.category),
                publisher_session_id,
            ),
        );
        let writer = RotatingAvroWriter::spawn(
            V::WRITER_THREAD_NAME,
            RotatingWriterSpec {
                schema,
                codec,
                dataset_dir: data_dir.join(config.category).join("events"),
                market_dir: config.pair.clone(),
                metadata: vec![
                    ("dataset_kind".to_string(), "events".to_string()),
                    ("exchange".to_string(), V::EXCHANGE_KEY.to_string()),
                    ("category".to_string(), config.category.to_string()),
                    ("pair".to_string(), config.pair.clone()),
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
                label: V::LABEL,
            },
        )?;
        Ok(Self {
            silence: BookSilence::new(Instant::now()),
            record_cache_age: matches!(schema, Schema::Record(r) if r.lookup.contains_key("lastUpdatedMs")),
            record_first_update_id: V::RECORD_FIRST_UPDATE_ID,
            images_only: V::IMAGES_ONLY,
            window: V::WINDOWED
                .then(|| WindowedBook::new(depth_specs.last().map_or(0, |spec| spec.depth))),
            wrote_row: false,
            config,
            book: MergedBook::new(depth_specs),
            consecutive_gaps: 0,
            sequence_adjusted: false,
            next_image_ns: None,
            image_clock: ImageClock::new(live.instrument_id()),
            last_trade_batch: None,
            live,
            writer,
        })
    }

    fn emit_merged_update(
        &mut self,
        update: MergedUpdate,
        accepted: bool,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        source: Option<BookSource>,
    ) -> Result<()> {
        // Dropped depth (stale, or before the book is synced) is not progress.
        if accepted {
            self.silence = BookSilence::new(Instant::now());
        }
        let started = self.book.is_started();
        let payload = match update {
            MergedUpdate::Snapshot { bids, asks } => {
                if started {
                    self.image_clock.depth(Some(received_timestamp_ns));
                    if self.next_image_ns.is_none() {
                        self.next_image_ns = Some(next_image_ns(received_timestamp_ns));
                    }
                } else {
                    self.image_clock.depth(None);
                    self.next_image_ns = None;
                }
                ObuPayload::Snapshot { bids, asks }
            }
            MergedUpdate::Changes(changes) if changes.is_empty() => {
                if !started {
                    self.image_clock.depth(None);
                } else if accepted {
                    self.image_clock.depth(Some(received_timestamp_ns));
                }
                return Ok(());
            }
            MergedUpdate::Changes(changes) => {
                if accepted {
                    self.image_clock.depth(Some(received_timestamp_ns));
                }
                ObuPayload::L2Update { changes }
            }
        };
        self.append_event(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            source,
            payload,
        )
    }

    fn append_event<E: TradeExtra + Send + Sync + 'static>(
        &mut self,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        source: Option<BookSource>,
        payload: LevelPayload<E>,
    ) -> Result<()> {
        self.append_event_with_live_time(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            None,
            source_sequence,
            source,
            payload,
        )
    }

    fn append_minute_image<E: TradeExtra + Send + Sync + 'static>(
        &mut self,
        now_ns: i64,
        live_received_ns: i64,
        source_sequence: Option<i64>,
        payload: LevelPayload<E>,
    ) -> Result<()> {
        self.append_event_with_live_time(
            now_ns,
            None,
            now_ns,
            live_received_ns,
            live_received_ns,
            None,
            source_sequence,
            None,
            payload,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn append_event_with_live_time<E: TradeExtra + Send + Sync + 'static>(
        &mut self,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        live_timestamp_ns: i64,
        live_received_timestamp_ns: i64,
        cache_age_ms: Option<i64>,
        source_sequence: Option<i64>,
        source: Option<BookSource>,
        payload: LevelPayload<E>,
    ) -> Result<()> {
        self.wrote_row = true;
        let updates = if self.images_only {
            if matches!(payload, LevelPayload::L2Update { .. }) {
                bail!("unexpected delta on image stream");
            }
            crate::level_events::full_level_updates(
                self.live.instrument_id(),
                &payload,
                live_timestamp_ns,
                live_received_timestamp_ns,
            )?
        } else {
            payload.live_updates_for(
                ArchivedTradeSide::Aggressor,
                self.live.instrument_id(),
                live_received_timestamp_ns,
                crate::replay::venue_time(live_timestamp_ns, live_received_timestamp_ns),
            )
        };
        let sequence_number = self.live.add_with_book_source(
            live_timestamp_ns,
            live_received_timestamp_ns,
            source_sequence,
            updates,
            source,
        );
        let record_cache_age = self.record_cache_age;
        let record_first_update_id = self.record_first_update_id;
        // A trade has only this sequence, and an invalidation marker has none.
        let global_sequence = self.window.as_ref().map(|window| match payload {
            LevelPayload::Trade { .. } => source_sequence,
            _ => source_sequence.and(window.global_seq()),
        });
        let category = self.config.category.to_string();
        let pair = self.config.pair.clone();
        let symbol = self.config.instrument_symbol.clone();
        self.writer.hold_with(received_timestamp_ns, move || {
            let event_type = payload.event_type();
            let payload_value = payload.to_avro();
            let mut fields = vec![
                ("eventType".to_string(), event_type),
                ("sequenceNumber".to_string(), Value::Long(sequence_number)),
                (
                    "sourceSequence".to_string(),
                    optional_long_value(source_sequence),
                ),
            ];
            if let Some(global_sequence) = global_sequence {
                fields.push((
                    "globalSequence".into(),
                    optional_long_value(global_sequence),
                ));
            }
            if record_cache_age {
                fields.push(("lastUpdatedMs".into(), optional_long_value(cache_age_ms)));
            }
            if record_first_update_id {
                fields.push((
                    "firstUpdateId".to_string(),
                    optional_long_value(source.and_then(|s| s.first_update_id)),
                ));
            }
            fields.extend([
                (
                    "eventTimestampNs".to_string(),
                    optional_long_value(event_timestamp_ns),
                ),
                ("timestampNs".to_string(), Value::Long(timestamp_ns)),
                (
                    "receivedTimestampNs".to_string(),
                    Value::Long(received_timestamp_ns),
                ),
                ("category".to_string(), Value::String(category)),
                ("pair".to_string(), Value::String(pair)),
                ("symbol".to_string(), Value::String(symbol)),
                ("payload".to_string(), payload_value),
            ]);
            Value::Record(fields)
        });
        Ok(())
    }
}

// Full images bypass MergedBook, so it cannot invalidate a previous session.
fn invalidate_images(last_trade_batch: &mut Option<i64>) -> MergedUpdate {
    *last_trade_batch = None;
    MergedUpdate::Snapshot {
        bids: Vec::new(),
        asks: Vec::new(),
    }
}

#[test]
fn ondo_disconnect_unseeds_and_forgets_trade_sequence() {
    let mut last = Some(42);
    assert_eq!(
        invalidate_images(&mut last),
        MergedUpdate::Snapshot {
            bids: vec![],
            asks: vec![],
        }
    );
    assert_eq!(last, None);
}

#[test]
fn ondo_live_prints_preserve_common_venue_time_across_receipts() {
    use crate::live_publish::LiveMarketDataUpdate;
    for received in [110, 120] {
        let trade = ObuPayload::Trade {
            side: Side::Sell,
            price: 10.,
            size: 1.,
            trade_id: received.to_string(),
            extra: (),
        };
        let updates =
            crate::level_events::full_level_updates(&"ONDO.BTCUSDP".into(), &trade, 100, received)
                .unwrap();
        let LiveMarketDataUpdate::Update(update) = &updates[0] else {
            panic!()
        };
        assert_eq!(update.header.venue_timestamp_ns, Some(100));
        assert_eq!(update.header.timestamp_ns, received as u64);
    }
}

#[test]
fn a_quiet_gum_market_warns_once_even_as_another_keeps_updating() {
    let start = Instant::now();
    let limit = Duration::from_secs(30);
    let mut quiet = BookSilence::new(start);
    let mut active = BookSilence::new(start);
    for second in 1..=65 {
        let now = start + Duration::from_secs(second);
        assert!(!active.check(now, limit));
        active = BookSilence::new(now);
        assert_eq!(quiet.check(now, limit), second == 30 || second == 61);
        if second == 31 {
            quiet = BookSilence::new(now);
        }
    }
}
