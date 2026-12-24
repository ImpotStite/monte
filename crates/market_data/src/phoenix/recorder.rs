//! Phoenix Eternal public WebSocket market data recorder (`phoenix_recorder`).
//!
//! Resolves each recorded symbol from `GET /v1/view/exchange`, connects to
//! the public `/v1/ws` endpoint and subscribes per market to:
//! - `l2Book`: the full unified (FIFO + Spline) L2 book, pulsed every 500 ms
//!   and only when it changed; `timestamp` is the API server's wall clock in
//!   whole seconds at broadcast, `slot` / `slotIndex` its chain position.
//! - `trades`: one taker summary per matched order (`side` is the taker's
//!   `bid` / `ask`, size `baseAmount`, average price `quoteAmount / baseAmount`),
//!   stamped with the Solana block time in whole seconds.
//!
//! Because the server skips unchanged books, each market's latest accepted
//! book is re-archived as a book image after [`IMAGE_INTERVAL_NS`] without a
//! new one, stamped with receive time only, so replay and late live consumers
//! of a quiet market always find a recent whole book.
//!
//! Frames are archived into the same `phoenix/events/<SYMBOL>/` Avro schema
//! and `market_definition` header as `phoenix_backfill`, and published on
//! NATS via `LiveBatcher` with the shared `LevelPayload` normalizer so live
//! updates match replay. A closed or failed socket ends the recorder, as does
//! a subscription the server neither acknowledges nor sends data for.

use super::event_schema;
use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelPayload, TradeExtra, is_print};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, LiveMarketDataUpdate,
    live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, IMAGE_INTERVAL_NS, ShutdownSignal, WsStr, env_var_any, initial_lookback_env,
    market_data_root_env, now_timestamp_ns, optional_bool_value, optional_long_value,
    optional_string_value, optional_value, parse_segment_duration_env, rest_client,
    run_seconds_env,
};
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::replay::level_archive::{LevelEvent, LevelEventKind};
use crate::replay::recorded_markets::MARKET_DEFINITION_KEY;
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::{InstrumentId, Side};
use monte_venues::phoenix;
use serde::{Deserialize, Deserializer};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::time::{Duration, Instant, interval, sleep_until, timeout};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

const VENUE: &str = phoenix::VENUE;
const LABEL: &str = "Phoenix";
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
/// Bounds the WebSocket handshake and each subscribe send, so a stalled
/// server fails the recorder instead of hanging it before the silence check
/// starts.
const WS_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the server may take to acknowledge a subscription or send its
/// first data. It acknowledges at once, so this only has to outlast a slow
/// link.
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(30);
const L2_BOOK_CHANNEL: &str = "l2Book";
const TRADES_CHANNEL: &str = "trades";
const TRADE_SIDE: ArchivedTradeSide = ArchivedTradeSide::Aggressor;
const NS_PER_SECOND: i64 = 1_000_000_000;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();
    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    App::from_config(config, event_schema()?)?.run().await
}

#[derive(Clone, Debug)]
struct Config {
    data_dir: PathBuf,
    ws_url: String,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

#[derive(Clone, Debug)]
struct MarketConfig {
    venue_symbol: String,
    instrument_symbol: String,
    definition: phoenix::MarketDefinition,
    definition_json: String,
}

impl Config {
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join(phoenix::ARCHIVE_DIR);
        let ws_url =
            env_var_any(&["PHOENIX_WS_URL"]).unwrap_or_else(|| phoenix::DEFAULT_WS_URL.to_string());
        let rest_url = env_var_any(&["PHOENIX_REST_URL", "PHOENIX_API_URL"])
            .unwrap_or_else(|| phoenix::DEFAULT_REST_URL.to_string());
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let initial_lookback = initial_lookback_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;

        let requests: Vec<phoenix::MarketRequest> = load_recorded()?;
        ensure!(
            !requests.is_empty(),
            "Phoenix recorded instruments must contain at least one symbol"
        );
        let http = rest_client(LABEL)?;
        let definitions = phoenix::resolve_markets_from_rest(&http, &rest_url, &requests)
            .await
            .map_err(|err| anyhow!(err))?;
        let markets = definitions
            .into_iter()
            .map(|def| {
                Ok(MarketConfig {
                    venue_symbol: def.venue_symbol.clone(),
                    instrument_symbol: def.symbol().to_owned(),
                    definition_json: serde_json::to_string(&def)
                        .context("failed to serialize Phoenix MarketDefinition")?,
                    definition: def,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Self {
            data_dir,
            ws_url,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            markets,
        })
    }
}

/// The schema's per-fill trade fields, which live taker summaries do not carry.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PhoenixTradeExtra;

impl TradeExtra for PhoenixTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            ("liquiditySource".to_string(), optional_string_value(None)),
            ("isLiquidation".to_string(), optional_bool_value(None)),
        ]
    }
}

type PhoenixPayload = LevelPayload<PhoenixTradeExtra>;

/// Routing header parsed first so control frames never fail deserialization
/// on data-only fields.
#[derive(Deserialize)]
struct WsHeader<'a> {
    #[serde(default, borrow)]
    channel: Option<WsStr<'a>>,
}

/// `ServerMessage::SubscriptionStatus`: the server's answer to a subscribe.
#[derive(Deserialize)]
struct WsSubscriptionStatus<'a> {
    #[serde(borrow)]
    status: WsStr<'a>,
    #[serde(default, borrow)]
    subscription: Option<WsSubscription<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WsSubscription<'a> {
    #[serde(default, borrow)]
    channel: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    coin: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    market_symbol: Option<WsStr<'a>>,
}

/// `ServerMessage::L2Book` (`phoenix_api_types::L2BookUpdate`).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WsL2Book<'a> {
    #[serde(borrow)]
    coin: WsStr<'a>,
    timestamp: u64,
    slot: u64,
    #[serde(default)]
    slot_index: Option<u32>,
    bids: Vec<(f64, f64)>,
    asks: Vec<(f64, f64)>,
}

/// `ServerMessage::Trades` (`phoenix_api_types::TradesMessage`).
#[derive(Deserialize)]
struct WsTrades<'a> {
    #[serde(borrow)]
    symbol: WsStr<'a>,
    #[serde(borrow)]
    trades: Vec<WsTrade<'a>>,
}

/// `phoenix_event_parser::TradeEventData`; its `JsSafeU64` fields are sent
/// as decimal strings.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WsTrade<'a> {
    #[serde(deserialize_with = "js_safe_u64")]
    slot: u64,
    slot_index: u32,
    #[serde(deserialize_with = "js_safe_u64")]
    timestamp: u64,
    #[serde(deserialize_with = "js_safe_u64")]
    trade_sequence_number: u64,
    #[serde(borrow)]
    side: WsStr<'a>,
    base_amount: f64,
    quote_amount: f64,
}

/// A `JsSafeU64`: a decimal string, or a plain number.
fn js_safe_u64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    struct Visitor;
    impl serde::de::Visitor<'_> for Visitor {
        type Value = u64;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a u64 or a decimal string")
        }
        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<u64, E> {
            Ok(value)
        }
        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<u64, E> {
            value.parse().map_err(E::custom)
        }
    }
    deserializer.deserialize_any(Visitor)
}

fn seconds_to_ns(seconds: u64, field: &str) -> Result<i64> {
    i64::try_from(seconds)
        .ok()
        .and_then(|s| s.checked_mul(NS_PER_SECOND))
        .ok_or_else(|| anyhow!("Phoenix {field} {seconds} out of i64 nanosecond range"))
}

fn parse_levels(raw: &[(f64, f64)], field: &str) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for &(price, size) in raw {
        ensure!(
            price.is_finite() && size.is_finite() && price >= 0.0 && size >= 0.0,
            "Phoenix {field} invalid level: price={price} size={size}"
        );
        if price > 0.0 && size > 0.0 {
            levels.push(Level { price, size });
        }
    }
    Ok(levels)
}

fn parse_taker_side(raw: &str) -> Result<Side> {
    match raw {
        "bid" => Ok(Side::Buy),
        "ask" => Ok(Side::Sell),
        other => bail!("unsupported Phoenix trade side {other:?}"),
    }
}

/// Chain position of a recorded event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SlotPosition {
    slot: u64,
    slot_index: Option<u32>,
}

/// A market's latest accepted `l2Book`, empty books included, kept to
/// re-archive as a book image when the venue sends none for
/// [`IMAGE_INTERVAL_NS`].
struct RetainedBook {
    bids: Vec<Level>,
    asks: Vec<Level>,
    position: SlotPosition,
    image_due_ns: i64,
}

impl RetainedBook {
    fn new(bids: Vec<Level>, asks: Vec<Level>, position: SlotPosition, received_ns: i64) -> Self {
        Self {
            bids,
            asks,
            position,
            image_due_ns: received_ns.saturating_add(IMAGE_INTERVAL_NS),
        }
    }

    /// The book image to record at `now_ns`, if one is due.
    fn take_due_image(&mut self, now_ns: i64) -> Option<(PhoenixPayload, SlotPosition)> {
        if now_ns < self.image_due_ns {
            return None;
        }
        self.image_due_ns = now_ns.saturating_add(IMAGE_INTERVAL_NS);
        let payload = PhoenixPayload::Snapshot {
            bids: self.bids.clone(),
            asks: self.asks.clone(),
        };
        Some((payload, self.position))
    }
}

fn encode_avro_event(
    sequence_number: i64,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    symbol: &str,
    position: SlotPosition,
    payload: PhoenixPayload,
) -> Value {
    let event_type = payload.event_type();
    Value::Record(vec![
        ("eventType".to_string(), event_type),
        ("sequenceNumber".to_string(), Value::Long(sequence_number)),
        (
            "sourceSequence".to_string(),
            optional_long_value(source_sequence),
        ),
        ("timestampNs".to_string(), Value::Long(timestamp_ns)),
        (
            "receivedTimestampNs".to_string(),
            Value::Long(received_timestamp_ns),
        ),
        ("symbol".to_string(), Value::String(symbol.to_string())),
        (
            "slot".to_string(),
            optional_long_value(i64::try_from(position.slot).ok()),
        ),
        (
            "slotIndex".to_string(),
            optional_value(
                position
                    .slot_index
                    .and_then(|index| i32::try_from(index).ok())
                    .map(Value::Int),
            ),
        ),
        ("instructionIndex".to_string(), optional_value(None)),
        ("eventIndex".to_string(), optional_value(None)),
        ("payload".to_string(), payload.to_avro()),
    ])
}

/// When the last data frame arrived. Pongs and pings do not count: a
/// stalled server can keep answering pings while it sends no books, and the
/// recorder would go on imaging its last book as if the feed were live.
struct DataClock {
    last_data_frame: Instant,
}

impl DataClock {
    fn new() -> Self {
        Self {
            last_data_frame: Instant::now(),
        }
    }

    fn data_frame(&mut self) {
        self.last_data_frame = Instant::now();
    }

    fn check(&self, now: Instant) -> Result<()> {
        if now.saturating_duration_since(self.last_data_frame) > DEFAULT_SILENCE_LIMIT {
            bail!(
                "Phoenix websocket sent no data for {}s",
                DEFAULT_SILENCE_LIMIT.as_secs()
            );
        }
        Ok(())
    }
}

/// Subscriptions sent but not yet confirmed, by acknowledgement or by data.
///
/// One busy market keeps [`DataClock`] fresh for the whole socket, so a
/// subscription the server never took up has to be noticed on its own. Once
/// confirmed it is not timed: a quiet market may send nothing for hours.
#[derive(Default)]
struct PendingSubscriptions {
    /// When each `(venue symbol, channel)` was sent.
    sent: HashMap<(String, &'static str), Instant>,
}

impl PendingSubscriptions {
    fn sent(&mut self, symbol: &str, channel: &'static str, now: Instant) {
        self.sent.insert((symbol.to_owned(), channel), now);
    }

    fn confirm(&mut self, symbol: &str, channel: &str) {
        // Empty but for the first moments after a subscribe.
        if !self.sent.is_empty() {
            self.sent.retain(|(sent_symbol, sent_channel), _| {
                sent_symbol != symbol || *sent_channel != channel
            });
        }
    }

    fn check(&self, now: Instant) -> Result<()> {
        let mut overdue: Vec<String> = self
            .sent
            .iter()
            .filter(|(_, sent)| now.saturating_duration_since(**sent) > SUBSCRIBE_TIMEOUT)
            .map(|((symbol, channel), _)| format!("{symbol} {channel}"))
            .collect();
        overdue.sort();
        ensure!(
            overdue.is_empty(),
            "Phoenix websocket did not confirm subscriptions within {}s: {}",
            SUBSCRIBE_TIMEOUT.as_secs(),
            overdue.join(", ")
        );
        Ok(())
    }
}

struct MarketRuntime {
    config: MarketConfig,
    instrument: InstrumentId,
    min_event_timestamp_ns: i64,
    book: Option<RetainedBook>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    data_clock: DataClock,
    pending: PendingSubscriptions,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("phoenix-market-data-writer");
        let publisher_session_id = new_publisher_session_id("phoenix");

        let mut markets = HashMap::with_capacity(config.markets.len());
        for market in &config.markets {
            let runtime = Self::build_market(
                schema,
                &config,
                market,
                recording_start_ns,
                &publisher,
                &publisher_session_id,
            )?;
            markets.insert(market.venue_symbol.clone(), runtime);
        }

        Ok(Self {
            config,
            schema,
            markets,
            publisher,
            publisher_session_id,
            data_clock: DataClock::new(),
            pending: PendingSubscriptions::default(),
        })
    }

    fn build_market(
        schema: &'static Schema,
        config: &Config,
        market: &MarketConfig,
        recording_start_ns: i64,
        publisher: &BestEffortNatsPublisher,
        publisher_session_id: &str,
    ) -> Result<MarketRuntime> {
        let writer = RotatingAvroWriter::new(RotatingWriterSpec {
            schema,
            codec: config.avro_codec.codec(),
            dataset_dir: config.data_dir.join(phoenix::EVENTS_STREAM),
            market_dir: market.instrument_symbol.clone(),
            metadata: vec![
                ("exchange".to_string(), VENUE.to_string()),
                ("stream".to_string(), phoenix::EVENTS_STREAM.to_string()),
                ("symbol".to_string(), market.instrument_symbol.clone()),
                ("venue_symbol".to_string(), market.venue_symbol.clone()),
                (
                    MARKET_DEFINITION_KEY.to_string(),
                    market.definition_json.clone(),
                ),
            ],
            recording_start_ns,
            segment_duration: config.segment_duration,
            label: LABEL,
        });
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        Ok(MarketRuntime {
            config: market.clone(),
            instrument: InstrumentId::from(market.definition.instrument.as_str()),
            min_event_timestamp_ns: recording_start_ns.saturating_sub(lookback_ns),
            book: None,
            live: LiveBatcher::new(
                publisher.clone(),
                LiveEnvelopeHeader::for_market(
                    VENUE,
                    &market.instrument_symbol,
                    Some("perp"),
                    publisher_session_id,
                ),
            ),
            writer: BackgroundAvroWriter::spawn(
                LABEL,
                format!("phoenix-avro-{}", market.instrument_symbol),
                writer,
            )?,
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
        let (mut ws, receive_clock) =
            timeout(WS_SEND_TIMEOUT, connect_websocket(&self.config.ws_url))
                .await
                .map_err(|_| anyhow!("timed out connecting {}", self.config.ws_url))?
                .with_context(|| format!("failed to connect {}", self.config.ws_url))?;

        let initial_symbols: Vec<String> = self
            .config
            .markets
            .iter()
            .map(|m| m.venue_symbol.clone())
            .collect();
        self.subscribe_symbols(&mut ws, &initial_symbols).await?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut heartbeat = skip_interval(HEARTBEAT_INTERVAL);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        self.data_clock.data_frame();
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    let now = Instant::now();
                    self.data_clock.check(now)?;
                    self.pending.check(now)?;
                    let now_ns = now_timestamp_ns()?;
                    self.record_due_images(now_ns);
                    self.flush_live()?;
                    self.close_expired_writers(now_ns)?;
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
                _ = heartbeat.tick() => {
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .context("failed to send Phoenix websocket ping")?;
                }
                next = ws.next() => {
                    let drained = drain_ready_frames(&mut ws, &receive_clock, next, LABEL, |text, received_ns| {
                        self.handle_text(text, received_ns)
                    })
                    .await;
                    let flushed = self.flush_live();
                    drained?;
                    flushed?;
                }
            }
        }
        Ok(())
    }

    /// `ClientMessage::Subscribe` for each symbol's `l2Book` and `trades`.
    async fn subscribe_symbols<S>(&mut self, ws: &mut S, symbols: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for symbol in symbols {
            for (channel, symbol_key) in
                [(L2_BOOK_CHANNEL, "coin"), (TRADES_CHANNEL, "marketSymbol")]
            {
                let subscription = json!({"channel": channel, symbol_key: symbol});
                let payload = json!({"type": "subscribe", "subscription": subscription});
                timeout(
                    WS_SEND_TIMEOUT,
                    ws.send(Message::Text(payload.to_string().into())),
                )
                .await
                .map_err(|_| anyhow!("timed out subscribing to Phoenix {symbol}"))?
                .with_context(|| format!("failed to subscribe to Phoenix {symbol}"))?;
                self.pending.sent(symbol, channel, Instant::now());
            }
        }
        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.config.ws_url {
            eprintln!(
                "Phoenix ws_url changed ({} -> {}); restart recorder to apply",
                self.config.ws_url, new_config.ws_url
            );
            return Ok(());
        }
        // A relisted or re-specified market must start new segments under
        // its new definition, so end the recorder and let it restart.
        for market in &new_config.markets {
            if let Some(running) = self.markets.get(&market.venue_symbol) {
                ensure_same_market(&running.config.definition, &market.definition)?;
            }
        }
        let now_ns = now_timestamp_ns()?;
        let mut added = Vec::new();
        for market in &new_config.markets {
            if self.markets.contains_key(&market.venue_symbol) {
                continue;
            }
            let runtime = Self::build_market(
                self.schema,
                &new_config,
                market,
                now_ns,
                &self.publisher,
                &self.publisher_session_id,
            )?;
            eprintln!(
                "hot-added Phoenix market {} ({})",
                market.instrument_symbol, market.venue_symbol
            );
            added.push(market.venue_symbol.clone());
            self.markets.insert(market.venue_symbol.clone(), runtime);
        }
        self.config = new_config;
        self.subscribe_symbols(ws, &added).await
    }

    fn handle_text(&mut self, text: &str, received_ns: i64) -> Result<()> {
        let header: WsHeader<'_> =
            serde_json::from_str(text).with_context(|| format!("bad Phoenix frame: {text}"))?;
        if matches!(
            header.channel.as_deref(),
            Some(L2_BOOK_CHANNEL | TRADES_CHANNEL | "subscriptionStatus")
        ) {
            self.data_clock.data_frame();
        }
        match header.channel.as_deref() {
            Some(L2_BOOK_CHANNEL) => self.handle_l2_book(text, received_ns),
            Some(TRADES_CHANNEL) => self.handle_trades(text, received_ns),
            Some("error") => bail!("Phoenix websocket error frame: {text}"),
            Some("subscriptionStatus") => self.handle_subscription_status(text),
            other => {
                eprintln!("Phoenix websocket ignoring unexpected frame channel {other:?}");
                Ok(())
            }
        }
    }

    /// Confirms an acknowledged subscription. Fails the recorder when the
    /// server refuses or drops one for a recorded market, which would
    /// otherwise go silent for that market only.
    fn handle_subscription_status(&mut self, text: &str) -> Result<()> {
        let frame: WsSubscriptionStatus<'_> = serde_json::from_str(text)
            .with_context(|| format!("bad Phoenix subscriptionStatus frame: {text}"))?;
        let subscription = frame.subscription.as_ref();
        let symbol =
            subscription.and_then(|sub| sub.coin.as_deref().or(sub.market_symbol.as_deref()));
        if &*frame.status == "subscribed" {
            let channel = subscription.and_then(|sub| sub.channel.as_deref());
            if let (Some(symbol), Some(channel)) = (symbol, channel) {
                self.pending.confirm(symbol, channel);
            }
            return Ok(());
        }
        match symbol {
            Some(symbol) if !self.markets.contains_key(symbol) => {
                eprintln!("Phoenix websocket ignoring status for unrecorded market: {text}");
                Ok(())
            }
            _ => bail!("Phoenix subscription {}: {text}", &*frame.status),
        }
    }

    fn handle_l2_book(&mut self, text: &str, received_ns: i64) -> Result<()> {
        let frame: WsL2Book<'_> = serde_json::from_str(text)
            .with_context(|| format!("bad Phoenix l2Book frame: {text}"))?;
        let Some(market) = self.markets.get_mut(&*frame.coin) else {
            return Ok(());
        };
        self.pending.confirm(&frame.coin, L2_BOOK_CHANNEL);
        let timestamp_ns = seconds_to_ns(frame.timestamp, "l2Book.timestamp")?;
        let bids = parse_levels(&frame.bids, "l2Book.bids")?;
        let asks = parse_levels(&frame.asks, "l2Book.asks")?;
        let position = SlotPosition {
            slot: frame.slot,
            slot_index: frame.slot_index,
        };
        market.book = Some(RetainedBook::new(
            bids.clone(),
            asks.clone(),
            position,
            received_ns,
        ));
        let payload = PhoenixPayload::Snapshot { bids, asks };
        record_event(market, None, timestamp_ns, received_ns, position, payload);
        Ok(())
    }

    fn handle_trades(&mut self, text: &str, received_ns: i64) -> Result<()> {
        let frame: WsTrades<'_> = serde_json::from_str(text)
            .with_context(|| format!("bad Phoenix trades frame: {text}"))?;
        let Some(market) = self.markets.get_mut(&*frame.symbol) else {
            return Ok(());
        };
        self.pending.confirm(&frame.symbol, TRADES_CHANNEL);
        for trade in frame.trades {
            let timestamp_ns = seconds_to_ns(trade.timestamp, "trades.timestamp")?;
            if timestamp_ns < market.min_event_timestamp_ns {
                continue;
            }
            let size = trade.base_amount;
            let price = if size > 0.0 {
                trade.quote_amount / size
            } else {
                0.0
            };
            if !price.is_finite() || !is_print(price, size) {
                continue;
            }
            let payload = PhoenixPayload::Trade {
                side: parse_taker_side(&trade.side)?,
                price,
                size,
                trade_id: trade.trade_sequence_number.to_string(),
                extra: PhoenixTradeExtra,
            };
            let position = SlotPosition {
                slot: trade.slot,
                slot_index: Some(trade.slot_index),
            };
            record_event(
                market,
                i64::try_from(trade.trade_sequence_number).ok(),
                timestamp_ns,
                received_ns,
                position,
                payload,
            );
        }
        Ok(())
    }

    /// Records a book image for each market whose venue sent no book for
    /// [`IMAGE_INTERVAL_NS`]. The image carries receive time as its venue
    /// time too, so replay reports no venue time for it.
    fn record_due_images(&mut self, now_ns: i64) {
        for market in self.markets.values_mut() {
            let Some((payload, position)) = market
                .book
                .as_mut()
                .and_then(|book| book.take_due_image(now_ns))
            else {
                continue;
            };
            record_event(market, None, now_ns, now_ns, position, payload);
        }
    }

    /// Publishes every market's live envelope before releasing any archive
    /// row, so one market's writer error never holds back another's live
    /// stream, then releases every writer and returns the first error.
    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.live.flush();
        }
        let mut first_error = None;
        for market in self.markets.values_mut() {
            if let Err(err) = market.writer.release()
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        let mut first_error = None;
        for market in self.markets.values_mut() {
            if let Err(err) = market.writer.close()
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// Errors when a hot-reloaded definition no longer describes the market a
/// running writer records.
fn ensure_same_market(
    running: &phoenix::MarketDefinition,
    reloaded: &phoenix::MarketDefinition,
) -> Result<()> {
    let key = |def: &phoenix::MarketDefinition| {
        (
            def.asset_id,
            def.market_pubkey.clone(),
            def.price_tick.clone(),
            def.quantity_step.clone(),
        )
    };
    ensure!(
        key(running) == key(reloaded),
        "Phoenix market {} definition changed (asset_id, market_pubkey, price_tick, \
         quantity_step): {:?} -> {:?}; restarting to record it under the new definition",
        running.venue_symbol,
        key(running),
        key(reloaded),
    );
    Ok(())
}

/// Builds the live updates through the normalizer replay uses
/// (`LevelEvent::into_updates`), so the live stream, venue time included,
/// matches replay identically.
fn live_updates(
    instrument: &InstrumentId,
    timestamp_ns: i64,
    received_ns: i64,
    source_sequence: Option<i64>,
    payload: &PhoenixPayload,
) -> Vec<LiveMarketDataUpdate> {
    let event = LevelEvent {
        timestamp_ns: received_ns,
        venue_timestamp_ns: crate::replay::venue_time(timestamp_ns, received_ns),
        source_sequence: source_sequence.and_then(|seq| u64::try_from(seq).ok()),
        kind: match payload {
            LevelPayload::Snapshot { bids, asks } => LevelEventKind::Snapshot {
                snapshot_kind: 0,
                bids: bids.clone(),
                asks: asks.clone(),
            },
            LevelPayload::L2Update { changes } => LevelEventKind::L2Update {
                changes: changes.clone(),
            },
            LevelPayload::Trade {
                side, price, size, ..
            } => LevelEventKind::Trade {
                side: TRADE_SIDE.aggressor_side(*side),
                price: *price,
                size: *size,
                book_trade: true,
                extra: Default::default(),
            },
        },
    };
    match event.into_updates(instrument.clone()) {
        Ok(updates) => live_updates_from_market_data_updates(updates),
        Err(error) => {
            eprintln!("{error:#}");
            vec![LiveMarketDataUpdate::Status {
                message: format!("{error:#}"),
            }]
        }
    }
}

fn record_event(
    market: &mut MarketRuntime,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    received_ns: i64,
    position: SlotPosition,
    payload: PhoenixPayload,
) {
    let updates = live_updates(
        &market.instrument,
        timestamp_ns,
        received_ns,
        source_sequence,
        &payload,
    );
    let sequence_number = market
        .live
        .add(timestamp_ns, received_ns, source_sequence, updates);
    let venue_symbol = market.config.venue_symbol.clone();
    market.writer.hold_with(received_ns, move || {
        encode_avro_event(
            sequence_number,
            source_sequence,
            timestamp_ns,
            received_ns,
            &venue_symbol,
            position,
            payload,
        )
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_engine::{MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};
    use serde_json::Value as JsonValue;

    const INSTRUMENT: &str = "PHOENIX.SOLUSDCP";

    /// Trimmed `GET /v1/view/exchange` with the one market the test records.
    fn exchange_view() -> JsonValue {
        json!({
            "keys": {},
            "markets": [{
                "symbol": "SOL",
                "assetId": 0,
                "marketStatus": "active",
                "marketPubkey": "SoLMarket1111",
                "splinePubkey": "SoLSpline1111",
                "tickSize": 10,
                "baseLotsDecimals": 2,
                "takerFee": 0.0005,
                "makerFee": 0.0,
                "isolatedOnly": false
            }]
        })
    }

    fn l2_book(timestamp_s: i64, slot: u64, bids: JsonValue, asks: JsonValue) -> JsonValue {
        json!({
            "channel": "l2Book",
            "coin": "SOL",
            "timestamp": timestamp_s,
            "slot": slot,
            "slotIndex": 3,
            "bids": bids,
            "asks": asks
        })
    }

    fn taker_trade(
        timestamp_s: i64,
        slot: u64,
        seq: u64,
        side: &str,
        base: f64,
        quote: f64,
    ) -> JsonValue {
        json!({
            "slot": slot.to_string(),
            "slotIndex": 1,
            "timestamp": timestamp_s.to_string(),
            "symbol": "SOL",
            "taker": "Taker1111",
            "tradeSequenceNumber": seq.to_string(),
            "side": side,
            "baseLotsFilled": "150",
            "quoteLotsFilled": "150000000",
            "feeInQuoteLots": "75000",
            "baseAmount": base,
            "quoteAmount": quote,
            "numFills": 2
        })
    }

    /// End to end against a fake REST API and venue socket: resolves the
    /// market from `/v1/view/exchange`, records `l2Book` and `trades`, ends
    /// with an error when the venue closes the socket, finalizes the segment
    /// with the market definition, and its live envelopes replay identically.
    #[test]
    fn records_l2_book_and_trades_and_live_matches_replay() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (nats_url, payloads) = crate::test_env::capturing_nats();
        let rest_url = runtime.block_on(crate::test_env::serve_json(|target, _| {
            if target == "/v1/view/exchange" {
                (200, exchange_view())
            } else {
                (404, json!({"error": target}))
            }
        }));
        crate::test_env::with_recorder_env(
            "phoenix_recorder_e2e",
            &[json!({"symbol": "SOL"})],
            &[
                ("PHOENIX_REST_URL", Some(rest_url.as_str())),
                ("PHOENIX_API_URL", None),
                ("PHOENIX_WS_URL", None),
                ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
            ],
            |root| {
                // Compute `now_s` after acquiring the process-wide env lock so
                // parallel recorder tests cannot age the scripted trade timestamps
                // past `min_event_timestamp_ns`.
                let now_s = now_timestamp_ns().unwrap() / NS_PER_SECOND;
                let ws_url = runtime.block_on(crate::test_env::batched_socket(
                    2,
                    vec![
                        vec![
                            json!({"channel": "subscriptionStatus", "status": "subscribed",
                                   "subscription": {"channel": "l2Book", "coin": "SOL"}, "clientId": "c"}),
                            l2_book(
                                now_s,
                                100,
                                json!([[150.25, 2.0], [150.0, 0.0], [149.5, 7.5]]),
                                json!([[150.5, 3.25]]),
                            ),
                        ],
                        vec![json!({
                            "channel": "trades",
                            "symbol": "SOL",
                            "trades": [
                                taker_trade(now_s, 101, 41, "bid", 1.5, 225.75),
                                taker_trade(now_s, 101, 42, "ask", 0.0, 0.0),
                                taker_trade(now_s, 101, 43, "ask", 0.5, 75.0),
                            ]
                        })],
                        vec![l2_book(now_s, 102, json!([[150.0, 1.0]]), json!([]))],
                    ],
                ));
                // SAFETY: `with_recorder_env` holds the process-wide env lock.
                unsafe { std::env::set_var("PHOENIX_WS_URL", &ws_url) };
                let market_data = root.join("market_data");
                let error = crate::test_env::run_until_done(&runtime, run_from_env).unwrap_err();
                assert!(
                    format!("{error:#}").contains("closed by the venue"),
                    "unexpected error: {error:#}"
                );

                let segments =
                    crate::test_env::segment_files(&market_data.join("phoenix/events/SOLUSDCP"));
                assert_eq!(segments.len(), 1, "{segments:?}");
                let def: phoenix::MarketDefinition =
                    crate::test_env::segment_definition(&segments[0]);
                assert_eq!(def.instrument, INSTRUMENT);
                assert_eq!(
                    (def.price_tick.as_str(), def.quantity_step.as_str()),
                    ("0.001", "0.01")
                );
                assert_eq!(crate::test_env::segment_rows(&segments[0]), 4);

                let replay = crate::test_env::replay_recent(&market_data, INSTRUMENT).unwrap();
                assert_eq!(replay.len(), 3, "snapshot, trades, snapshot packets");
                let MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(book)) =
                    &replay[0].updates()[0].payload
                else {
                    panic!("expected a book snapshot: {:?}", replay[0]);
                };
                assert_eq!(book.bids.len(), 2, "zero-size level dropped");
                assert_eq!(book.asks[0].price, 150.5);
                assert_eq!(
                    replay[0].updates()[0].header.venue_timestamp_ns,
                    Some((now_s * NS_PER_SECOND) as u64)
                );

                let trades: Vec<_> = replay[1]
                    .updates()
                    .iter()
                    .map(|update| match &update.payload {
                        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                            (t.side, t.price, t.size)
                        }
                        other => panic!("expected a trade: {other:?}"),
                    })
                    .collect();
                assert_eq!(
                    trades,
                    vec![(Side::Buy, 150.5, 1.5), (Side::Sell, 150.0, 0.5)]
                );

                let live = crate::test_env::captured_envelopes(&payloads, INSTRUMENT, 3);
                // The shared check ignores venue time on generic updates;
                // Phoenix publishes whole updates, so their headers match
                // replay exactly.
                for (i, (envelope, archived)) in live.iter().zip(&replay).enumerate() {
                    let packet = envelope.packet.as_ref().expect("live packet");
                    let headers = |updates: &[monte_engine::MarketDataUpdate]| {
                        updates.iter().map(|u| u.header.clone()).collect::<Vec<_>>()
                    };
                    assert_eq!(
                        headers(packet.updates()),
                        headers(archived.updates()),
                        "packet {i} headers"
                    );
                }
                crate::test_env::assert_live_replay_equivalence(
                    monte_core::InstrumentId::from(INSTRUMENT),
                    live,
                    replay,
                    &crate::test_env::parity_signals(INSTRUMENT),
                );
            },
        );
    }

    /// The server skips unchanged books, so a quiet market's last book, empty
    /// or not, is re-imaged once a minute after the last one.
    #[test]
    fn retained_book_images_a_quiet_market_each_minute() {
        let position = SlotPosition {
            slot: 7,
            slot_index: Some(1),
        };
        let mut book = RetainedBook::new(Vec::new(), Vec::new(), position, 1_000);
        assert!(book.take_due_image(1_000 + IMAGE_INTERVAL_NS - 1).is_none());
        let (payload, image_position) = book.take_due_image(1_000 + IMAGE_INTERVAL_NS).unwrap();
        assert_eq!(image_position, position);
        assert!(matches!(
            payload,
            PhoenixPayload::Snapshot { ref bids, ref asks } if bids.is_empty() && asks.is_empty()
        ));
        let next = 1_000 + 2 * IMAGE_INTERVAL_NS;
        assert!(book.take_due_image(next - 1).is_none());
        assert!(book.take_due_image(next).is_some());
    }

    /// A server that answers pings but sends no data is silent.
    #[tokio::test]
    async fn a_socket_with_only_pings_and_pongs_trips_the_silence_limit() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.send(Message::Pong(Vec::new().into())).await.unwrap();
            ws.send(Message::Ping(Vec::new().into())).await.unwrap();
            // Reads the pong, then holds the socket open.
            ws.next().await;
            std::future::pending::<()>().await;
        });
        let (mut ws, clock) = connect_websocket(&format!("ws://{addr}")).await.unwrap();
        let mut data_clock = DataClock::new();
        let started = data_clock.last_data_frame;
        while let Ok(next) = timeout(Duration::from_millis(200), ws.next()).await {
            drain_ready_frames(&mut ws, &clock, next, LABEL, |_, _| {
                data_clock.data_frame();
                Ok(())
            })
            .await
            .unwrap();
        }
        assert_eq!(data_clock.last_data_frame, started);
        let later = started + DEFAULT_SILENCE_LIMIT + Duration::from_secs(1);
        let error = data_clock.check(later).unwrap_err().to_string();
        assert!(error.contains("no data"), "{error}");
        drop(ws);
        server.abort();
    }

    /// An app over one market per symbol. Hold `test_env::recorder_env`
    /// until it is dropped, which finalizes what it recorded.
    fn app(symbols: &[&str]) -> App {
        let markets = symbols
            .iter()
            .map(|symbol| {
                let mut view = exchange_view();
                view["markets"][0]["symbol"] = json!(symbol);
                let request = phoenix::MarketRequest {
                    symbol: symbol.to_string(),
                    asset_id: None,
                };
                let definition = phoenix::resolve_exchange_markets(
                    &serde_json::from_value(view).unwrap(),
                    &[request],
                )
                .unwrap()
                .remove(0);
                MarketConfig {
                    venue_symbol: definition.venue_symbol.clone(),
                    instrument_symbol: definition.symbol().to_owned(),
                    definition_json: serde_json::to_string(&definition).unwrap(),
                    definition,
                }
            })
            .collect();
        let config = Config {
            data_dir: std::env::temp_dir()
                .join(format!("phoenix-subscriptions-{}", std::process::id())),
            ws_url: String::new(),
            run_seconds: None,
            segment_duration: None,
            initial_lookback: Duration::ZERO,
            avro_codec: AvroCodecChoice::from_env().unwrap(),
            markets,
        };
        App::from_config(config, event_schema().unwrap()).unwrap()
    }

    /// A busy market keeps the data clock fresh, so another market's
    /// subscription the server never answered has to fail the recorder by
    /// itself. An acknowledged one that sends nothing must not.
    #[test]
    fn an_unanswered_subscription_times_out_and_an_acknowledged_quiet_one_does_not() {
        let _env = crate::test_env::recorder_env();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let mut app = app(&["SOL", "BTC"]);
        let mut sink = futures_util::sink::drain().sink_map_err(|never| match never {});
        // Startup and hot adds both subscribe through this.
        for symbol in ["SOL", "BTC"] {
            runtime
                .block_on(app.subscribe_symbols(&mut sink, &[symbol.to_owned()]))
                .unwrap();
        }
        assert_eq!(app.pending.sent.len(), 4);

        let ack = |subscription: JsonValue| {
            json!({"channel": "subscriptionStatus", "status": "subscribed",
                   "subscription": subscription, "clientId": "c"})
            .to_string()
        };
        let now_ns = now_timestamp_ns().unwrap();
        let now_s = now_ns / NS_PER_SECOND;
        // SOL's book confirms its own channel with data, never acknowledged.
        let book = l2_book(now_s, 100, json!([[150.0, 1.0]]), json!([]));
        app.handle_text(&book.to_string(), now_ns).unwrap();
        // BTC is acknowledged on both channels and stays quiet.
        app.handle_text(&ack(json!({"channel": "l2Book", "coin": "BTC"})), now_ns)
            .unwrap();
        app.handle_text(
            &ack(json!({"channel": "trades", "marketSymbol": "BTC"})),
            now_ns,
        )
        .unwrap();

        let later = Instant::now() + SUBSCRIBE_TIMEOUT + Duration::from_secs(1);
        app.pending.check(Instant::now()).unwrap();
        let error = app.pending.check(later).unwrap_err().to_string();
        assert!(error.ends_with(": SOL trades"), "{error}");

        app.handle_text(
            &ack(json!({"channel": "trades", "marketSymbol": "SOL"})),
            now_ns,
        )
        .unwrap();
        app.pending.check(later).unwrap();
        let data_dir = app.config.data_dir.clone();
        drop(app);
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[test]
    fn refuses_changed_market_definitions_on_reload() {
        let base = phoenix::MarketDefinition {
            schema_version: 1,
            instrument: INSTRUMENT.to_string(),
            venue_symbol: "SOL".to_string(),
            asset_id: 0,
            market_pubkey: "SoLMarket1111".to_string(),
            base: "SOL".to_string(),
            quote: "USDC".to_string(),
            tick_size_quote_lots: 10,
            base_lot_decimals: 2,
            quote_lot_decimals: 6,
            price_tick: "0.001".to_string(),
            quantity_step: "0.01".to_string(),
        };
        assert!(ensure_same_market(&base, &base.clone()).is_ok());
        let relisted = phoenix::MarketDefinition {
            market_pubkey: "SoLMarket2222".to_string(),
            ..base.clone()
        };
        assert!(ensure_same_market(&base, &relisted).is_err());
        let retick = phoenix::MarketDefinition {
            price_tick: "0.01".to_string(),
            ..base.clone()
        };
        assert!(ensure_same_market(&base, &retick).is_err());
    }

    #[test]
    fn refuses_unknown_trade_sides_and_negative_levels() {
        assert_eq!(parse_taker_side("bid").unwrap(), Side::Buy);
        assert_eq!(parse_taker_side("ask").unwrap(), Side::Sell);
        assert!(parse_taker_side("BUY").is_err());
        assert!(parse_levels(&[(150.0, -1.0)], "bids").is_err());
        let text = taker_trade(1, 2, 3, "bid", 1.0, 2.0).to_string();
        let trade: WsTrade<'_> = serde_json::from_str(&text).unwrap();
        assert_eq!(
            (trade.slot, trade.timestamp, trade.trade_sequence_number),
            (2, 1, 3)
        );
    }
}
